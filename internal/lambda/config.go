package lambda

import (
	"cmp"
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// The configuration in this file is stored and returned; only reserved
// concurrency and the event invoke configuration have an effect.

var validStatementID = regexp.MustCompile(`^([a-zA-Z0-9-_.]+)$`)

type addPermissionInput struct {
	StatementId         string //nolint:revive // the wire name
	Action              string
	Principal           string
	SourceArn           string
	SourceAccount       string
	EventSourceToken    string
	RevisionId          string //nolint:revive // the wire name
	PrincipalOrgID      string
	FunctionUrlAuthType string
}

// policyTargetLocked finds the function and checks the qualifier of a
// permission operation; it returns the ARN the statement is about.
func (s *Service) policyTargetLocked(ref, qualifierParam string) (*function, string, error) {
	name, qualifier, err := s.resolveRef(ref, qualifierParam)
	if err != nil {
		return nil, "", err
	}
	f, err := s.functionLocked(name)
	if err != nil {
		return nil, "", err
	}
	if qualifier == "" {
		return f, f.arn, nil
	}
	if _, _, err := f.versionLocked(qualifier); err != nil {
		return nil, "", err
	}
	return f, f.arn + ":" + qualifier, nil
}

func (s *Service) addPermission(ref, qualifier string, in addPermissionInput) (string, error) {
	if !validStatementID.MatchString(in.StatementId) || len(in.StatementId) > 100 {
		return "", errInvalidParameter("1 validation error detected: Value '" + in.StatementId + "' at 'statementId' failed to satisfy constraint: Member must satisfy regular expression pattern: ([a-zA-Z0-9-_.]+)")
	}
	if in.Action == "" || in.Principal == "" {
		return "", errInvalidParameter("Action and Principal are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, resource, err := s.policyTargetLocked(ref, qualifier)
	if err != nil {
		return "", err
	}
	if in.RevisionId != "" && in.RevisionId != f.policyRev {
		return "", errPreconditionFailed()
	}
	for _, st := range f.policy {
		if st.Sid == in.StatementId && st.Resource == resource {
			return "", errConflict("The statement id (" + in.StatementId + ") provided already exists. Please provide a new statement id, or remove the existing statement.")
		}
	}
	st := statement{Sid: in.StatementId, Effect: "Allow", Action: in.Action, Resource: resource, Principal: principalOf(in.Principal)}
	conditions := map[string]map[string]string{}
	add := func(op, key, value string) {
		if value == "" {
			return
		}
		if conditions[op] == nil {
			conditions[op] = map[string]string{}
		}
		conditions[op][key] = value
	}
	add("ArnLike", "AWS:SourceArn", in.SourceArn)
	add("StringEquals", "AWS:SourceAccount", in.SourceAccount)
	add("StringEquals", "aws:PrincipalOrgID", in.PrincipalOrgID)
	add("StringEquals", "lambda:EventSourceToken", in.EventSourceToken)
	add("StringEquals", "lambda:FunctionUrlAuthType", in.FunctionUrlAuthType)
	if len(conditions) > 0 {
		st.Condition = map[string]any{}
		for op, c := range conditions {
			st.Condition[op] = c
		}
	}
	f.policy = append(f.policy, st)
	f.policyRev = awsapi.NewID()
	out, _ := json.Marshal(st) // plain values always marshal
	return string(out), nil
}

func principalOf(p string) any {
	switch {
	case p == "*":
		return "*"
	case strings.HasSuffix(p, ".amazonaws.com") || strings.HasSuffix(p, ".amazonaws.com.cn"):
		return map[string]string{"Service": p}
	case len(p) == 12 && strings.Trim(p, "0123456789") == "":
		return map[string]string{"AWS": "arn:aws:iam::" + p + ":root"}
	default:
		return map[string]string{"AWS": p}
	}
}

func (s *Service) removePermission(ref, qualifier, sid, revision string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, resource, err := s.policyTargetLocked(ref, qualifier)
	if err != nil {
		return err
	}
	if revision != "" && revision != f.policyRev {
		return errPreconditionFailed()
	}
	i := slices.IndexFunc(f.policy, func(st statement) bool { return st.Sid == sid && st.Resource == resource })
	if i < 0 {
		return errNotFound("Statement " + sid + " is not found in resource policy.")
	}
	f.policy = slices.Delete(f.policy, i, i+1)
	f.policyRev = awsapi.NewID()
	return nil
}

type getPolicyOutput struct {
	Policy     string
	RevisionId string //nolint:revive // the wire name
}

func (s *Service) getPolicy(ref, qualifier string) (getPolicyOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, resource, err := s.policyTargetLocked(ref, qualifier)
	if err != nil {
		return getPolicyOutput{}, err
	}
	var statements []statement
	for _, st := range f.policy {
		if st.Resource == resource {
			statements = append(statements, st)
		}
	}
	if len(statements) == 0 {
		return getPolicyOutput{}, errNotFound("The resource you requested does not exist.")
	}
	doc, _ := json.Marshal(map[string]any{"Version": "2012-10-17", "Id": "default", "Statement": statements}) // plain values always marshal
	return getPolicyOutput{Policy: string(doc), RevisionId: f.policyRev}, nil
}

// reservedTotalLocked is the concurrency the functions reserve, but name's.
func (s *Service) reservedTotalLocked(except string) int {
	total := 0
	for n, f := range s.functions {
		if n != except && f.reserved != nil {
			total += *f.reserved
		}
	}
	return total
}

func (s *Service) putConcurrency(ref string, reserved *int) (concurrencyOutput, error) {
	name, qualifier, err := s.parseFunctionRef(ref)
	if err != nil {
		return concurrencyOutput{}, err
	}
	if qualifier != "" {
		return concurrencyOutput{}, errInvalidParameter("Concurrency is set on a function, not on a qualifier.")
	}
	if reserved == nil || *reserved < 0 {
		return concurrencyOutput{}, errInvalidParameter("ReservedConcurrentExecutions must be a number of at least 0")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return concurrencyOutput{}, err
	}
	if accountConcurrency-s.reservedTotalLocked(name)-*reserved < 100 {
		return concurrencyOutput{}, errInvalidParameter("Specified ReservedConcurrentExecutions for function decreases account's UnreservedConcurrentExecution below its minimum value of [100].")
	}
	n := *reserved
	f.reserved = &n
	return concurrencyOutput{n}, nil
}

func (s *Service) getConcurrency(ref string) (any, error) {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return nil, err
	}
	if f.reserved == nil {
		return struct{}{}, nil
	}
	return concurrencyOutput{*f.reserved}, nil
}

func (s *Service) deleteConcurrency(ref string) error {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return err
	}
	f.reserved = nil
	return nil
}

type destinationConfig struct {
	OnSuccess *destination `json:",omitempty"`
	OnFailure *destination `json:",omitempty"`
}

type destination struct {
	Destination string
}

type eventInvokeConfigInput struct {
	MaximumRetryAttempts     *int
	MaximumEventAgeInSeconds *int
	DestinationConfig        *destinationConfig
}

type eventInvokeConfigOutput struct {
	LastModified             float64
	FunctionArn              string //nolint:revive // the wire name
	MaximumRetryAttempts     *int   `json:",omitempty"`
	MaximumEventAgeInSeconds *int   `json:",omitempty"`
	DestinationConfig        destinationConfig
}

func checkDestination(arn string) error {
	parts := strings.Split(arn, ":")
	if len(parts) < 6 || parts[0] != "arn" {
		return errInvalidParameter("The destination ARN " + arn + " is invalid.")
	}
	switch parts[2] {
	case "sqs", "sns", "lambda", "events", "s3":
		return nil
	}
	return errInvalidParameter("The destination ARN " + arn + " is invalid: it must be an SQS queue, an SNS topic, a Lambda function, an EventBridge event bus or an S3 bucket.")
}

// invokeConfigTargetLocked finds the function and the key of the event
// invoke configuration a request names.
func (s *Service) invokeConfigTargetLocked(ref, qualifierParam string) (*function, string, string, error) {
	f, arn, err := s.policyTargetLocked(ref, qualifierParam)
	if err != nil {
		return nil, "", "", err
	}
	key := latest
	if arn != f.arn {
		key = arn[len(f.arn)+1:]
	}
	return f, key, arn, nil
}

func (f *function) invokeConfigOut(key string, c *eventInvokeConfig) eventInvokeConfigOutput {
	arn := f.arn + ":" + key
	out := eventInvokeConfigOutput{
		LastModified: float64(c.LastModified.UnixMilli()) / 1000, FunctionArn: arn,
		MaximumRetryAttempts: c.MaxRetries, MaximumEventAgeInSeconds: c.MaxAge,
	}
	if c.OnSuccess != "" {
		out.DestinationConfig.OnSuccess = &destination{c.OnSuccess}
	}
	if c.OnFailure != "" {
		out.DestinationConfig.OnFailure = &destination{c.OnFailure}
	}
	return out
}

// putEventInvokeConfig replaces the configuration, or with merge updates
// the settings the input gives.
func (s *Service) putEventInvokeConfig(ref, qualifier string, in eventInvokeConfigInput, merge bool) (eventInvokeConfigOutput, error) {
	if in.MaximumRetryAttempts != nil && (*in.MaximumRetryAttempts < 0 || *in.MaximumRetryAttempts > 2) {
		return eventInvokeConfigOutput{}, errInvalidParameter("1 validation error detected: Value '" + strconv.Itoa(*in.MaximumRetryAttempts) + "' at 'maximumRetryAttempts' failed to satisfy constraint: Member must have value less than or equal to 2")
	}
	if in.MaximumEventAgeInSeconds != nil && (*in.MaximumEventAgeInSeconds < 60 || *in.MaximumEventAgeInSeconds > 21600) {
		return eventInvokeConfigOutput{}, errInvalidParameter("1 validation error detected: Value '" + strconv.Itoa(*in.MaximumEventAgeInSeconds) + "' at 'maximumEventAgeInSeconds' failed to satisfy constraint: Member must have value between 60 and 21600")
	}
	if d := in.DestinationConfig; d != nil {
		for _, dst := range []*destination{d.OnSuccess, d.OnFailure} {
			if dst != nil && dst.Destination != "" {
				if err := checkDestination(dst.Destination); err != nil {
					return eventInvokeConfigOutput{}, err
				}
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, key, _, err := s.invokeConfigTargetLocked(ref, qualifier)
	if err != nil {
		return eventInvokeConfigOutput{}, err
	}
	c := &eventInvokeConfig{}
	if old, ok := f.invokeConfigs[key]; ok && merge {
		copied := *old
		c = &copied
	} else if merge {
		return eventInvokeConfigOutput{}, errNotFound("The function " + f.arn + " doesn't have an EventInvokeConfig")
	}
	if in.MaximumRetryAttempts != nil || !merge {
		c.MaxRetries = in.MaximumRetryAttempts
	}
	if in.MaximumEventAgeInSeconds != nil || !merge {
		c.MaxAge = in.MaximumEventAgeInSeconds
	}
	if d := in.DestinationConfig; d != nil || !merge {
		c.OnSuccess, c.OnFailure = "", ""
		if d != nil && d.OnSuccess != nil {
			c.OnSuccess = d.OnSuccess.Destination
		}
		if d != nil && d.OnFailure != nil {
			c.OnFailure = d.OnFailure.Destination
		}
	}
	c.LastModified = s.now()
	f.invokeConfigs[key] = c
	return f.invokeConfigOut(key, c), nil
}

func (s *Service) getEventInvokeConfig(ref, qualifier string) (eventInvokeConfigOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, key, arn, err := s.invokeConfigTargetLocked(ref, qualifier)
	if err != nil {
		return eventInvokeConfigOutput{}, err
	}
	c, ok := f.invokeConfigs[key]
	if !ok {
		return eventInvokeConfigOutput{}, errNotFound("The function " + arn + " doesn't have an EventInvokeConfig")
	}
	return f.invokeConfigOut(key, c), nil
}

func (s *Service) deleteEventInvokeConfig(ref, qualifier string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, key, arn, err := s.invokeConfigTargetLocked(ref, qualifier)
	if err != nil {
		return err
	}
	if _, ok := f.invokeConfigs[key]; !ok {
		return errNotFound("The function " + arn + " doesn't have an EventInvokeConfig")
	}
	delete(f.invokeConfigs, key)
	return nil
}

type listEventInvokeConfigsOutput struct {
	FunctionEventInvokeConfigs []eventInvokeConfigOutput
	NextMarker                 string `json:",omitempty"`
}

func (s *Service) listEventInvokeConfigs(ref, marker string, maxItems int) (listEventInvokeConfigsOutput, error) {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return listEventInvokeConfigsOutput{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return listEventInvokeConfigsOutput{}, err
	}
	var all []eventInvokeConfigOutput
	for _, key := range slices.Sorted(maps.Keys(f.invokeConfigs)) {
		all = append(all, f.invokeConfigOut(key, f.invokeConfigs[key]))
	}
	items, next, err := pageOf(all, marker, maxItems, 50)
	if err != nil {
		return listEventInvokeConfigsOutput{}, err
	}
	return listEventInvokeConfigsOutput{FunctionEventInvokeConfigs: nonNil(items), NextMarker: next}, nil
}

// asyncSettingsLocked is how an asynchronous invocation of qualifier is
// retried and where its outcome goes.
func (f *function) asyncSettingsLocked(qualifier string, v *version) (retries int, maxAge time.Duration, onSuccess, onFailure, dlq string) {
	retries, maxAge = 2, 6*time.Hour
	c, ok := f.invokeConfigs[cmp.Or(qualifier, latest)]
	if ok {
		if c.MaxRetries != nil {
			retries = *c.MaxRetries
		}
		if c.MaxAge != nil {
			maxAge = time.Duration(*c.MaxAge) * time.Second
		}
		onSuccess, onFailure = c.OnSuccess, c.OnFailure
	}
	return retries, maxAge, onSuccess, onFailure, v.Settings.DeadLetterTarget
}

const (
	maxTags     = 50
	maxTagKey   = 128
	maxTagValue = 256
)

func checkTags(tags map[string]string) error {
	if len(tags) > maxTags {
		return errInvalidParameter("Number of tags exceeds resource tag limit.")
	}
	for k, v := range tags {
		if k == "" || len(k) > maxTagKey || strings.HasPrefix(strings.ToLower(k), "aws:") {
			return errInvalidParameter("The tag key " + k + " is not valid: a key is 1 to 128 characters and does not start with aws:")
		}
		if len(v) > maxTagValue {
			return errInvalidParameter("The value of the tag " + k + " is longer than 256 characters")
		}
		if k == EndpointTag && v != "" && !strings.HasPrefix(v, "http://") && !strings.HasPrefix(v, "https://") {
			return errInvalidParameter("The tag " + EndpointTag + " names the HTTP endpoint of the function, such as http://orders-fn:8080; " + v + " is not one")
		}
	}
	return nil
}

// taggedLocked finds the function a tagging operation names: by its
// unqualified ARN.
func (s *Service) taggedLocked(arn string) (*function, error) {
	parts := strings.Split(arn, ":")
	if len(parts) != 7 || parts[0] != "arn" || parts[2] != "lambda" || parts[5] != "function" {
		return nil, errInvalidParameter("The resource ARN " + arn + " is not the ARN of an unqualified function")
	}
	if parts[3] != s.identity.Region || parts[4] != s.identity.Account {
		return nil, errFunctionNotFound(arn)
	}
	return s.functionLocked(parts[6])
}

func (s *Service) tagResource(arn string, tags map[string]string) error {
	if err := checkTags(tags); err != nil {
		return err
	}
	s.mu.Lock()
	f, err := s.taggedLocked(arn)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	next := maps.Clone(f.tags)
	maps.Copy(next, tags)
	if len(next) > maxTags {
		s.mu.Unlock()
		return errInvalidParameter("Number of tags exceeds resource tag limit.")
	}
	f.tags = next
	s.mu.Unlock()
	return nil
}

func (s *Service) untagResource(arn string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.taggedLocked(arn)
	if err != nil {
		return err
	}
	for _, k := range keys {
		delete(f.tags, k)
	}
	return nil
}

func (s *Service) listTags(arn string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.taggedLocked(arn)
	if err != nil {
		return nil, err
	}
	return maps.Clone(f.tags), nil
}

type accountSettings struct {
	AccountLimit struct {
		TotalCodeSize                  int64
		CodeSizeUnzipped               int64
		CodeSizeZipped                 int64
		ConcurrentExecutions           int
		UnreservedConcurrentExecutions int
	}
	AccountUsage struct {
		TotalCodeSize int64
		FunctionCount int64
	}
}

func (s *Service) accountSettings() accountSettings {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out accountSettings
	out.AccountLimit.TotalCodeSize = 80530636800
	out.AccountLimit.CodeSizeUnzipped = maxUnzipped
	out.AccountLimit.CodeSizeZipped = maxZipped
	out.AccountLimit.ConcurrentExecutions = accountConcurrency
	out.AccountLimit.UnreservedConcurrentExecutions = accountConcurrency - s.reservedTotalLocked("")
	for _, f := range s.functions {
		out.AccountUsage.FunctionCount++
		out.AccountUsage.TotalCodeSize += f.latest.Code.Size
		for _, v := range f.versions {
			out.AccountUsage.TotalCodeSize += v.Code.Size
		}
	}
	return out
}

type urlConfigInput struct {
	AuthType   string
	Cors       json.RawMessage
	InvokeMode string
}

type urlConfigOutput struct {
	FunctionUrl      string //nolint:revive // the wire name
	FunctionArn      string //nolint:revive // the wire name
	AuthType         string
	Cors             json.RawMessage `json:",omitempty"`
	CreationTime     string
	LastModifiedTime string `json:",omitempty"`
	InvokeMode       string
}

// urlTargetLocked finds the function a function URL operation names; a URL
// belongs to the function or to one of its aliases, never to a version.
func (s *Service) urlTargetLocked(ref, qualifierParam string) (*function, string, error) {
	name, qualifier, err := s.resolveRef(ref, qualifierParam)
	if err != nil {
		return nil, "", err
	}
	f, err := s.functionLocked(name)
	if err != nil {
		return nil, "", err
	}
	if qualifier == latest {
		qualifier = ""
	}
	if qualifier != "" {
		if _, ok := f.aliases[qualifier]; !ok {
			if validVersion.MatchString(qualifier) {
				return nil, "", errInvalidParameter("A function URL can be configured for an alias or the unqualified function only, not for a version.")
			}
			return nil, "", errFunctionNotFound(f.arn + ":" + qualifier)
		}
	}
	return f, qualifier, nil
}

func (f *function) urlOut(qualifier string, c *urlConfig, withModified bool) urlConfigOutput {
	arn := f.arn
	if qualifier != "" {
		arn += ":" + qualifier
	}
	out := urlConfigOutput{
		FunctionUrl: c.URL, FunctionArn: arn, AuthType: c.AuthType, Cors: c.Cors,
		CreationTime: c.Created.UTC().Format(time.RFC3339Nano), InvokeMode: cmp.Or(c.InvokeMode, "BUFFERED"),
	}
	if withModified {
		out.LastModifiedTime = c.LastModified.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func checkURLInput(in urlConfigInput, create bool) error {
	if (create || in.AuthType != "") && in.AuthType != "NONE" && in.AuthType != "AWS_IAM" {
		return errInvalidParameter("1 validation error detected: Value '" + in.AuthType + "' at 'authType' failed to satisfy constraint: Member must satisfy enum value set: [NONE, AWS_IAM]")
	}
	if in.InvokeMode != "" && in.InvokeMode != "BUFFERED" && in.InvokeMode != "RESPONSE_STREAM" {
		return errInvalidParameter("1 validation error detected: Value '" + in.InvokeMode + "' at 'invokeMode' failed to satisfy constraint: Member must satisfy enum value set: [BUFFERED, RESPONSE_STREAM]")
	}
	return nil
}

func (s *Service) createURLConfig(ref, qualifier, baseURL string, in urlConfigInput) (urlConfigOutput, error) {
	if err := checkURLInput(in, true); err != nil {
		return urlConfigOutput{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, q, err := s.urlTargetLocked(ref, qualifier)
	if err != nil {
		return urlConfigOutput{}, err
	}
	if _, exists := f.urls[q]; exists {
		arn := f.arn
		if q != "" {
			arn += ":" + q
		}
		return urlConfigOutput{}, errConflict("Failed to create function url config for [functionArn = " + arn + "]. Error message:  FunctionUrlConfig exists for this Lambda function")
	}
	path := f.name
	if q != "" {
		path += ":" + q
	}
	now := s.now()
	c := &urlConfig{AuthType: in.AuthType, InvokeMode: in.InvokeMode, Cors: in.Cors, Created: now, LastModified: now,
		URL: baseURL + s.controlPath() + "url/" + path + "/"}
	f.urls[q] = c
	return f.urlOut(q, c, false), nil
}

func (s *Service) getURLConfig(ref, qualifier string) (urlConfigOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, q, err := s.urlTargetLocked(ref, qualifier)
	if err != nil {
		return urlConfigOutput{}, err
	}
	c, ok := f.urls[q]
	if !ok {
		return urlConfigOutput{}, errNotFound("The resource you requested does not exist.")
	}
	return f.urlOut(q, c, true), nil
}

func (s *Service) updateURLConfig(ref, qualifier string, in urlConfigInput) (urlConfigOutput, error) {
	if err := checkURLInput(in, false); err != nil {
		return urlConfigOutput{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, q, err := s.urlTargetLocked(ref, qualifier)
	if err != nil {
		return urlConfigOutput{}, err
	}
	c, ok := f.urls[q]
	if !ok {
		return urlConfigOutput{}, errNotFound("The resource you requested does not exist.")
	}
	next := *c
	if in.AuthType != "" {
		next.AuthType = in.AuthType
	}
	if in.InvokeMode != "" {
		next.InvokeMode = in.InvokeMode
	}
	if in.Cors != nil {
		next.Cors = in.Cors
	}
	next.LastModified = s.now()
	f.urls[q] = &next
	return f.urlOut(q, &next, true), nil
}

func (s *Service) deleteURLConfig(ref, qualifier string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, q, err := s.urlTargetLocked(ref, qualifier)
	if err != nil {
		return err
	}
	if _, ok := f.urls[q]; !ok {
		return errNotFound("The resource you requested does not exist.")
	}
	delete(f.urls, q)
	return nil
}

type listURLConfigsOutput struct {
	FunctionUrlConfigs []urlConfigOutput //nolint:revive // the wire name
	NextMarker         string            `json:",omitempty"`
}

func (s *Service) listURLConfigs(ref, marker string, maxItems int) (listURLConfigsOutput, error) {
	name, _, err := s.parseFunctionRef(ref)
	if err != nil {
		return listURLConfigsOutput{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return listURLConfigsOutput{}, err
	}
	var all []urlConfigOutput
	for _, q := range slices.Sorted(maps.Keys(f.urls)) {
		all = append(all, f.urlOut(q, f.urls[q], true))
	}
	items, next, err := pageOf(all, marker, maxItems, 50)
	if err != nil {
		return listURLConfigsOutput{}, err
	}
	return listURLConfigsOutput{FunctionUrlConfigs: nonNil(items), NextMarker: next}, nil
}
