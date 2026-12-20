// Package manifest reads the declarative list of resources an emulator starts
// with, and creates them. A key the emulator does not know is an error: a
// resource a test relies on must not be silently missing.
package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/iam"
	"github.com/stratus-emulator/stratus/internal/kinesis"
	"github.com/stratus-emulator/stratus/internal/lambda"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/secretsmanager"
	"github.com/stratus-emulator/stratus/internal/sfn"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
	"github.com/stratus-emulator/stratus/internal/ssm"
)

// Targets is the services a manifest creates its resources in.
type Targets struct {
	Identity awsapi.Identity
	SQS      *sqs.Service
	Kinesis  *kinesis.Service
	S3       *s3.Service
	DynamoDB *dynamodb.Service
	SFN      *sfn.Service

	SecretsManager *secretsmanager.Service
	SSM            *ssm.Service
	IAM            *iam.Service
	SNS            *sns.Service
	EventBridge    *events.Service
	Lambda         *lambda.Service
}

// Manifest is the resources to create; the zero value creates nothing.
type Manifest struct {
	// Persistence keeps the data of every resource across a restart of an
	// emulator given -state-dir; unset, it does whenever -state-dir is given.
	// A service, and a resource, can say otherwise for itself.
	Persistence *bool `yaml:"persistence"`

	SQS      SQS      `yaml:"sqs"`
	Kinesis  Kinesis  `yaml:"kinesis"`
	S3       S3       `yaml:"s3"`
	DynamoDB DynamoDB `yaml:"dynamodb"`

	SecretsManager SecretsManager `yaml:"secretsManager"`
	SSM            SSM            `yaml:"ssm"`

	SNS SNS `yaml:"sns"`
	// Lambda is applied after the queues, streams and tables its event
	// sources read, and before the state machines that call its functions.
	Lambda Lambda `yaml:"lambda"`
	// StepFunctions is applied last: a state machine may refer to the other resources.
	StepFunctions StepFunctions `yaml:"stepFunctions"`
	// IAM is applied first: the other resources may name its roles.
	IAM IAM `yaml:"iam"`
	// EventBridge is applied after the resources its targets name.
	EventBridge EventBridge `yaml:"eventBridge"`

	// Accounts declares the resources of further accounts, by account id:
	// each holds the sections above, which at the top level are the default
	// account's. It may be set at the top level only.
	Accounts map[string]Manifest `yaml:"accounts"`
	// AccessKeys names the account of access keys that are not account ids
	// themselves: a request signed with one of them acts in its account. It
	// may be set at the top level only.
	AccessKeys map[string]string `yaml:"accessKeys"`
	// Faults are the fault rules the emulator starts with. They may be set
	// at the top level only: a rule names the account it is for.
	Faults []Fault `yaml:"faults"`
}

// AccountIDs lists the accounts the manifest declares besides the default
// one, in order.
func (m Manifest) AccountIDs() []string {
	return slices.Sorted(maps.Keys(m.Accounts))
}

type S3 struct {
	// Persistence keeps the data of every bucket across a restart of an emulator
	// given -state-dir; unset, it follows the manifest's.
	Persistence *bool    `yaml:"persistence"`
	Buckets     []Bucket `yaml:"buckets"`
}

type Bucket struct {
	// Persistence keeps the data of this bucket across a restart of an emulator
	// given -state-dir; unset, it follows the service's.
	Persistence   *bool                `yaml:"persistence"`
	Name          string               `yaml:"name"`
	Versioning    bool                 `yaml:"versioning"`
	Lifecycle     []BucketExpiration   `yaml:"lifecycle"`
	Notifications []BucketNotification `yaml:"notifications"`
	// CORS is the bucket's CORS configuration, enforced.
	CORS []BucketCORS `yaml:"cors"`
	// Policy is the bucket policy, as a JSON string or a mapping; PolicyFile
	// names a JSON file relative to the manifest instead. It is evaluated only
	// with IAM enforcement on.
	Policy     BucketPolicy `yaml:"policy"`
	PolicyFile string       `yaml:"policyFile"`
	// EventBridge sends the bucket's object events to the default
	// EventBridge bus.
	EventBridge bool `yaml:"eventBridge"`
}

// BucketExpiration expires the objects under Prefix after ExpirationDays.
type BucketExpiration struct {
	Prefix         string `yaml:"prefix"`
	ExpirationDays int    `yaml:"expirationDays"`
}

// BucketNotification sends the bucket's events to a queue of this manifest.
type BucketNotification struct {
	Queue string `yaml:"queue"`
	// Topic sends them to a topic of this manifest instead.
	Topic string `yaml:"topic"`
	// Function sends them to a Lambda function of this manifest instead.
	Function string `yaml:"function"`
	// Events defaults to "s3:ObjectCreated:*".
	Events []string `yaml:"events"`
	Prefix string   `yaml:"prefix"`
	Suffix string   `yaml:"suffix"`
}

type StepFunctions struct {
	// Persistence keeps the data of every state machine and its executions across a restart of an emulator
	// given -state-dir; unset, it follows the manifest's.
	Persistence   *bool          `yaml:"persistence"`
	StateMachines []StateMachine `yaml:"stateMachines"`
}

// StateMachine is declared with its Amazon States Language definition, either
// inline or in a file named relative to the manifest.
type StateMachine struct {
	Name           string `yaml:"name"`
	Definition     string `yaml:"definition"`
	DefinitionFile string `yaml:"definitionFile"`
	// Substitutions replaces each "${key}" in the definition with its value.
	Substitutions map[string]string `yaml:"substitutions"`
	// Type is STANDARD (the default) or EXPRESS.
	Type string `yaml:"type"`
	// Persistence keeps the data of this state machine and its executions across a restart of an emulator
	// given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

type Kinesis struct {
	// Persistence keeps the data of every stream across a restart of an emulator
	// given -state-dir; unset, it follows the manifest's.
	Persistence *bool    `yaml:"persistence"`
	Streams     []Stream `yaml:"streams"`
}

type Stream struct {
	Name string `yaml:"name"`
	// Shards defaults to 1.
	Shards int `yaml:"shards"`
	// Persistence keeps the data of this stream across a restart of an emulator
	// given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

type SQS struct {
	// Persistence keeps the data of every queue across a restart of an emulator
	// given -state-dir; unset, it follows the manifest's.
	Persistence *bool   `yaml:"persistence"`
	Queues      []Queue `yaml:"queues"`
}

type Queue struct {
	Name                     string      `yaml:"name"`
	VisibilityTimeoutSeconds *int        `yaml:"visibilityTimeoutSeconds"`
	DelaySeconds             *int        `yaml:"delaySeconds"`
	ReceiveWaitTimeSeconds   *int        `yaml:"receiveWaitTimeSeconds"`
	DeadLetter               *DeadLetter `yaml:"deadLetter"`
	// ContentBasedDeduplication applies to a FIFO queue: one whose name ends in ".fifo".
	ContentBasedDeduplication bool `yaml:"contentBasedDeduplication"`
	// Persistence keeps the data of this queue across a restart of an emulator
	// given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

type DeadLetter struct {
	Queue           string `yaml:"queue"`
	MaxReceiveCount int    `yaml:"maxReceiveCount"`
}

// Load reads the manifest file.
func Load(path string) (Manifest, error) {
	data, err := os.ReadFile(path) //nolint:gosec // the operator names the file
	if err != nil {
		return Manifest{}, fmt.Errorf("reading the manifest: %w", err)
	}
	m, err := Parse(data)
	if err != nil {
		return Manifest{}, fmt.Errorf("manifest %s: %w", path, err)
	}
	if err := m.readFiles(filepath.Dir(path)); err != nil {
		return Manifest{}, fmt.Errorf("manifest %s: %w", path, err)
	}
	for _, id := range m.AccountIDs() {
		account := m.Accounts[id]
		if err := account.readFiles(filepath.Dir(path)); err != nil {
			return Manifest{}, fmt.Errorf("manifest %s: accounts.%s: %w", path, id, err)
		}
		m.Accounts[id] = account
	}
	return m, nil
}

// readFiles loads what the manifest keeps in files, which are named relative
// to dir: state machine definitions, policies, secret values and function
// code.
func (m *Manifest) readFiles(dir string) error {
	if err := m.readDefinitionFiles(dir); err != nil {
		return err
	}
	if err := m.readPolicyFiles(dir); err != nil {
		return err
	}
	if err := m.SecretsManager.readValueFiles(dir); err != nil {
		return err
	}
	if err := m.IAM.readFiles(dir); err != nil {
		return err
	}
	return m.Lambda.setDir(dir)
}

// readDefinitionFiles loads the state machine definitions kept in files, which
// are named relative to dir.
func (m Manifest) readDefinitionFiles(dir string) error {
	for i, sm := range m.StepFunctions.StateMachines {
		if sm.DefinitionFile == "" {
			continue
		}
		file := sm.DefinitionFile
		if !filepath.IsAbs(file) {
			file = filepath.Join(dir, file)
		}
		data, err := os.ReadFile(file) //nolint:gosec // the operator names the file
		if err != nil {
			return fmt.Errorf("state machine %q: %w", sm.Name, err)
		}
		m.StepFunctions.StateMachines[i].Definition = string(data)
	}
	return nil
}

// Parse decodes and validates a manifest.
func Parse(data []byte) (Manifest, error) {
	var m Manifest
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&m); err != nil && !errors.Is(err, io.EOF) {
		return Manifest{}, err
	}
	if err := m.validate(); err != nil {
		return Manifest{}, err
	}
	if err := m.validateAccounts(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// validateAccounts checks the accounts section: every account by itself, as
// the top-level sections are, and what the accounts share. Bucket names are
// one namespace for every account, as in S3.
func (m Manifest) validateAccounts() error {
	owners := map[string]string{}
	for _, b := range m.S3.Buckets {
		owners[b.Name] = "the default account"
	}
	for _, id := range m.AccountIDs() {
		account := m.Accounts[id]
		switch {
		case !awsapi.IsAccountID(id):
			return fmt.Errorf("accounts: %q is not an account id: it must be 12 digits", id)
		case len(account.Accounts) > 0:
			return fmt.Errorf("accounts.%s: accounts cannot be declared inside an account", id)
		case len(account.AccessKeys) > 0:
			return fmt.Errorf("accounts.%s: accessKeys is set at the top level of the manifest only", id)
		case len(account.Faults) > 0:
			return fmt.Errorf("accounts.%s: faults is set at the top level of the manifest only; a fault names its account", id)
		}
		if err := account.validate(); err != nil {
			return fmt.Errorf("accounts.%s: %w", id, err)
		}
		for _, b := range account.S3.Buckets {
			if owner, taken := owners[b.Name]; taken {
				return fmt.Errorf("accounts.%s: s3.buckets: %q is declared in %s too; bucket names are shared by all accounts", id, b.Name, owner)
			}
			owners[b.Name] = "account " + id
		}
	}
	for _, key := range slices.Sorted(maps.Keys(m.AccessKeys)) {
		switch id := m.AccessKeys[key]; {
		case key == "":
			return errors.New("accessKeys: an access key is empty")
		case awsapi.IsAccountID(key):
			return fmt.Errorf("accessKeys: %q is an account id already: a key of 12 digits is its own account", key)
		case !awsapi.IsAccountID(id):
			return fmt.Errorf("accessKeys: %q maps to %q, which is not an account id: it must be 12 digits", key, id)
		}
	}
	return validateFaults(m.Faults)
}

func (m Manifest) validate() error {
	names := map[string]bool{}
	for i, q := range m.SQS.Queues {
		if q.Name == "" {
			return fmt.Errorf("sqs.queues[%d]: name is required", i)
		}
		if names[q.Name] {
			return fmt.Errorf("sqs.queues: %q is declared twice", q.Name)
		}
		if q.ContentBasedDeduplication && !strings.HasSuffix(q.Name, ".fifo") {
			return fmt.Errorf("sqs.queues: %q sets contentBasedDeduplication but is not a FIFO queue: its name must end in .fifo", q.Name)
		}
		names[q.Name] = true
	}
	for _, q := range m.SQS.Queues {
		if q.DeadLetter != nil && !names[q.DeadLetter.Queue] {
			return fmt.Errorf("sqs.queues: %q has the dead-letter queue %q, which is not declared",
				q.Name, q.DeadLetter.Queue)
		}
	}
	streams := map[string]bool{}
	for i, st := range m.Kinesis.Streams {
		if st.Name == "" {
			return fmt.Errorf("kinesis.streams[%d]: name is required", i)
		}
		if streams[st.Name] {
			return fmt.Errorf("kinesis.streams: %q is declared twice", st.Name)
		}
		if st.Shards < 0 {
			return fmt.Errorf("kinesis.streams: %q has a negative number of shards", st.Name)
		}
		streams[st.Name] = true
	}
	buckets := map[string]bool{}
	for i, b := range m.S3.Buckets {
		if b.Name == "" {
			return fmt.Errorf("s3.buckets[%d]: name is required", i)
		}
		if buckets[b.Name] {
			return fmt.Errorf("s3.buckets: %q is declared twice", b.Name)
		}
		buckets[b.Name] = true
		for _, rule := range b.Lifecycle {
			if rule.ExpirationDays < 1 {
				return fmt.Errorf("s3.buckets: %q has a lifecycle rule without expirationDays", b.Name)
			}
		}
		for _, n := range b.Notifications {
			if n.Function != "" {
				if err := m.Lambda.checkBucketFunction(b.Name, n); err != nil {
					return err
				}
				continue
			}
			if n.Topic != "" {
				if err := m.SNS.checkBucketTopic(b.Name, n); err != nil {
					return err
				}
				continue
			}
			if !names[n.Queue] {
				return fmt.Errorf("s3.buckets: %q notifies the queue %q, which is not declared", b.Name, n.Queue)
			}
			if strings.HasSuffix(n.Queue, ".fifo") {
				return fmt.Errorf("s3.buckets: %q notifies the FIFO queue %q; S3 delivers only to standard queues", b.Name, n.Queue)
			}
		}
	}
	if err := m.validateBucketConfig(); err != nil {
		return err
	}
	if err := m.DynamoDB.validate(); err != nil {
		return err
	}
	if err := m.SecretsManager.validate(); err != nil {
		return err
	}
	if err := m.SSM.validate(); err != nil {
		return err
	}
	if err := m.SNS.validate(names); err != nil {
		return err
	}
	machines := map[string]bool{}
	for i, sm := range m.StepFunctions.StateMachines {
		switch {
		case sm.Name == "":
			return fmt.Errorf("stepFunctions.stateMachines[%d]: name is required", i)
		case machines[sm.Name]:
			return fmt.Errorf("stepFunctions.stateMachines: %q is declared twice", sm.Name)
		case (sm.Definition == "") == (sm.DefinitionFile == ""):
			return fmt.Errorf("stepFunctions.stateMachines: %q needs exactly one of definition and definitionFile", sm.Name)
		}
		machines[sm.Name] = true
	}
	if err := m.IAM.validate(); err != nil {
		return err
	}
	if err := m.EventBridge.validate(m); err != nil {
		return err
	}
	if err := m.Lambda.validate(m); err != nil {
		return err
	}
	return nil
}

// Apply creates the manifest's resources.
func (m Manifest) Apply(t Targets) error {
	if t.IAM != nil {
		if err := m.IAM.apply(t.IAM); err != nil {
			return err
		}
	}
	if err := m.applyQueues(t.Identity, t.SQS); err != nil {
		return err
	}
	if err := m.SNS.apply(t.Identity, t.SNS); err != nil {
		return err
	}
	for _, st := range m.Kinesis.Streams {
		shards := max(st.Shards, 1)
		if have, ok := t.Kinesis.ShardCount(st.Name); ok {
			if have != shards {
				return conflict("kinesis stream", st.Name, fmt.Errorf("it has %d shards, the manifest declares %d", have, shards))
			}
			continue
		}
		if err := t.Kinesis.CreateStream(st.Name, shards); err != nil {
			return fmt.Errorf("kinesis stream %q: %w", st.Name, err)
		}
	}
	for _, b := range m.S3.Buckets {
		if err := t.S3.EnsureBucket(b.Name, b.options(t.Identity)); err != nil {
			return fmt.Errorf("s3 bucket %q: %w", b.Name, err)
		}
	}
	if err := m.DynamoDB.apply(t.DynamoDB); err != nil {
		return err
	}
	if err := m.SecretsManager.apply(t.SecretsManager); err != nil {
		return err
	}
	if err := m.SSM.apply(t.SSM); err != nil {
		return err
	}
	if t.Lambda != nil {
		if err := m.Lambda.apply(t); err != nil {
			return err
		}
	}
	for _, sm := range m.StepFunctions.StateMachines {
		definition := sm.Definition
		for key, value := range sm.Substitutions {
			definition = strings.ReplaceAll(definition, "${"+key+"}", value)
		}
		var opts []sfn.CreateOption
		if sm.Type != "" {
			opts = append(opts, sfn.WithType(sm.Type))
		}
		if err := t.SFN.EnsureStateMachine(sm.Name, definition, opts...); err != nil {
			if errors.Is(err, sfn.ErrTypeMismatch) {
				return conflict("state machine", sm.Name, err)
			}
			return fmt.Errorf("state machine %q: %w", sm.Name, err)
		}
	}
	if t.EventBridge != nil {
		if err := m.EventBridge.apply(t.Identity, t.EventBridge); err != nil {
			return err
		}
	}
	return nil
}

// conflict is the error for a resource that exists, kept from an earlier run,
// and differs from the manifest in a way that cannot be changed in place.
func conflict(kind, name string, err error) error {
	return fmt.Errorf("%s %q: %w; it was kept in the state of -state-dir: delete that state, or the resource, to create it as the manifest declares", kind, name, err)
}

// applyQueues creates the queues, or gives those that exist, as after a
// restore, the manifest's attributes. They may be declared in any order:
// dead-letter links are set once every queue exists.
func (m Manifest) applyQueues(identity awsapi.Identity, queues *sqs.Service) error {
	for _, q := range m.SQS.Queues {
		var err error
		if queues.Exists(q.Name) {
			err = queues.SetAttributes(q.Name, q.attributesOverExisting())
		} else {
			err = queues.CreateQueue(q.Name, q.attributes())
		}
		if err != nil {
			return fmt.Errorf("sqs queue %q: %w", q.Name, err)
		}
	}
	for _, q := range m.SQS.Queues {
		policy := ""
		if q.DeadLetter != nil {
			encoded, err := json.Marshal(map[string]any{
				"deadLetterTargetArn": identity.ARN("sqs", q.DeadLetter.Queue),
				"maxReceiveCount":     q.DeadLetter.MaxReceiveCount,
			})
			if err != nil {
				return fmt.Errorf("sqs queue %q: %w", q.Name, err)
			}
			policy = string(encoded)
		}
		if err := queues.SetAttributes(q.Name, map[string]string{"RedrivePolicy": policy}); err != nil {
			return fmt.Errorf("sqs queue %q: %w", q.Name, err)
		}
	}
	return nil
}

// attributesOverExisting is every attribute the manifest controls, those it
// leaves out at SQS's defaults: a setting removed from the manifest is
// removed from a queue kept from an earlier run too.
func (q Queue) attributesOverExisting() map[string]string {
	attrs := map[string]string{"VisibilityTimeout": "30", "DelaySeconds": "0", "ReceiveMessageWaitTimeSeconds": "0"}
	maps.Copy(attrs, q.attributes())
	if strings.HasSuffix(q.Name, ".fifo") {
		attrs["ContentBasedDeduplication"] = strconv.FormatBool(q.ContentBasedDeduplication)
	}
	return attrs
}

func (q Queue) attributes() map[string]string {
	attrs := map[string]string{}
	set := func(name string, value *int) {
		if value != nil {
			attrs[name] = strconv.Itoa(*value)
		}
	}
	set("VisibilityTimeout", q.VisibilityTimeoutSeconds)
	set("DelaySeconds", q.DelaySeconds)
	set("ReceiveMessageWaitTimeSeconds", q.ReceiveWaitTimeSeconds)
	if strings.HasSuffix(q.Name, ".fifo") {
		attrs["FifoQueue"] = "true"
		if q.ContentBasedDeduplication {
			attrs["ContentBasedDeduplication"] = "true"
		}
	}
	return attrs
}

func (b Bucket) options(identity awsapi.Identity) s3.BucketOptions {
	opts := s3.BucketOptions{Versioning: b.Versioning, CORS: b.corsRules(), Policy: string(b.Policy)}
	opts.EventBridge = b.EventBridge
	for _, rule := range b.Lifecycle {
		opts.Lifecycle = append(opts.Lifecycle, s3.LifecycleRule{Prefix: rule.Prefix, ExpirationDays: rule.ExpirationDays})
	}
	for _, n := range b.Notifications {
		if n.Function != "" {
			opts.FunctionNotifications = append(opts.FunctionNotifications, s3.FunctionNotification{
				FunctionARN: identity.ARN("lambda", "function:"+n.Function), Events: n.Events, Prefix: n.Prefix, Suffix: n.Suffix,
			})
			continue
		}
		if n.Topic != "" {
			opts.TopicNotifications = append(opts.TopicNotifications, s3.TopicNotification{
				TopicARN: identity.ARN("sns", n.Topic), Events: n.Events, Prefix: n.Prefix, Suffix: n.Suffix,
			})
			continue
		}
		opts.Notifications = append(opts.Notifications, s3.QueueNotification{
			QueueARN: identity.ARN("sqs", n.Queue),
			Events:   n.Events,
			Prefix:   n.Prefix,
			Suffix:   n.Suffix,
		})
	}
	return opts
}
