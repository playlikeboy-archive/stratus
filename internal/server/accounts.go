package server

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/iam"
	"github.com/stratus-emulator/stratus/internal/kinesis"
	"github.com/stratus-emulator/stratus/internal/lambda"
	"github.com/stratus-emulator/stratus/internal/manifest"
	"github.com/stratus-emulator/stratus/internal/scheduler"
	"github.com/stratus-emulator/stratus/internal/secretsmanager"
	"github.com/stratus-emulator/stratus/internal/sfn"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
	"github.com/stratus-emulator/stratus/internal/ssm"
)

// accountsPath is the prefix of the control paths of one account other than
// the default one: "/_stratus/accounts/<account>/...".
const accountsPath = "/_stratus/accounts/"

// account is one AWS account of an emulator: a set of services of its own,
// wired to each other as the services of a single-account emulator are, and
// to the other accounts' wherever an ARN or a queue URL names one.
//
// Two things are not the account's own. S3's buckets are shared by every
// account, as bucket names are one namespace: targets.S3 is the account's
// view of them. STS is one service for the emulator.
type account struct {
	server   *Server
	identity awsapi.Identity
	// targets are the account's services, as the manifest creates its
	// resources in them.
	targets   manifest.Targets
	schedules *scheduler.Service
	// services are the account's services in the order of the gateway's:
	// the gateway picks the service of a request, the server its account.
	services []gateway.Service
	// control serves the web panel of this account.
	control *http.ServeMux
	// persistence says which of the account's resources are kept in the
	// state directory.
	persistence manifest.Persistence
	// declared reports whether the account outlives a reset: the default
	// account and those the manifest declares do.
	declared  bool
	lambdaDir string // where Lambda keeps the account's function code
}

// checkAccounts refuses a manifest that declares the default account under
// accounts: its resources are the top-level sections.
func checkAccounts(cfg Config) error {
	if _, ok := cfg.Manifest.Accounts[cfg.Identity.Account]; ok {
		return fmt.Errorf("accounts: %s is the default account; declare its resources in the manifest's top-level sections", cfg.Identity.Account)
	}
	return nil
}

// newAccount builds the services of an account and wires them. The caller
// adds it to s.accounts.
func (s *Server) newAccount(identity awsapi.Identity) *account {
	a := &account{server: s, identity: identity, lambdaDir: s.lambdaDirFor(identity.Account)}
	settings, declared := s.manifest.Accounts[identity.Account]
	accessKey := identity.Account
	buckets := s.buckets.ForAccount(identity.Account)
	if s.account == nil { // the default account, built first
		settings, declared, accessKey, buckets = s.manifest, true, "", s.buckets
	}
	if settings.Persistence == nil {
		settings.Persistence = s.manifest.Persistence
	}
	a.declared = declared
	a.persistence = settings.PersistenceFor(s.stateDir != "")

	if s.stateDir != "" {
		// Lambda keeps code in a directory that exists; a failure shows
		// when the state is saved.
		_ = os.MkdirAll(a.lambdaDir, 0o700)
	}

	c := s.clock
	queues := sqs.New(identity, c)
	streams := kinesis.New(identity, c)
	tables := dynamodb.New(identity, c)
	secrets := secretsmanager.New(identity, c)
	parameters := ssm.New(identity, c)
	machines := sfn.New(identity, c)
	identities := iam.New(identity, c)
	topics := sns.New(identity, c)
	bus := events.New(identity, c)
	functions := lambda.New(lambda.Config{Identity: identity, Clock: c, Dir: a.lambdaDir, AccessKeyID: accessKey,
		ControlPath: a.controlPath(lambda.ControlPath),
		SQS:         queues, Kinesis: streams, DynamoDB: tables, SNS: topics, S3: buckets})
	a.schedules = scheduler.New(identity, c, bus)
	a.targets = manifest.Targets{Identity: identity, SQS: queues, Kinesis: streams, S3: buckets, DynamoDB: tables,
		SFN: machines, SecretsManager: secrets, SSM: parameters, IAM: identities, SNS: topics, EventBridge: bus, Lambda: functions}
	// The order is the gateway's: see newGateway. STS is filled in by it.
	a.services = []gateway.Service{queues, streams, buckets, tables, machines, secrets, parameters, topics,
		tables.StreamsAPI(), identities, nil, bus, a.schedules, functions}

	if s.enforcer != nil {
		for _, svc := range []interface{ SetAuthorizer(awsapi.Authorizer) }{queues, streams, tables, secrets,
			parameters, machines, identities, topics, bus, functions, a.schedules} {
			svc.SetAuthorizer(s.enforcer)
		}
	}

	for _, svc := range []interface{ SetFaultInjector(awsapi.FaultInjector) }{queues, streams, tables, secrets,
		parameters, machines, identities, topics, bus, functions, a.schedules} {
		svc.SetFaultInjector(s.faults)
	}
	if s.capacity {
		tables.EnforceCapacity()
		streams.EnforceCapacity()
	}

	machines.RegisterIntegration(sqsSendMessageResource, sqsSendMessage(a))
	wireSNS(a)
	// The AWS SDK integrations go through the account's routing, so that a
	// queue URL or an ARN of another account reaches that account.
	registerServiceIntegrations(machines, a.routed(indexSQS), a.routed(indexKinesis), a.routed(indexDynamoDB),
		a.own(buckets), a.own(machines))
	wireEvents(a)
	wireLambda(a)
	wireEventsToLambda(a)

	a.control = http.NewServeMux()
	a.registerUI()
	return a
}

// The places of the services the server names in account.services.
const (
	indexSQS      = 0
	indexKinesis  = 1
	indexS3       = 2
	indexDynamoDB = 3
	indexSTS      = 10
)

// controlPath is path, a control path of the default account, as this
// account serves it: under accountsPath for any other account.
func (a *account) controlPath(path string) string {
	if a.server.account == nil || a == a.server.account {
		return path
	}
	return accountsPath + a.identity.Account + "/" + strings.TrimPrefix(path, "/_stratus/")
}

// newGateway is the gateway in front of every account: each of its services
// hands a request to the service of the request's account.
func (s *Server) newGateway() *gateway.Gateway {
	s.services[indexSTS] = s.tokens
	services := make([]gateway.Service, len(s.services))
	for i, svc := range s.services {
		services[i] = &dispatcher{server: s, index: i, name: svc.Name(), prefix: svc.TargetPrefix()}
	}
	return gateway.New(services...).WithFallback(services[indexS3])
}

// dispatcher is one service of the gateway, for every account: it finds the
// account a request acts in and hands the request to that account's service.
type dispatcher struct {
	server       *Server
	index        int
	name, prefix string
}

func (d *dispatcher) Name() string         { return d.name }
func (d *dispatcher) TargetPrefix() string { return d.prefix }

// Reset does nothing: the server resets the accounts itself.
func (d *dispatcher) Reset() {}

// HandlesAnonymous asks the default account's service, as an unsigned
// request acts in the default account.
func (d *dispatcher) HandlesAnonymous(r *http.Request) bool {
	a, ok := d.server.services[d.index].(gateway.AnonymousService)
	return ok && a.HandlesAnonymous(r)
}

func (d *dispatcher) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s := d.server
	c, ok := awsapi.CallerOf(r.Context())
	if !ok {
		c = s.Caller(r)
		r = r.WithContext(awsapi.WithCaller(r.Context(), c))
	}
	s.route(s.ensureAccount(c.Account), d.index, w, r)
}

// route serves r with the service at index of the account a, or, when the
// request names a resource of another account of the emulator, by ARN or by
// queue URL, of that account. Whether the caller may use it is the service's to ask,
// with IAM enforcement on.
func (s *Server) route(a *account, index int, w http.ResponseWriter, r *http.Request) {
	if s.several() {
		if id := resourceAccount(a.services[index].Name(), r); id != "" && id != a.identity.Account {
			if peer := s.lookup(id); peer != nil {
				a = peer
			}
		}
	}
	a.services[index].ServeHTTP(w, r)
}

// routed is the account's service at index for the calls the emulator makes
// itself, as a Step Functions SDK integration does: it acts as the account
// and, like a client's request, reaches another account's resource by ARN
// or queue URL.
func (a *account) routed(index int) gateway.Service { return routedService{a: a, index: index} }

type routedService struct {
	a     *account
	index int
}

func (x routedService) Name() string         { return x.a.services[x.index].Name() }
func (x routedService) TargetPrefix() string { return x.a.services[x.index].TargetPrefix() }
func (x routedService) Reset()               {}
func (x routedService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(awsapi.WithCaller(r.Context(), x.a.caller()))
	x.a.server.route(x.a, x.index, w, r)
}

// own is svc as the account itself calls it, without routing: the request
// is marked as the emulator's own, which IAM enforcement does not check.
func (a *account) own(svc gateway.Service) gateway.Service { return ownService{Service: svc, a: a} }

type ownService struct {
	gateway.Service
	a *account
}

func (x ownService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	x.Service.ServeHTTP(w, r.WithContext(awsapi.WithCaller(r.Context(), x.a.caller())))
}

// caller is the account itself as the caller of a request the emulator
// makes on its behalf.
func (a *account) caller() awsapi.Caller {
	return awsapi.Caller{Account: a.identity.Account, PrincipalARN: rootARN(a.identity.Account), Internal: true}
}

func rootARN(account string) string { return "arn:aws:iam::" + account + ":root" }

// Caller is who the request comes from: its access key, the account it acts
// in and the principal behind the key. It is the one place that decides the
// account of a request; the gateway's services read it from the request's
// context (awsapi.CallerOf).
//
// The account is, in this order: that of the temporary credentials when STS
// of this emulator issued the key; that of the IAM user whose access key it
// is; the key itself when it is an account id (twelve digits); the account
// the manifest's accessKeys gives it; the default account. No signature is
// checked, and an unsigned request acts in the default account.
func (s *Server) Caller(r *http.Request) awsapi.Caller {
	if c, ok := awsapi.CallerOf(r.Context()); ok {
		return c
	}
	return s.callerOfKey(awsapi.AccessKeyID(r))
}

func (s *Server) callerOfKey(key string) awsapi.Caller {
	c := awsapi.Caller{AccessKeyID: key, Account: s.identity.Account}
	if key == "" {
		return c
	}
	if sess, ok := s.tokens.Session(key); ok {
		c.Account, c.PrincipalARN, c.Issued = sess.Account, sess.ARN, true
		return c
	}
	for _, a := range s.allAccounts() {
		if p, ok := a.targets.IAM.AccessKeyOwner(key); ok {
			c.Account, c.PrincipalARN, c.Issued = a.identity.Account, p.ARN, true
			return c
		}
	}
	if awsapi.IsAccountID(key) {
		c.Account = key
	} else if id, ok := s.accessKeys[key]; ok {
		c.Account = id
	}
	c.PrincipalARN = rootARN(c.Account)
	return c
}

// lookup returns the account with the id; nil when the emulator has none.
func (s *Server) lookup(id string) *account {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.accounts[id]
}

// several reports whether the emulator has more than the default account.
func (s *Server) several() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.accounts) > 1
}

// ensureAccount returns the account with the id, creating it, empty, when
// the emulator has none yet: an account exists from its first use.
func (s *Server) ensureAccount(id string) *account {
	if a := s.lookup(id); a != nil {
		return a
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if a := s.accounts[id]; a != nil {
		return a
	}
	a := s.newAccount(awsapi.Identity{Account: id, Region: s.identity.Region})
	a.services[indexSTS] = s.tokens
	s.accounts[id] = a
	return a
}

// allAccounts returns every account, the default one first, the others by id.
func (s *Server) allAccounts() []*account {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*account, 0, len(s.accounts))
	out = append(out, s.account)
	for _, id := range s.sortedIDsLocked() {
		if a := s.accounts[id]; a != s.account {
			out = append(out, a)
		}
	}
	return out
}

func (s *Server) sortedIDsLocked() []string {
	ids := make([]string, 0, len(s.accounts))
	for id := range s.accounts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Accounts lists the accounts the emulator holds, the default one first.
func (s *Server) Accounts() []string { return s.accountIDs() }

// accountIDs lists the accounts, the default one first.
func (s *Server) accountIDs() []string {
	all := s.allAccounts()
	ids := make([]string, len(all))
	for i, a := range all {
		ids[i] = a.identity.Account
	}
	return ids
}

// iamOf is the IAM of the account; nil when the emulator has no such account.
func (s *Server) iamOf(id string) *iam.Service {
	if a := s.lookup(id); a != nil {
		return a.targets.IAM
	}
	return nil
}

// peer is the account that ref, an ARN or a queue URL, names, when the
// emulator has it; else a itself. A reference that names no account, or one
// the emulator does not have, is a resource of a's own account, as it is in
// an emulator with one account.
func (a *account) peer(ref string) *account {
	id := refAccount(ref)
	if id == "" || id == a.identity.Account {
		return a
	}
	if other := a.server.lookup(id); other != nil {
		return other
	}
	return a
}

// refAccount is the account an ARN or a queue URL names; empty when it
// names none.
func refAccount(ref string) string {
	if strings.HasPrefix(ref, "arn:") {
		return awsapi.ARNAccount(ref)
	}
	if strings.Contains(ref, "://") {
		if u, err := url.Parse(ref); err == nil {
			return pathAccount(u.Path)
		}
	}
	return ""
}

// pathAccount is the account of a queue URL's path, "/<account>/<queue>".
func pathAccount(path string) string {
	first, rest, ok := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if ok && rest != "" && awsapi.IsAccountID(first) {
		return first
	}
	return ""
}

// wireBuckets connects S3, which every account shares, to the services its
// buckets notify: a queue, a topic or a function in the account its ARN
// names, and the EventBridge bus of the bucket's owner.
func (s *Server) wireBuckets() {
	s.buckets.SetQueueNotifier(func(queueARN, messageBody string) error {
		name := queueARN[strings.LastIndex(queueARN, ":")+1:]
		_, err := s.peer(queueARN).targets.SQS.Send(name, sqs.SendInput{Body: messageBody})
		return err
	})
	s.buckets.SetTopicNotifier(func(topicARN, messageBody string) error {
		_, err := s.peer(topicARN).targets.SNS.Publish(topicARN, sns.PublishInput{Message: messageBody, Subject: s3NotificationSubject})
		return err
	})
	s.buckets.SetFunctionNotifier(func(functionARN, messageBody string) error {
		_, err := s.peer(functionARN).targets.Lambda.Invoke(functionARN, []byte(messageBody), true)
		return err
	})
	s.buckets.SetFunctionValidator(func(functionARN string) bool {
		return s.peer(functionARN).targets.Lambda.FunctionExists(functionARN)
	})
	s.buckets.SetEventBridgeNotifier(func(detailType, bucketARN, detail string) error {
		owner := s.account
		if id, ok := s.buckets.BucketOwner(lastARNPart(bucketARN)); ok {
			if a := s.lookup(id); a != nil {
				owner = a
			}
		}
		_, err := owner.targets.EventBridge.PutEvents([]events.Entry{{Source: "aws.s3", DetailType: detailType, Detail: detail, Resources: []string{bucketARN}}})
		return err
	})
}

// handleSNSControl serves the URLs SNS hands to endpoints, which are fetched
// without signing: the topic's ARN names the account.
func (s *Server) handleSNSControl(w http.ResponseWriter, r *http.Request) {
	a := s.account
	q := r.URL.Query()
	for _, name := range []string{"TopicArn", "SubscriptionArn"} {
		if arn := q.Get(name); arn != "" {
			a = s.peer(arn)
			break
		}
	}
	a.targets.SNS.ControlHandler().ServeHTTP(w, r)
}

// handleAccountLambda serves the function URLs and the code of the
// functions of an account other than the default one.
func (s *Server) handleAccountLambda(w http.ResponseWriter, r *http.Request) {
	a := s.lookup(r.PathValue("account"))
	if a == nil {
		http.NotFound(w, r)
		return
	}
	a.targets.Lambda.ControlHandler().ServeHTTP(w, r)
}
