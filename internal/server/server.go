// Package server composes the emulator: the services, the gateway in front of
// them, the manifest they start from and the control endpoints.
package server

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/fault"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/lambda"
	"github.com/stratus-emulator/stratus/internal/manifest"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sts"
)

// Config is what an emulator is built from. Zero fields take the defaults.
type Config struct {
	Identity awsapi.Identity
	Manifest manifest.Manifest
	Clock    clock.Clock
	// DataDir is the existing directory in which S3 keeps object bytes, in a
	// directory of their own that Close removes. Empty: DefaultDataDir.
	DataDir string
	// TTLInterval is how often expired DynamoDB items are deleted in the
	// background, as DynamoDB does. Zero: never by itself, only through
	// ExpireTTL or POST /_stratus/expire-ttl, so tests stay deterministic.
	TTLInterval time.Duration
	// StateDir is the directory the data of the resources the manifest keeps
	// is saved in, and brought back from at start; S3 object bytes are kept
	// under it too, instead of DataDir. Empty: nothing is kept.
	StateDir string
	// StateInterval is how often the state is saved, besides on Close.
	// Zero: DefaultStateInterval.
	StateInterval time.Duration
	// ScheduleInterval is how often the EventBridge scheduled rules and the
	// Scheduler schedules whose time has come are fired in the background. Zero: never by themselves,
	// only through FireSchedules or POST /_stratus/fire-schedules, so tests
	// stay deterministic.
	ScheduleInterval time.Duration
	// IAM says what the emulator does with IAM policies: nothing (IAMOff,
	// the default), deny what they do not allow (IAMEnforce), or allow
	// everything and keep what would have been denied (IAMLog).
	IAM IAMMode
	// EnforceCapacity makes the services refuse what exceeds the capacity
	// of a resource, as AWS does: DynamoDB the reads and writes beyond the
	// provisioned throughput of a table or a global secondary index,
	// Kinesis those beyond the limits of a shard of a stream in the
	// provisioned mode. Off, the default, nothing is ever throttled.
	EnforceCapacity bool
}

// Server is one emulator. It is ready as soon as New returns: the manifest's
// resources already exist, in every account it declares.
//
// The emulator holds several AWS accounts, each a full set of services of
// its own (see account). The embedded account is the default one, that of
// Config.Identity: every request whose credentials name no other account
// acts in it, so an emulator used with one account is that account.
type Server struct {
	*account // the default account

	// resetMu makes a reset one step: two interleaved resets would each find
	// the other's resources in the way.
	resetMu  sync.Mutex
	clock    clock.Clock
	manifest manifest.Manifest
	gateway  *gateway.Gateway
	control  *http.ServeMux
	dataDir  string // this emulator's own directory of object bytes, removed by Close unless it is under stateDir

	stateDir string // empty: nothing is kept

	closeOnce sync.Once
	closed    chan struct{} // closed by Close; stops the background TTL expiry

	lambdaDir string // where Lambda keeps the default account's function code; removed by Close unless it is under stateDir

	// buckets is S3 as the default account sees it. The buckets themselves
	// are shared by every account: bucket names are one namespace.
	buckets *s3.Service
	// tokens is STS, one for every account: a role is assumed in the
	// account its ARN names.
	tokens *sts.Service
	// accessKeys maps the access keys the manifest names to their accounts.
	accessKeys map[string]string

	// enforcer authorizes the requests when IAM is not off; nil when it is,
	// and then no service checks anything.
	enforcer *enforcer
	// faults holds the fault rules; every service asks it before it runs
	// an operation.
	faults *fault.Injector
	// capacity reports whether the services enforce capacity limits.
	capacity bool

	// mu guards accounts.
	mu       sync.RWMutex
	accounts map[string]*account // by account id, the default one included
}

func New(cfg Config) (*Server, error) {
	if cfg.Identity.Account == "" {
		cfg.Identity.Account = awsapi.DefaultAccount
	}
	if cfg.Identity.Region == "" {
		cfg.Identity.Region = awsapi.DefaultRegion
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.System{}
	}
	if err := checkAccounts(cfg); err != nil {
		return nil, err
	}
	dataDir, err := objectDir(cfg)
	if err != nil {
		return nil, err
	}
	fnDir, err := lambdaDirOf(cfg)
	if err != nil {
		if cfg.StateDir == "" {
			_ = os.RemoveAll(dataDir)
		}
		return nil, err
	}
	s := &Server{
		clock:    cfg.Clock,
		manifest: cfg.Manifest,
		control:  http.NewServeMux(),
		dataDir:  dataDir,
		closed:   make(chan struct{}),

		stateDir:   cfg.StateDir,
		lambdaDir:  fnDir,
		buckets:    s3.New(cfg.Identity, cfg.Clock, dataDir),
		accessKeys: cfg.Manifest.AccessKeys,
		accounts:   map[string]*account{},
		faults:     fault.NewInjector(),
		capacity:   cfg.EnforceCapacity,
	}
	s.buckets.SetFaultInjector(s.faults)
	if cfg.IAM != IAMOff {
		s.enforcer = newEnforcer(s, cfg.IAM)
		s.buckets.SetAuthorizer(s.enforcer)
	}
	s.account = s.newAccount(cfg.Identity)
	s.accounts[cfg.Identity.Account] = s.account
	s.tokens = sts.New(cfg.Identity, cfg.Clock, s.targets.IAM)
	if s.enforcer != nil {
		s.tokens.SetAuthorizer(s.enforcer)
	}
	s.tokens.SetFaultInjector(s.faults)
	s.tokens.SetAccounts(s.iamOf, func(key string) string { return s.callerOfKey(key).Account })
	s.wireBuckets()
	s.gateway = s.newGateway()

	s.control.HandleFunc(sns.ControlPath, s.handleSNSControl)
	s.control.Handle(lambda.ControlPath, s.targets.Lambda.ControlHandler())
	s.control.HandleFunc(accountsPath+"{account}/lambda/", s.handleAccountLambda)
	s.control.HandleFunc("POST /_stratus/fire-schedules", s.handleFireSchedules)
	s.control.HandleFunc("GET /_stratus/ready", s.handleReady)
	s.control.HandleFunc("POST /_stratus/reset", s.handleReset)
	s.control.HandleFunc("POST /_stratus/save", s.handleSave)
	s.control.HandleFunc("POST /_stratus/expire-ttl", s.handleExpireTTL)
	s.control.HandleFunc("GET /_stratus/iam/denials", s.handleIAMDenials)
	s.control.HandleFunc("DELETE /_stratus/iam/denials", s.handleIAMDenials)
	s.control.HandleFunc("GET /_stratus/faults", s.handleFaults)
	s.control.HandleFunc("POST /_stratus/faults", s.handleFaults)
	s.control.HandleFunc("DELETE /_stratus/faults", s.handleFaults)
	s.control.HandleFunc("DELETE /_stratus/faults/{id}", s.handleFault)
	// Kept so that health checks written for LocalStack keep working.
	s.control.HandleFunc("GET /_localstack/health", s.handleLocalStackHealth)

	if s.stateDir != "" {
		if err := s.loadState(); err != nil {
			s.closeWithoutSaving()
			return nil, err
		}
	}
	if err := s.applyManifest(); err != nil {
		s.closeWithoutSaving()
		return nil, err
	}
	if cfg.TTLInterval > 0 {
		go s.expireTTLEvery(cfg.TTLInterval)
	}
	if cfg.ScheduleInterval > 0 {
		go s.runSchedulesEvery(cfg.ScheduleInterval)
	}
	if s.stateDir != "" {
		if err := s.Save(); err != nil {
			s.closeWithoutSaving()
			return nil, err
		}
		interval := cfg.StateInterval
		if interval <= 0 {
			interval = DefaultStateInterval
		}
		go s.saveEvery(interval)
	}
	return s, nil
}

// objectDir is the directory S3 keeps object bytes in: under the state
// directory when there is one, else a directory of its own under DataDir, so
// that nothing left by an earlier run is in the way.
func objectDir(cfg Config) (string, error) {
	if cfg.StateDir != "" {
		dir := filepath.Join(cfg.StateDir, "s3")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", fmt.Errorf("creating the state directory: %w", err)
		}
		return dir, nil
	}
	if cfg.DataDir == "" {
		cfg.DataDir = DefaultDataDir()
	}
	dir, err := os.MkdirTemp(cfg.DataDir, "stratus-")
	if err != nil {
		return "", fmt.Errorf("creating the data directory: %w", err)
	}
	return dir, nil
}

// expireTTLEvery deletes the expired DynamoDB items every interval, as
// DynamoDB does in the background, until Close.
func (s *Server) expireTTLEvery(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.closed:
			return
		case <-ticker.C:
			s.ExpireTTL()
		}
	}
}

// ExpireTTL deletes the DynamoDB items whose TTL has passed, in every
// account, and returns how many it deleted.
func (s *Server) ExpireTTL() int {
	n := 0
	for _, a := range s.allAccounts() {
		n += a.targets.DynamoDB.ExpireTTL()
	}
	return n
}

// DefaultDataDir is where object bytes go when Config.DataDir is empty: a
// directory on disk, never /tmp, which is a tmpfs held in memory on many
// systems. It is the user's cache directory, else /var/tmp, which outlives a
// reboot and so is not a tmpfs, else the system's temporary directory.
func DefaultDataDir() string {
	if cache, err := os.UserCacheDir(); err == nil {
		dir := filepath.Join(cache, "stratus")
		if os.MkdirAll(dir, 0o700) == nil {
			return dir
		}
	}
	if info, err := os.Stat("/var/tmp"); err == nil && info.IsDir() {
		return "/var/tmp"
	}
	return os.TempDir()
}

// Close stops the background work and, with a state directory, saves the
// state a last time; without one it removes the object bytes the emulator
// kept on disk. The emulator must not serve requests after it.
func (s *Server) Close() error {
	first := false
	s.closeOnce.Do(func() { close(s.closed); first = true })
	if first {
		s.closeLambdas()
	}
	if s.stateDir != "" {
		if !first {
			return nil
		}
		// The saved state names the object files: they outlive this
		// emulator's objects, for the next emulator on the directory.
		s.buckets.KeepFiles()
		return s.Save()
	}
	return os.RemoveAll(s.dataDir)
}

// closeWithoutSaving stops an emulator that failed to start, leaving its
// state directory, object files included, as it found it.
func (s *Server) closeWithoutSaving() {
	s.closeOnce.Do(func() { close(s.closed) })
	s.closeLambdas()
	if s.stateDir != "" {
		s.buckets.KeepFiles()
		return
	}
	_ = os.RemoveAll(s.dataDir)
}

// Reset returns the emulator to the state it started in: everything is
// dropped, in every account, and the manifest's resources are created again.
// An account the manifest does not declare is gone, with what it held.
func (s *Server) Reset() error {
	s.resetMu.Lock()
	defer s.resetMu.Unlock()
	s.mu.Lock()
	var gone []*account
	for id, a := range s.accounts {
		if !a.declared {
			delete(s.accounts, id)
			gone = append(gone, a)
		}
	}
	s.mu.Unlock()
	for _, a := range gone {
		a.close()
		if s.stateDir != "" {
			_ = os.RemoveAll(s.accountStateDir(a.identity.Account))
		}
	}
	for _, a := range s.allAccounts() {
		for _, svc := range a.services {
			svc.Reset()
		}
	}
	// S3 and STS are shared: the accounts above reset them too, but an
	// account that is gone had buckets of its own.
	s.buckets.Reset()
	s.tokens.Reset()
	s.ClearIAMDenials()
	s.ClearFaults()
	return s.applyManifest()
}

// applyManifest creates the manifest's resources: the default account's,
// then those of each account it declares.
func (s *Server) applyManifest() error {
	if err := s.manifest.Apply(s.targets); err != nil {
		return err
	}
	for _, id := range s.manifest.AccountIDs() {
		a := s.ensureAccount(id)
		if err := s.manifest.Accounts[id].Apply(a.targets); err != nil {
			return fmt.Errorf("account %s: %w", id, err)
		}
	}
	return s.applyManifestFaults()
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Control paths are matched by hand: a ServeMux in front of the services
	// would clean and redirect paths that are valid object keys.
	if strings.HasPrefix(r.URL.Path, "/_stratus/") || strings.HasPrefix(r.URL.Path, "/_localstack/") {
		if r.URL.Path == "/_stratus/" || r.URL.Path == "/_stratus/ui" || strings.HasPrefix(r.URL.Path, "/_stratus/ui/") {
			// The panel shows one account at a time: the one chosen in it.
			s.uiAccount(r).control.ServeHTTP(w, r)
			return
		}
		s.control.ServeHTTP(w, r)
		return
	}
	s.gateway.ServeHTTP(w, r)
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	ready := map[string]any{
		"ready":    true,
		"services": s.gateway.Services(),
		"accounts": s.accountIDs(),
	}
	if mode := s.IAMMode(); mode != IAMOff {
		ready["iam"] = mode.String()
	}
	if s.capacity {
		ready["capacity"] = "enforce"
	}
	awsapi.WriteJSON(w, "application/json", http.StatusOK, ready)
}

func (s *Server) handleReset(w http.ResponseWriter, _ *http.Request) {
	if err := s.Reset(); err != nil {
		awsapi.WriteJSON(w, "application/json", http.StatusInternalServerError,
			map[string]string{"error": err.Error()})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleSave(w http.ResponseWriter, _ *http.Request) {
	if err := s.Save(); err != nil {
		awsapi.WriteJSON(w, "application/json", http.StatusInternalServerError,
			map[string]string{"error": err.Error()})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleExpireTTL(w http.ResponseWriter, _ *http.Request) {
	awsapi.WriteJSON(w, "application/json", http.StatusOK, map[string]int{"deleted": s.ExpireTTL()})
}

func (s *Server) handleLocalStackHealth(w http.ResponseWriter, _ *http.Request) {
	services := map[string]string{}
	for _, name := range s.gateway.Services() {
		services[name] = "running"
	}
	awsapi.WriteJSON(w, "application/json", http.StatusOK, map[string]any{
		"services": services,
		"edition":  "stratus",
	})
}
