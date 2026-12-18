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
	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/iam"
	"github.com/stratus-emulator/stratus/internal/kinesis"
	"github.com/stratus-emulator/stratus/internal/lambda"
	"github.com/stratus-emulator/stratus/internal/manifest"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/scheduler"
	"github.com/stratus-emulator/stratus/internal/secretsmanager"
	"github.com/stratus-emulator/stratus/internal/sfn"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
	"github.com/stratus-emulator/stratus/internal/ssm"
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
	// ScheduleInterval is how often the EventBridge scheduled rules whose
	// time has come are fired in the background. Zero: never by themselves,
	// only through FireSchedules or POST /_stratus/fire-schedules, so tests
	// stay deterministic.
	ScheduleInterval time.Duration
}

// Server is one emulator. It is ready as soon as New returns: the manifest's
// resources already exist.
type Server struct {
	// resetMu makes a reset one step: two interleaved resets would each find
	// the other's resources in the way.
	resetMu  sync.Mutex
	identity awsapi.Identity
	manifest manifest.Manifest
	targets  manifest.Targets
	gateway  *gateway.Gateway
	control  *http.ServeMux
	dataDir  string // this emulator's own directory of object bytes, removed by Close unless it is under stateDir

	stateDir    string // empty: nothing is kept
	persistence manifest.Persistence

	closeOnce sync.Once
	closed    chan struct{} // closed by Close; stops the background TTL expiry

	schedules *scheduler.Service
	lambdaDir string // where Lambda keeps function code; removed by Close unless it is under stateDir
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
	dataDir, err := objectDir(cfg)
	if err != nil {
		return nil, err
	}
	queues := sqs.New(cfg.Identity, cfg.Clock)
	streams := kinesis.New(cfg.Identity, cfg.Clock)
	buckets := s3.New(cfg.Identity, cfg.Clock, dataDir)
	buckets.SetQueueNotifier(notifyQueue(queues))
	tables := dynamodb.New(cfg.Identity, cfg.Clock)
	secrets := secretsmanager.New(cfg.Identity, cfg.Clock)
	parameters := ssm.New(cfg.Identity, cfg.Clock)
	machines := sfn.New(cfg.Identity, cfg.Clock)
	machines.RegisterIntegration(sqsSendMessageResource, sqsSendMessage(queues))
	identities := iam.New(cfg.Identity, cfg.Clock)
	tokens := sts.New(cfg.Identity, cfg.Clock, identities)
	topics := sns.New(cfg.Identity, cfg.Clock)
	wireSNS(topics, queues, buckets, machines)
	registerServiceIntegrations(machines, queues, streams, tables, buckets)
	bus := events.New(cfg.Identity, cfg.Clock)
	wireEvents(bus, queues, topics, streams, machines, buckets)
	fnDir, err := lambdaDirOf(cfg)
	if err != nil {
		if cfg.StateDir == "" {
			_ = os.RemoveAll(dataDir)
		}
		return nil, err
	}
	functions := lambda.New(lambda.Config{Identity: cfg.Identity, Clock: cfg.Clock, Dir: fnDir,
		SQS: queues, Kinesis: streams, DynamoDB: tables, SNS: topics, S3: buckets})
	wireLambda(functions, topics, buckets, machines)
	wireEventsToLambda(bus, functions)
	s := &Server{
		identity: cfg.Identity,
		manifest: cfg.Manifest,
		targets:  manifest.Targets{Identity: cfg.Identity, SQS: queues, Kinesis: streams, S3: buckets, DynamoDB: tables, SFN: machines, SecretsManager: secrets, SSM: parameters},
		gateway:  gateway.New(queues, streams, buckets, tables, machines, secrets, parameters, topics).WithFallback(buckets),
		control:  http.NewServeMux(),
		dataDir:  dataDir,
		closed:   make(chan struct{}),

		stateDir:    cfg.StateDir,
		persistence: cfg.Manifest.PersistenceFor(cfg.StateDir != ""),
	}
	s.gateway.Register(tables.StreamsAPI())
	s.targets.IAM = identities
	s.gateway.Add(identities, tokens)
	s.targets.SNS = topics
	s.control.Handle(sns.ControlPath, topics.ControlHandler())
	s.gateway.Add(bus)
	s.targets.EventBridge = bus
	s.addScheduler(bus, cfg.Clock)
	s.control.HandleFunc("POST /_stratus/fire-schedules", s.handleFireSchedules)
	s.targets.Lambda, s.lambdaDir = functions, fnDir
	s.gateway.Add(functions)
	s.control.Handle(lambda.ControlPath, functions.ControlHandler())
	s.control.HandleFunc("GET /_stratus/ready", s.handleReady)
	s.control.HandleFunc("POST /_stratus/reset", s.handleReset)
	s.control.HandleFunc("POST /_stratus/save", s.handleSave)
	s.control.HandleFunc("POST /_stratus/expire-ttl", s.handleExpireTTL)
	s.registerUI()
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
			s.targets.DynamoDB.ExpireTTL()
		}
	}
}

// ExpireTTL deletes the DynamoDB items whose TTL has passed and returns how
// many it deleted.
func (s *Server) ExpireTTL() int { return s.targets.DynamoDB.ExpireTTL() }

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
		s.closeLambda()
	}
	if s.stateDir != "" {
		if !first {
			return nil
		}
		// The saved state names the object files: they outlive this
		// emulator's objects, for the next emulator on the directory.
		s.targets.S3.KeepFiles()
		return s.Save()
	}
	return os.RemoveAll(s.dataDir)
}

// closeWithoutSaving stops an emulator that failed to start, leaving its
// state directory, object files included, as it found it.
func (s *Server) closeWithoutSaving() {
	s.closeOnce.Do(func() { close(s.closed) })
	s.closeLambda()
	if s.stateDir != "" {
		s.targets.S3.KeepFiles()
		return
	}
	_ = os.RemoveAll(s.dataDir)
}

// Reset returns the emulator to the state it started in: everything is
// dropped and the manifest's resources are created again.
func (s *Server) Reset() error {
	s.resetMu.Lock()
	defer s.resetMu.Unlock()
	s.gateway.Reset()
	return s.applyManifest()
}

func (s *Server) applyManifest() error {
	return s.manifest.Apply(s.targets)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Control paths are matched by hand: a ServeMux in front of the services
	// would clean and redirect paths that are valid object keys.
	if strings.HasPrefix(r.URL.Path, "/_stratus/") || strings.HasPrefix(r.URL.Path, "/_localstack/") {
		s.control.ServeHTTP(w, r)
		return
	}
	s.gateway.ServeHTTP(w, r)
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	awsapi.WriteJSON(w, "application/json", http.StatusOK, map[string]any{
		"ready":    true,
		"services": s.gateway.Services(),
	})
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
