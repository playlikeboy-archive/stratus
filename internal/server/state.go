package server

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/manifest"
)

// DefaultStateInterval is how often the state is saved when
// Config.StateInterval is zero.
const DefaultStateInterval = 10 * time.Second

// persistentService is a service whose state can be saved and brought back.
type persistentService interface {
	Snapshot(keep func(name string) bool) ([]byte, error)
	Restore(data []byte, keep func(name string) bool) error
}

// stateFile is one service's state in the state directory.
type stateFile struct {
	service string // as the manifest's persistence names it
	file    string
	svc     persistentService
}

// The state directory holds the default account's state at its top, one
// file per service, as it did before there were accounts: a directory
// written then is the default account's. Every other account has the same
// files in a directory of its own, accounts/<account id>. S3 is the
// exception: its buckets are shared, so s3.json at the top holds every
// account's buckets, each with its owner.

// stateFiles are the files of the account's state, except Step Functions'.
func (a *account) stateFiles() []stateFile {
	files := []stateFile{
		{manifest.ServiceSQS, "sqs.json", a.targets.SQS},
		{manifest.ServiceKinesis, "kinesis.json", a.targets.Kinesis},
	}
	if a == a.server.account {
		files = append(files, stateFile{manifest.ServiceS3, "s3.json", a.targets.S3})
	}
	return append(files,
		stateFile{manifest.ServiceDynamoDB, "dynamodb.json", a.targets.DynamoDB},
		stateFile{manifest.ServiceSecretsManager, "secretsmanager.json", a.targets.SecretsManager},
		stateFile{manifest.ServiceSSM, "ssm.json", a.targets.SSM},
		stateFile{manifest.ServiceIAM, "iam.json", a.targets.IAM},
		stateFile{manifest.ServiceSNS, "sns.json", a.targets.SNS},
		stateFile{manifest.ServiceEventBridge, "events.json", a.targets.EventBridge},
		stateFile{manifest.ServiceScheduler, "scheduler.json", a.schedules},
		stateFile{manifest.ServiceLambda, "lambda.json", a.targets.Lambda},
	)
}

// machinesFile is Step Functions' state, brought back last, after every
// account's other services: a restored execution may resume at a Task that
// calls another service, of its own account or another.
func (a *account) machinesFile() stateFile {
	return stateFile{manifest.ServiceStepFunctions, "stepfunctions.json", a.targets.SFN}
}

// accountStateDir is the directory of the account's state: the state
// directory itself for the default account.
func (s *Server) accountStateDir(id string) string {
	if id == s.identity.Account {
		return s.stateDir
	}
	return filepath.Join(s.stateDir, "accounts", id)
}

// keep is the filter of the account's resources of a service that are kept.
// A bucket follows the settings of the account whose manifest declares it,
// whoever owns it now; one the manifest does not declare, the default
// account's.
func (a *account) keep(service string) func(name string) bool {
	if service != manifest.ServiceS3 {
		return a.persistence.Filter(service)
	}
	s := a.server
	declaring := map[string]manifest.Persistence{}
	for _, id := range s.manifest.AccountIDs() {
		settings := s.manifest.Accounts[id]
		if settings.Persistence == nil {
			settings.Persistence = s.manifest.Persistence
		}
		p := settings.PersistenceFor(s.stateDir != "")
		for _, b := range settings.S3.Buckets {
			declaring[b.Name] = p
		}
	}
	return func(name string) bool {
		if p, ok := declaring[name]; ok {
			return p.Keeps(service, name)
		}
		return a.persistence.Keeps(service, name)
	}
}

// loadState brings back the state saved in the state directory, the
// resources the manifest keeps only: the default account's, and that of
// every account with a directory under accounts/. A service without a saved
// state starts empty; S3's directory then loses the bytes of an earlier run.
func (s *Server) loadState() error {
	accounts := []*account{s.account}
	entries, err := os.ReadDir(filepath.Join(s.stateDir, "accounts"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("reading the saved state: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() && awsapi.IsAccountID(e.Name()) && e.Name() != s.identity.Account {
			accounts = append(accounts, s.ensureAccount(e.Name()))
		}
	}
	for _, a := range accounts {
		for _, f := range a.stateFiles() {
			if err := a.load(f); err != nil {
				return err
			}
		}
	}
	for _, a := range accounts {
		if err := a.load(a.machinesFile()); err != nil {
			return err
		}
	}
	return nil
}

func (a *account) load(f stateFile) error {
	path := filepath.Join(a.server.accountStateDir(a.identity.Account), f.file)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		if f.service != manifest.ServiceS3 {
			return nil
		}
		data = []byte(`{"format":1}`) // no buckets: every file of the directory goes
	} else if err != nil {
		return fmt.Errorf("reading the saved state: %w", err)
	}
	if err := f.svc.Restore(data, a.keep(f.service)); err != nil {
		return fmt.Errorf("%s: %w; delete it to start that service empty", path, err)
	}
	return nil
}

// Save writes the state of the resources the manifest keeps to the state
// directory, one file per service and account, each replaced at once: a
// crash leaves either the earlier state or this one. Without a state
// directory it does nothing.
func (s *Server) Save() error {
	if s.stateDir == "" {
		return nil
	}
	s.resetMu.Lock()
	defer s.resetMu.Unlock()
	var errs []error
	for _, a := range s.allAccounts() {
		dir := s.accountStateDir(a.identity.Account)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			errs = append(errs, fmt.Errorf("saving the state of account %s: %w", a.identity.Account, err))
			continue
		}
		for _, f := range append(a.stateFiles(), a.machinesFile()) {
			data, err := f.svc.Snapshot(a.keep(f.service))
			if err == nil {
				err = writeFileAtomic(filepath.Join(dir, f.file), data)
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("saving the %s state: %w", f.service, err))
			}
		}
	}
	return errors.Join(errs...)
}

// writeFileAtomic replaces path with data through a synced temporary file
// renamed over it.
func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// saveEvery saves the state every interval until Close.
func (s *Server) saveEvery(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.closed:
			return
		case <-ticker.C:
			if err := s.Save(); err != nil {
				slog.Error("saving the state failed", "error", err)
			}
		}
	}
}
