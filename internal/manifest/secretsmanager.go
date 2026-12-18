package manifest

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/stratus-emulator/stratus/internal/secretsmanager"
)

type SecretsManager struct {
	// Persistence keeps the data of every secret across a restart of an emulator
	// given -state-dir; unset, it follows the manifest's.
	Persistence *bool    `yaml:"persistence"`
	Secrets     []Secret `yaml:"secrets"`
}

// Secret is declared with its value, either inline or in a file named
// relative to the manifest.
type Secret struct {
	Name      string  `yaml:"name"`
	Value     *string `yaml:"value"`
	ValueFile string  `yaml:"valueFile"`
	// Persistence keeps the data of this secret across a restart of an emulator
	// given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

func (s SecretsManager) validate() error {
	names := map[string]bool{}
	for i, sec := range s.Secrets {
		switch {
		case sec.Name == "":
			return fmt.Errorf("secretsManager.secrets[%d]: name is required", i)
		case names[sec.Name]:
			return fmt.Errorf("secretsManager.secrets: %q is declared twice", sec.Name)
		case (sec.Value == nil) == (sec.ValueFile == ""):
			return fmt.Errorf("secretsManager.secrets: %q needs exactly one of value and valueFile", sec.Name)
		}
		names[sec.Name] = true
	}
	return nil
}

// readValueFiles loads the secret values kept in files, which are named
// relative to dir.
func (s SecretsManager) readValueFiles(dir string) error {
	for i, sec := range s.Secrets {
		if sec.ValueFile == "" {
			continue
		}
		file := sec.ValueFile
		if !filepath.IsAbs(file) {
			file = filepath.Join(dir, file)
		}
		data, err := os.ReadFile(file) //nolint:gosec // the operator names the file
		if err != nil {
			return fmt.Errorf("secret %q: %w", sec.Name, err)
		}
		value := string(data)
		s.Secrets[i].Value = &value
	}
	return nil
}

// apply creates the secrets that do not exist. One kept from an earlier run
// keeps its value.
func (s SecretsManager) apply(svc *secretsmanager.Service) error {
	for _, sec := range s.Secrets {
		if err := svc.EnsureSecret(sec.Name, *sec.Value); err != nil {
			return fmt.Errorf("secret %q: %w", sec.Name, err)
		}
	}
	return nil
}
