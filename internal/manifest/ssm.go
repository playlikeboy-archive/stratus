package manifest

import (
	"fmt"

	"github.com/stratus-emulator/stratus/internal/ssm"
)

type SSM struct {
	// Persistence keeps the data of every parameter across a restart of an emulator
	// given -state-dir; unset, it follows the manifest's.
	Persistence *bool       `yaml:"persistence"`
	Parameters  []Parameter `yaml:"parameters"`
}

type Parameter struct {
	Name  string `yaml:"name"`
	Value string `yaml:"value"`
	// Type is String (the default), StringList or SecureString.
	Type string `yaml:"type"`
	// Persistence keeps the data of this parameter across a restart of an emulator
	// given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

func (s SSM) validate() error {
	names := map[string]bool{}
	for i, p := range s.Parameters {
		switch {
		case p.Name == "":
			return fmt.Errorf("ssm.parameters[%d]: name is required", i)
		case names[p.Name]:
			return fmt.Errorf("ssm.parameters: %q is declared twice", p.Name)
		case p.Value == "":
			return fmt.Errorf("ssm.parameters: %q needs a value", p.Name)
		case p.Type != "" && p.Type != "String" && p.Type != "StringList" && p.Type != "SecureString":
			return fmt.Errorf("ssm.parameters: %q has the type %q; it must be String, StringList or SecureString", p.Name, p.Type)
		}
		names[p.Name] = true
	}
	return nil
}

// apply creates the parameters that do not exist. One kept from an earlier
// run keeps its value.
func (s SSM) apply(svc *ssm.Service) error {
	for _, p := range s.Parameters {
		if err := svc.EnsureParameter(p.Name, p.Value, p.Type); err != nil {
			return fmt.Errorf("ssm parameter %q: %w", p.Name, err)
		}
	}
	return nil
}
