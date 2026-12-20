package manifest

import (
	"fmt"

	"github.com/stratus-emulator/stratus/internal/fault"
)

// Fault is a fault rule the emulator starts with: the API calls it matches
// fail, answer late, or both. A reset brings it back.
type Fault struct {
	// Service is the service whose calls the rule matches: "dynamodb",
	// "sqs", "s3"..., or "*" for every service.
	Service string `yaml:"service"`
	// Operation is the API operation; empty matches every one.
	Operation string `yaml:"operation"`
	// Resource is a resource the call names, by ARN or by name; empty
	// matches every call.
	Resource string `yaml:"resource"`
	// Account is the account the call acts in; empty matches every one.
	Account string `yaml:"account"`
	// Kind is throttling, internal-error, service-unavailable or error.
	Kind string `yaml:"kind"`
	// Code, Status and Message spell the error out, in place of the kind's.
	Code    string `yaml:"code"`
	Status  int    `yaml:"status"`
	Message string `yaml:"message"`
	// Count is how many calls the rule applies to; 0 is every call.
	Count int `yaml:"count"`
	// Probability is the chance that the rule applies to a call it matches;
	// 0 is always.
	Probability float64 `yaml:"probability"`
	// Delay is how long a call the rule applies to waits: "250ms", "2s".
	Delay string `yaml:"delay"`
}

// Rule is the fault as the injector takes it.
func (f Fault) Rule() (fault.Rule, error) {
	delay, err := fault.ParseDelay(f.Delay)
	if err != nil {
		return fault.Rule{}, err
	}
	return fault.Normalize(fault.Rule{
		Service: f.Service, Operation: f.Operation, Resource: f.Resource, Account: f.Account,
		Kind: f.Kind, Code: f.Code, Status: f.Status, Message: f.Message,
		Count: f.Count, Probability: f.Probability, Delay: fault.Duration(delay),
	})
}

func validateFaults(faults []Fault) error {
	for i, f := range faults {
		if _, err := f.Rule(); err != nil {
			return fmt.Errorf("faults[%d]: %w", i, err)
		}
	}
	return nil
}
