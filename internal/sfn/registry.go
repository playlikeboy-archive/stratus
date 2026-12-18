package sfn

import (
	"context"
	"encoding/json"
	"strings"
)

// IntegrationResolver finds the integration of Task resources that no single
// exact registration can name, such as every function ARN of a service. It
// returns false for a resource it does not handle.
type IntegrationResolver func(resource string) (Integration, bool)

type namedResolver struct {
	name    string
	resolve IntegrationResolver
}

// RegisterIntegrationResolver adds a resolver, tried after the exact
// registrations of RegisterIntegration, in the order the resolvers were
// registered. Registering a name again replaces that resolver in place.
func (s *Service) RegisterIntegrationResolver(name string, r IntegrationResolver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.resolvers {
		if s.resolvers[i].name == name {
			s.resolvers[i].resolve = r
			return
		}
	}
	s.resolvers = append(s.resolvers, namedResolver{name: name, resolve: r})
}

// SDKAction runs one action of an AWS SDK integration,
// "arn:aws:states:::aws-sdk:<service>:<action>". action is the resource's
// camelCase action, such as "putItem"; parameters are the Task's parameters,
// whose field names are the API's (PascalCase). It returns the response with
// PascalCase field names, or an *IntegrationError named as Step Functions
// names the service's errors, such as "DynamoDb.ConditionalCheckFailedException".
type SDKAction func(ctx context.Context, action string, parameters json.RawMessage) (json.RawMessage, error)

// sdkPrefix starts the resource of every AWS SDK integration.
const sdkPrefix = "arn:aws:states:::aws-sdk:"

// RegisterSDKIntegration makes fn run the AWS SDK integrations of service,
// the name in "arn:aws:states:::aws-sdk:<service>:<action>", for example
// "dynamodb". Registering a service again replaces it.
func (s *Service) RegisterSDKIntegration(service string, fn SDKAction) {
	prefix := sdkPrefix + service + ":"
	s.RegisterIntegrationResolver("aws-sdk:"+service, func(resource string) (Integration, bool) {
		action, ok := strings.CutPrefix(resource, prefix)
		if !ok || action == "" || strings.ContainsAny(action, ":.") {
			return nil, false
		}
		return func(ctx context.Context, parameters json.RawMessage) (json.RawMessage, error) {
			return fn(ctx, action, parameters)
		}, true
	})
}
