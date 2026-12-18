package sfn

// The operations on versions and aliases.

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// checkVersionDescription refuses a versionDescription without publish, as
// CreateStateMachine and UpdateStateMachine do.
func checkVersionDescription(publish bool, description *string) error {
	if description == nil {
		return nil
	}
	if !publish {
		return errValidation("versionDescription can only be set when publish is true.")
	}
	return checkDescription("versionDescription", *description)
}

// describeVersion adds what DescribeStateMachine shows of a revision or
// version.
func describeVersion(out map[string]any, m machine) {
	if m.revision != "" {
		out["revisionId"] = m.revision
	}
	if m.version != 0 && m.description != "" {
		out["description"] = m.description
	}
}

type publishInput struct {
	StateMachineArn string //nolint:revive // the wire name
	RevisionId      string //nolint:revive // the wire name
	Description     string
}

func (s *Service) opPublishStateMachineVersion(in publishInput) (any, error) {
	v, err := s.publishVersion(in.StateMachineArn, in.RevisionId, in.Description)
	if err != nil {
		return nil, err
	}
	return map[string]any{"stateMachineVersionArn": s.versionARN(v.name, v.version), "creationDate": epoch(v.created)}, nil
}

func (s *Service) opListStateMachineVersions(in listInput) (any, error) {
	all, err := s.listVersions(in.StateMachineArn)
	if err != nil {
		return nil, err
	}
	items, next, err := page(all, in.MaxResults, in.NextToken)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, len(items))
	for i, v := range items {
		out[i] = map[string]any{"stateMachineVersionArn": v.arn, "creationDate": epoch(v.created)}
	}
	return withToken(map[string]any{"stateMachineVersions": out}, next), nil
}

type versionInput struct {
	StateMachineVersionArn string //nolint:revive // the wire name
}

func (s *Service) opDeleteStateMachineVersion(in versionInput) (any, error) {
	return empty{}, s.deleteVersion(in.StateMachineVersionArn)
}

type aliasInput struct {
	StateMachineAliasArn string //nolint:revive // the wire name
	Name                 string
	Description          *string
	RoutingConfiguration []routeInput
}

func (s *Service) routingView(a alias) []map[string]any {
	out := make([]map[string]any, len(a.routes))
	for i, r := range a.routes {
		out[i] = map[string]any{"stateMachineVersionArn": s.versionARN(a.machine, r.version), "weight": r.weight}
	}
	return out
}

func (s *Service) opCreateStateMachineAlias(in aliasInput) (any, error) {
	if in.Name == "" || in.RoutingConfiguration == nil {
		return nil, apiError("MissingRequiredParameter", "name and routingConfiguration are required.")
	}
	a, err := s.createAlias(in.Name, deref(in.Description), in.RoutingConfiguration)
	if err != nil {
		return nil, err
	}
	return map[string]any{"stateMachineAliasArn": a.arn, "creationDate": epoch(a.created)}, nil
}

func (s *Service) opDescribeStateMachineAlias(in aliasInput) (any, error) {
	a, err := s.describeAlias(in.StateMachineAliasArn)
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"stateMachineAliasArn": a.arn, "name": a.name, "routingConfiguration": s.routingView(a),
		"creationDate": epoch(a.created), "updateDate": epoch(a.updated),
	}
	if a.description != "" {
		out["description"] = a.description
	}
	return out, nil
}

func (s *Service) opUpdateStateMachineAlias(in aliasInput) (any, error) {
	at, err := s.updateAlias(in.StateMachineAliasArn, in.Description, in.RoutingConfiguration)
	if err != nil {
		return nil, err
	}
	return map[string]any{"updateDate": epoch(at)}, nil
}

func (s *Service) opDeleteStateMachineAlias(in aliasInput) (any, error) {
	return empty{}, s.deleteAlias(in.StateMachineAliasArn)
}

func (s *Service) opListStateMachineAliases(in listInput) (any, error) {
	all, err := s.listAliases(in.StateMachineArn)
	if err != nil {
		return nil, err
	}
	items, next, err := page(all, in.MaxResults, in.NextToken)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, len(items))
	for i, a := range items {
		out[i] = map[string]any{"stateMachineAliasArn": a.arn, "creationDate": epoch(a.created)}
	}
	return withToken(map[string]any{"stateMachineAliases": out}, next), nil
}
