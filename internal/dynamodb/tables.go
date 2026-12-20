package dynamodb

import (
	"slices"
	"strings"
)

type indexWire struct {
	IndexName             string
	KeySchema             []keySchemaElement
	Projection            projectionWire
	ProvisionedThroughput *throughputWire
}

type createTableInput struct {
	TableName                 string
	KeySchema                 []keySchemaElement
	AttributeDefinitions      []attributeDefinition
	LocalSecondaryIndexes     []indexWire
	GlobalSecondaryIndexes    []indexWire
	BillingMode               string
	ProvisionedThroughput     *throughputWire
	StreamSpecification       *streamSpecificationInput
	DeletionProtectionEnabled bool
	Tags                      []tag
}

type tableOutput struct {
	TableDescription tableDescription
}

func (s *Service) createTableOp(in createTableInput) (any, error) {
	name, err := s.tableName(in.TableName)
	if err != nil {
		if asAPIError(err).code != "ValidationException" {
			return nil, errValidation("Invalid table ARN: %s is of another account, and a table is created "+
				"in the account of the caller", in.TableName)
		}
		return nil, err
	}
	in.TableName = name
	spec, err := in.spec()
	if err != nil {
		return nil, err
	}
	t, err := s.createTable(spec)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return tableOutput{t.describe("ACTIVE", s.clock.Now())}, nil
}

// spec turns the wire form, key schemas referring to attribute definitions,
// into a TableSpec.
func (in createTableInput) spec() (TableSpec, error) {
	defs := map[string]string{}
	for _, d := range in.AttributeDefinitions {
		if _, dup := defs[d.AttributeName]; dup {
			return TableSpec{}, errValidation("Cannot have two attributes with the same name")
		}
		defs[d.AttributeName] = d.AttributeType
	}
	r := keyResolver{defs: defs, used: map[string]bool{}}
	spec := TableSpec{Name: in.TableName, BillingMode: in.BillingMode, DeletionProtection: in.DeletionProtectionEnabled}
	if in.StreamSpecification != nil {
		viewType, err := in.StreamSpecification.viewType()
		if err != nil {
			return spec, err
		}
		spec.StreamViewType = viewType
	}
	if in.Tags != nil {
		tags, err := tagMap(in.Tags)
		if err != nil {
			return spec, err
		}
		spec.Tags = tags
	}
	pks, sks, err := r.resolve(in.KeySchema, false)
	if err != nil {
		return spec, err
	}
	spec.PartitionKey = pks[0]
	if len(sks) > 0 {
		spec.SortKey = &sks[0]
	}
	for li, list := range []struct {
		wire []indexWire
		into *[]IndexSpec
	}{{in.LocalSecondaryIndexes, &spec.LocalIndexes}, {in.GlobalSecondaryIndexes, &spec.GlobalIndexes}} {
		for _, w := range list.wire {
			ix := IndexSpec{Name: w.IndexName, Projection: Projection{
				Type: w.Projection.ProjectionType, NonKeyAttributes: w.Projection.NonKeyAttributes,
			}}
			if err := r.resolveIndex(w.KeySchema, li == 1, &ix); err != nil {
				return spec, err
			}
			if w.ProvisionedThroughput != nil {
				ix.ReadCapacity = w.ProvisionedThroughput.ReadCapacityUnits
				ix.WriteCapacity = w.ProvisionedThroughput.WriteCapacityUnits
			}
			*list.into = append(*list.into, ix)
		}
	}
	if err := r.checkAllUsed(); err != nil {
		return spec, err
	}
	return spec, in.billing(&spec)
}

// billing applies DynamoDB's default, PROVISIONED, which needs throughput.
func (in createTableInput) billing(spec *TableSpec) error {
	if in.ProvisionedThroughput != nil {
		if in.BillingMode == PayPerRequest {
			return errValidation("One or more parameter values were invalid: Neither ReadCapacityUnits nor " +
				"WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST")
		}
		spec.ReadCapacity = in.ProvisionedThroughput.ReadCapacityUnits
		spec.WriteCapacity = in.ProvisionedThroughput.WriteCapacityUnits
	}
	if spec.BillingMode == "" {
		spec.BillingMode = Provisioned
	}
	return nil
}

// keyResolver looks key schema attributes up in the attribute definitions
// and records which definitions were used.
type keyResolver struct {
	defs map[string]string
	used map[string]bool
}

// resolve turns a wire key schema into the attributes of the partition key
// and of the sort key. A table and a local index have one HASH attribute and
// at most one RANGE attribute; multi lets a global index have up to four of
// each, the HASH attributes first.
func (r keyResolver) resolve(ks []keySchemaElement, multi bool) (pks, sks []KeyAttribute, err error) {
	switch {
	case len(ks) < 1 || (!multi && len(ks) > 2):
		return nil, nil, errValidation("1 validation error detected: Value '%v' at 'keySchema' failed to satisfy "+
			"constraint: Member must have length less than or equal to 2 and greater than or equal to 1", ks)
	case ks[0].KeyType != "HASH":
		return nil, nil, errValidation("Invalid KeySchema: The first KeySchemaElement is not a HASH key type")
	case !multi && len(ks) == 2 && ks[1].KeyType != "RANGE":
		return nil, nil, errValidation("Invalid KeySchema: The second KeySchemaElement is not a RANGE key type")
	}
	for _, k := range ks {
		t, ok := r.defs[k.AttributeName]
		if !ok {
			return nil, nil, errValidation("One or more parameter values were invalid: Some index key attributes "+
				"are not defined in AttributeDefinitions. Keys: [%s], AttributeDefinitions: [%s]",
				k.AttributeName, strings.Join(sortedKeys(r.defs), ", "))
		}
		r.used[k.AttributeName] = true
		key := KeyAttribute{Name: k.AttributeName, Type: t}
		switch {
		case k.KeyType == "HASH" && len(sks) > 0:
			return nil, nil, errValidation("Invalid KeySchema: The HASH key attribute %s follows a RANGE key "+
				"attribute; the partition key attributes come first", k.AttributeName)
		case k.KeyType == "HASH":
			pks = append(pks, key)
		case k.KeyType == "RANGE":
			sks = append(sks, key)
		default:
			return nil, nil, errValidation("1 validation error detected: Value '%s' at 'keySchema.member.keyType' "+
				"failed to satisfy constraint: Member must satisfy enum value set: [HASH, RANGE]", k.KeyType)
		}
	}
	if len(pks) > maxKeyAttributes || len(sks) > maxKeyAttributes {
		return nil, nil, errValidation("One or more parameter values were invalid: Index KeySchema has %d "+
			"partition keys and %d sort keys; a global secondary index supports up to %d partition keys and up "+
			"to %d sort keys", len(pks), len(sks), maxKeyAttributes, maxKeyAttributes)
	}
	return pks, sks, nil
}

// resolveIndex resolves the key schema of a secondary index into ix.
func (r keyResolver) resolveIndex(ks []keySchemaElement, global bool, ix *IndexSpec) error {
	pks, sks, err := r.resolve(ks, global)
	if err != nil {
		return err
	}
	ix.PartitionKey = pks[0]
	if len(pks) > 1 {
		ix.PartitionKeys = pks
	}
	if len(sks) > 0 {
		ix.SortKey = &sks[0]
	}
	if len(sks) > 1 {
		ix.SortKeys = sks
	}
	return nil
}

func (r keyResolver) checkAllUsed() error {
	if len(r.used) == len(r.defs) {
		return nil
	}
	return errValidation("One or more parameter values were invalid: Some AttributeDefinitions are not "+
		"used. AttributeDefinitions: [%s], keys used: [%s]",
		strings.Join(sortedKeys(r.defs), ", "), strings.Join(sortedKeys(r.used), ", "))
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

type tableNameInput struct {
	TableName string
}

func (s *Service) deleteTableOp(in tableNameInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(in.TableName)
	if err != nil {
		return nil, err
	}
	if t.deletionProtection {
		return nil, errValidation("Resource cannot be deleted as it is currently protected against deletion. " +
			"Disable deletion protection first.")
	}
	now := s.clock.Now()
	d := t.describe("DELETING", now)
	delete(s.tables, t.spec.Name)
	if t.stream != nil {
		t.stream.disable(now)
	}
	return tableOutput{d}, nil
}

func (s *Service) describeTableOp(in tableNameInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(in.TableName)
	if err != nil {
		return nil, err
	}
	return map[string]tableDescription{"Table": t.describe("ACTIVE", s.clock.Now())}, nil
}

type listTablesInput struct {
	ExclusiveStartTableName string
	Limit                   *int
}

type listTablesOutput struct {
	TableNames             []string
	LastEvaluatedTableName string `json:",omitempty"`
}

func (s *Service) listTablesOp(in listTablesInput) (any, error) {
	limit := 100
	if in.Limit != nil {
		if *in.Limit < 1 || *in.Limit > 100 {
			return nil, errValidation("1 validation error detected: Value '%d' at 'limit' failed to satisfy "+
				"constraint: Member must have value less than or equal to 100 and greater than or equal to 1",
				*in.Limit)
		}
		limit = *in.Limit
	}
	s.mu.Lock()
	names := s.tableNames()
	s.mu.Unlock()
	if in.ExclusiveStartTableName != "" {
		at, found := slices.BinarySearch(names, in.ExclusiveStartTableName)
		if found {
			at++
		}
		names = names[at:]
	}
	out := listTablesOutput{TableNames: names}
	if len(names) > limit {
		out.TableNames = names[:limit]
		out.LastEvaluatedTableName = names[limit-1]
	}
	return out, nil
}
