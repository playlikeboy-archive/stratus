package dynamodb

import (
	"encoding/json"
	"slices"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

type streamSpecificationInput struct {
	StreamEnabled  *bool
	StreamViewType string
}

// viewType is the view type of a stream the specification enables; empty
// when it disables the stream.
func (in streamSpecificationInput) viewType() (string, error) {
	if in.StreamEnabled == nil {
		return "", errValidation("1 validation error detected: Value null at 'streamSpecification.streamEnabled' " +
			"failed to satisfy constraint: Member must not be null")
	}
	if err := checkStreamViewType(in.StreamViewType); err != nil {
		return "", err
	}
	if !*in.StreamEnabled {
		return "", nil
	}
	if in.StreamViewType == "" {
		return "", errValidation("One or more parameter values were invalid: StreamViewType is required when " +
			"StreamEnabled is true")
	}
	return in.StreamViewType, nil
}

type gsiCreate struct {
	IndexName             string
	KeySchema             []keySchemaElement
	Projection            projectionWire
	ProvisionedThroughput *throughputWire
}

type gsiUpdate struct {
	IndexName             string
	ProvisionedThroughput *throughputWire
}

type gsiDelete struct {
	IndexName string
}

type gsiUpdateAction struct {
	Create *gsiCreate
	Update *gsiUpdate
	Delete *gsiDelete
}

type updateTableInput struct {
	TableName                   string
	AttributeDefinitions        []attributeDefinition
	BillingMode                 string
	ProvisionedThroughput       *throughputWire
	GlobalSecondaryIndexUpdates []gsiUpdateAction
	StreamSpecification         *streamSpecificationInput
	DeletionProtectionEnabled   *bool

	// Accepted and without effect, as on CreateTable.
	SSESpecification   json.RawMessage
	TableClass         json.RawMessage
	OnDemandThroughput json.RawMessage
	WarmThroughput     json.RawMessage

	// Global tables, which stratus does not emulate.
	ReplicaUpdates            json.RawMessage
	MultiRegionConsistency    json.RawMessage
	GlobalTableWitnessUpdates json.RawMessage
}

// updateTableOp changes a table in place. Every change is complete when it
// answers: the table, and an index it creates, are ACTIVE at once, and a new
// global index is backfilled from the items already there.
func (s *Service) updateTableOp(in updateTableInput) (any, error) {
	for name, v := range map[string]json.RawMessage{
		"ReplicaUpdates": in.ReplicaUpdates, "MultiRegionConsistency": in.MultiRegionConsistency,
		"GlobalTableWitnessUpdates": in.GlobalTableWitnessUpdates,
	} {
		if v != nil {
			return nil, errValidation("stratus does not emulate global tables: %s is not supported", name)
		}
	}
	if in.BillingMode == "" && in.ProvisionedThroughput == nil && len(in.GlobalSecondaryIndexUpdates) == 0 &&
		in.StreamSpecification == nil && in.DeletionProtectionEnabled == nil && in.SSESpecification == nil &&
		in.TableClass == nil && in.OnDemandThroughput == nil && in.WarmThroughput == nil {
		return nil, errValidation("At least one of ProvisionedThroughput, BillingMode, UpdateStreamEnabled, " +
			"GlobalSecondaryIndexUpdates or SSESpecification or ReplicaUpdates is required")
	}
	if err := in.checkOneOperation(); err != nil {
		return nil, err
	}
	var viewType string
	if in.StreamSpecification != nil {
		var err error
		if viewType, err = in.StreamSpecification.viewType(); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(in.TableName)
	if err != nil {
		return nil, err
	}
	next := t.spec
	next.SortKey = cloneKey(t.spec.SortKey)
	next.LocalIndexes = cloneIndexes(t.spec.LocalIndexes)
	next.GlobalIndexes = cloneIndexes(t.spec.GlobalIndexes)
	if err := in.updateBilling(t, &next); err != nil {
		return nil, err
	}
	if err := in.updateIndexes(t, &next); err != nil {
		return nil, err
	}
	if in.StreamSpecification != nil {
		enabled := t.stream != nil && t.stream.enabled
		switch {
		case viewType != "" && enabled:
			return nil, errValidation("Table already has an enabled stream: TableName: %s", t.spec.Name)
		case viewType == "" && !enabled:
			return nil, errValidation("One or more parameter values were invalid: The table has no enabled " +
				"stream to disable")
		}
	}
	norm, err := next.normalised()
	if err != nil {
		return nil, err
	}

	now := s.clock.Now()
	if norm.BillingMode == Provisioned {
		oldRead, oldWrite := t.spec.ReadCapacity, t.spec.WriteCapacity
		if t.spec.BillingMode == PayPerRequest {
			oldRead, oldWrite = 0, 0
		}
		t.throughput.record(oldRead, oldWrite, norm.ReadCapacity, norm.WriteCapacity, now)
	} else if t.spec.BillingMode != PayPerRequest {
		t.payPerRequestAt = now
	}
	t.spec = norm
	s.rebudget(t, now)
	t.types = map[string]attr.Type{}
	for _, k := range norm.keyAttributes() {
		t.types[k.Name] = attr.Type(k.Type)
	}
	if in.DeletionProtectionEnabled != nil {
		t.deletionProtection = *in.DeletionProtectionEnabled
	}
	if in.StreamSpecification != nil {
		if viewType == "" {
			t.stream.disable(now)
		} else {
			s.enableStream(t, viewType)
		}
	}
	return tableOutput{t.describe("ACTIVE", now)}, nil
}

// checkOneOperation enforces what UpdateTable documents: one call changes one
// of the throughput (billing mode, table and index throughput), the global
// indexes (one created or deleted) and the stream. Deletion protection,
// table class and encryption settings go with any of them.
func (in updateTableInput) checkOneOperation() error {
	throughput := in.BillingMode != "" || in.ProvisionedThroughput != nil
	indexes := false
	for _, u := range in.GlobalSecondaryIndexUpdates {
		if u.Update != nil {
			throughput = true
		} else {
			indexes = true
		}
	}
	n := 0
	for _, set := range []bool{throughput, indexes, in.StreamSpecification != nil} {
		if set {
			n++
		}
	}
	if n > 1 {
		return errValidation("One or more parameter values were invalid: UpdateTable can change only one of the " +
			"provisioned throughput, the global secondary indexes and the stream specification at a time")
	}
	return nil
}

// updateBilling applies BillingMode and ProvisionedThroughput to next.
func (in updateTableInput) updateBilling(t *table, next *TableSpec) error {
	if in.BillingMode != "" {
		next.BillingMode = in.BillingMode
	}
	pt := in.ProvisionedThroughput
	switch next.BillingMode {
	case PayPerRequest:
		if pt != nil {
			return errValidation("One or more parameter values were invalid: Neither ReadCapacityUnits nor " +
				"WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST")
		}
		next.ReadCapacity, next.WriteCapacity = 0, 0
		for i := range next.GlobalIndexes {
			next.GlobalIndexes[i].ReadCapacity, next.GlobalIndexes[i].WriteCapacity = 0, 0
		}
	case Provisioned:
		switching := t.spec.BillingMode != Provisioned
		if pt == nil {
			if switching {
				return errValidation("One or more parameter values were invalid: ProvisionedThroughput must be " +
					"specified when BillingMode is PROVISIONED")
			}
			return nil
		}
		if pt.ReadCapacityUnits < 1 || pt.WriteCapacityUnits < 1 {
			return errValidation("One or more parameter values were invalid: Each of ReadCapacityUnits and " +
				"WriteCapacityUnits must be at least 1")
		}
		if !switching && pt.ReadCapacityUnits == t.spec.ReadCapacity && pt.WriteCapacityUnits == t.spec.WriteCapacity &&
			len(in.GlobalSecondaryIndexUpdates) == 0 {
			return errValidation("The provisioned throughput for the table will not change. The requested value "+
				"equals the current value. Current ReadCapacityUnits provisioned for the table: %d. Requested "+
				"ReadCapacityUnits: %d. Current WriteCapacityUnits provisioned for the table: %d. Requested "+
				"WriteCapacityUnits: %d. Refer to the Amazon DynamoDB Developer Guide for current limits and how "+
				"to request higher limits.", t.spec.ReadCapacity, pt.ReadCapacityUnits, t.spec.WriteCapacity,
				pt.WriteCapacityUnits)
		}
		next.ReadCapacity, next.WriteCapacity = pt.ReadCapacityUnits, pt.WriteCapacityUnits
	default:
		return errValidation("1 validation error detected: Value '%s' at 'billingMode' failed to satisfy "+
			"constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]", next.BillingMode)
	}
	return nil
}

// updateIndexes applies GlobalSecondaryIndexUpdates to next. Like DynamoDB
// it creates or deletes one index per call.
func (in updateTableInput) updateIndexes(t *table, next *TableSpec) error {
	defs := map[string]string{}
	for _, d := range in.AttributeDefinitions {
		if _, dup := defs[d.AttributeName]; dup {
			return errValidation("Cannot have two attributes with the same name")
		}
		defs[d.AttributeName] = d.AttributeType
	}
	online := 0
	given := map[string]bool{} // global indexes given a throughput by this request
	for _, u := range in.GlobalSecondaryIndexUpdates {
		count := 0
		for _, set := range []bool{u.Create != nil, u.Update != nil, u.Delete != nil} {
			if set {
				count++
			}
		}
		if count != 1 {
			return errValidation("One or more parameter values were invalid: One of GlobalSecondaryIndexUpdate " +
				"Create, Update or Delete must be specified")
		}
		if u.Create != nil || u.Delete != nil {
			online++
		}
	}
	if online > 1 {
		return errLimitExceeded("Subscriber limit exceeded: Only 1 online index can be created or deleted " +
			"simultaneously per table")
	}
	for _, u := range in.GlobalSecondaryIndexUpdates {
		var err error
		switch {
		case u.Create != nil:
			err = createIndex(next, u.Create, defs)
			given[u.Create.IndexName] = true
		case u.Update != nil:
			err = updateIndex(next, u.Update)
			given[u.Update.IndexName] = true
		default:
			err = deleteIndex(next, u.Delete.IndexName)
		}
		if err != nil {
			return err
		}
	}
	if next.BillingMode == Provisioned && t.spec.BillingMode != Provisioned {
		for _, g := range next.GlobalIndexes {
			if !given[g.Name] {
				return errValidation("One or more parameter values were invalid: ProvisionedThroughput must be "+
					"specified for index: %s", g.Name)
			}
		}
	}
	return nil
}

func createIndex(next *TableSpec, c *gsiCreate, defs map[string]string) error {
	if _, exists := indexSpec(*next, c.IndexName); exists {
		return errValidation("One or more parameter values were invalid: Attempting to create an index which "+
			"already exists: %s", c.IndexName)
	}
	r := keyResolver{defs: defs, used: map[string]bool{}}
	ix := IndexSpec{Name: c.IndexName, Projection: Projection{
		Type: c.Projection.ProjectionType, NonKeyAttributes: c.Projection.NonKeyAttributes,
	}}
	if err := r.resolveIndex(c.KeySchema, true, &ix); err != nil {
		return err
	}
	if err := indexThroughput(next, &ix, c.ProvisionedThroughput); err != nil {
		return err
	}
	if next.BillingMode == Provisioned && c.ProvisionedThroughput == nil {
		return errValidation("One or more parameter values were invalid: ProvisionedThroughput should not be "+
			"null for index: %s", c.IndexName)
	}
	next.GlobalIndexes = append(next.GlobalIndexes, ix)
	return nil
}

func updateIndex(next *TableSpec, u *gsiUpdate) error {
	i := slices.IndexFunc(next.GlobalIndexes, func(g IndexSpec) bool { return g.Name == u.IndexName })
	if i < 0 {
		return errResourceNotFound("Requested resource not found: Index: " + u.IndexName + " not found")
	}
	if u.ProvisionedThroughput == nil {
		return errValidation("1 validation error detected: Value null at 'globalSecondaryIndexUpdates.member." +
			"update.provisionedThroughput' failed to satisfy constraint: Member must not be null")
	}
	return indexThroughput(next, &next.GlobalIndexes[i], u.ProvisionedThroughput)
}

func deleteIndex(next *TableSpec, name string) error {
	i := slices.IndexFunc(next.GlobalIndexes, func(g IndexSpec) bool { return g.Name == name })
	if i < 0 {
		if _, local := indexSpec(*next, name); local {
			return errValidation("One or more parameter values were invalid: Local secondary index %s cannot "+
				"be deleted", name)
		}
		return errResourceNotFound("Requested resource not found: Index: " + name + " not found")
	}
	next.GlobalIndexes = slices.Delete(next.GlobalIndexes, i, i+1)
	return nil
}

// indexThroughput gives a global index its provisioned throughput, which only
// a PROVISIONED table has.
func indexThroughput(next *TableSpec, ix *IndexSpec, pt *throughputWire) error {
	if pt == nil {
		return nil
	}
	if next.BillingMode != Provisioned {
		return errValidation("One or more parameter values were invalid: ProvisionedThroughput should not be "+
			"specified for index: %s when BillingMode is PAY_PER_REQUEST", ix.Name)
	}
	if pt.ReadCapacityUnits < 1 || pt.WriteCapacityUnits < 1 {
		return errValidation("One or more parameter values were invalid: Each of ReadCapacityUnits and " +
			"WriteCapacityUnits must be at least 1")
	}
	ix.ReadCapacity, ix.WriteCapacity = pt.ReadCapacityUnits, pt.WriteCapacityUnits
	return nil
}
