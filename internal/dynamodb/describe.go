package dynamodb

import (
	"slices"
	"time"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

// The wire shapes of table descriptions, shared by requests and responses.

type keySchemaElement struct {
	AttributeName string
	KeyType       string
}

type attributeDefinition struct {
	AttributeName string
	AttributeType string
}

type projectionWire struct {
	ProjectionType   string
	NonKeyAttributes []string `json:",omitempty"`
}

type throughputWire struct {
	ReadCapacityUnits  int64
	WriteCapacityUnits int64
}

type throughputDescription struct {
	ReadCapacityUnits      int64
	WriteCapacityUnits     int64
	NumberOfDecreasesToday int64
	LastIncreaseDateTime   float64 `json:",omitempty"`
	LastDecreaseDateTime   float64 `json:",omitempty"`
}

type indexDescription struct {
	IndexName             string
	IndexArn              string
	IndexStatus           string `json:",omitempty"` // global indexes only
	KeySchema             []keySchemaElement
	Projection            projectionWire
	IndexSizeBytes        int64
	ItemCount             int64
	ProvisionedThroughput *throughputDescription `json:",omitempty"`
}

type billingModeSummary struct {
	BillingMode                       string
	LastUpdateToPayPerRequestDateTime float64 `json:",omitempty"`
}

type tableDescription struct {
	TableName                 string
	TableStatus               string
	TableArn                  string
	TableId                   string //nolint:revive // the wire name
	CreationDateTime          float64
	KeySchema                 []keySchemaElement
	AttributeDefinitions      []attributeDefinition
	ItemCount                 int64
	TableSizeBytes            int64
	BillingModeSummary        billingModeSummary
	ProvisionedThroughput     throughputDescription
	LocalSecondaryIndexes     []indexDescription `json:",omitempty"`
	GlobalSecondaryIndexes    []indexDescription `json:",omitempty"`
	DeletionProtectionEnabled bool
	StreamSpecification       *streamSpecification `json:",omitempty"`
	LatestStreamArn           string               `json:",omitempty"`
	LatestStreamLabel         string               `json:",omitempty"`
}

type streamSpecification struct {
	StreamEnabled  bool
	StreamViewType string `json:",omitempty"`
}

// keySchemaOf is the wire form of a key: its partition key attributes, then
// its sort key attributes.
func keySchemaOf(pks, sks []string) []keySchemaElement {
	ks := make([]keySchemaElement, 0, len(pks)+len(sks))
	for _, name := range pks {
		ks = append(ks, keySchemaElement{AttributeName: name, KeyType: "HASH"})
	}
	for _, name := range sks {
		ks = append(ks, keySchemaElement{AttributeName: name, KeyType: "RANGE"})
	}
	return ks
}

// describe returns the table's description with the given status; now is
// the service's time.
func (t *table) describe(status string, now time.Time) tableDescription {
	created := epochSeconds(t.createdAt)
	d := tableDescription{
		TableName:          t.spec.Name,
		TableStatus:        status,
		TableArn:           t.arn,
		TableId:            t.id,
		CreationDateTime:   created,
		KeySchema:          keySchemaOf(t.base().pks, t.base().sks),
		ItemCount:          int64(t.count),
		TableSizeBytes:     t.sizeBytes(),
		BillingModeSummary: billingModeSummary{BillingMode: t.spec.BillingMode},
		ProvisionedThroughput: throughputDescription{
			ReadCapacityUnits: t.spec.ReadCapacity, WriteCapacityUnits: t.spec.WriteCapacity,
		},
	}
	d.ProvisionedThroughput = t.throughput.describe(t.spec.ReadCapacity, t.spec.WriteCapacity, now)
	d.DeletionProtectionEnabled = t.deletionProtection
	if t.spec.BillingMode == PayPerRequest {
		d.BillingModeSummary.LastUpdateToPayPerRequestDateTime = created
		if !t.payPerRequestAt.IsZero() {
			d.BillingModeSummary.LastUpdateToPayPerRequestDateTime = epochSeconds(t.payPerRequestAt)
		}
	}
	if st := t.stream; st != nil {
		d.LatestStreamArn, d.LatestStreamLabel = st.arn, st.label
		if st.enabled {
			d.StreamSpecification = &streamSpecification{StreamEnabled: true, StreamViewType: st.viewType}
		}
	}
	var seen []string
	for _, k := range t.spec.keyAttributes() {
		if !slices.Contains(seen, k.Name) {
			seen = append(seen, k.Name)
			d.AttributeDefinitions = append(d.AttributeDefinitions,
				attributeDefinition{AttributeName: k.Name, AttributeType: k.Type})
		}
	}
	for i := range t.spec.allIndexes() {
		spec := t.spec.indexAt(i)
		desc := t.describeIndex(spec)
		if i < len(t.spec.LocalIndexes) {
			d.LocalSecondaryIndexes = append(d.LocalSecondaryIndexes, desc)
			continue
		}
		desc.IndexStatus = "ACTIVE"
		desc.ProvisionedThroughput = &throughputDescription{
			ReadCapacityUnits: t.spec.ReadCapacity, WriteCapacityUnits: t.spec.WriteCapacity,
		}
		if t.spec.BillingMode == Provisioned && spec.ReadCapacity != 0 {
			desc.ProvisionedThroughput.ReadCapacityUnits = spec.ReadCapacity
			desc.ProvisionedThroughput.WriteCapacityUnits = spec.WriteCapacity
		}
		d.GlobalSecondaryIndexes = append(d.GlobalSecondaryIndexes, desc)
	}
	return d
}

func (t *table) describeIndex(spec *IndexSpec) indexDescription {
	ix := t.index(spec.Name)
	desc := indexDescription{
		IndexName: spec.Name,
		IndexArn:  t.arn + "/index/" + spec.Name,
		KeySchema: keySchemaOf(ix.pks, ix.sks),
		Projection: projectionWire{
			ProjectionType: spec.Projection.Type, NonKeyAttributes: spec.Projection.NonKeyAttributes,
		},
	}
	for _, item := range t.all() {
		if t.inIndex(ix, item) {
			desc.ItemCount++
			desc.IndexSizeBytes += int64(attr.ItemSize(t.projectIndex(ix, item)))
		}
	}
	return desc
}

func epochSeconds(at time.Time) float64 { return float64(at.UnixMilli()) / 1000 }

// throughputChanges records when a table's provisioned throughput last went
// up and down, and how many decreases there were on the UTC day of the last.
type throughputChanges struct {
	LastIncrease time.Time `json:"lastIncrease,omitzero"`
	LastDecrease time.Time `json:"lastDecrease,omitzero"`
	Decreases    int64     `json:"decreases,omitempty"`
}

// record notes a change from the old capacities to the new ones.
func (c *throughputChanges) record(oldRead, oldWrite, newRead, newWrite int64, now time.Time) {
	if newRead > oldRead || newWrite > oldWrite {
		c.LastIncrease = now
	}
	if newRead < oldRead || newWrite < oldWrite {
		if !sameUTCDay(c.LastDecrease, now) {
			c.Decreases = 0
		}
		c.LastDecrease = now
		c.Decreases++
	}
}

func (c throughputChanges) describe(read, write int64, now time.Time) throughputDescription {
	d := throughputDescription{ReadCapacityUnits: read, WriteCapacityUnits: write}
	if !c.LastIncrease.IsZero() {
		d.LastIncreaseDateTime = epochSeconds(c.LastIncrease)
	}
	if !c.LastDecrease.IsZero() {
		d.LastDecreaseDateTime = epochSeconds(c.LastDecrease)
		if sameUTCDay(c.LastDecrease, now) {
			d.NumberOfDecreasesToday = c.Decreases
		}
	}
	return d
}

func sameUTCDay(a, b time.Time) bool {
	ay, am, ad := a.UTC().Date()
	by, bm, bd := b.UTC().Date()
	return ay == by && am == bm && ad == bd
}
