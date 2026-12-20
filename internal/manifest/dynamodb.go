package manifest

import (
	"errors"
	"fmt"

	"github.com/stratus-emulator/stratus/internal/dynamodb"
)

type DynamoDB struct {
	// Persistence keeps the data of every table across a restart of an emulator
	// given -state-dir; unset, it follows the manifest's.
	Persistence *bool   `yaml:"persistence"`
	Tables      []Table `yaml:"tables"`
}

type Table struct {
	Name         string `yaml:"name"`
	PartitionKey Key    `yaml:"partitionKey"`
	SortKey      *Key   `yaml:"sortKey"`
	// TTLAttribute names the attribute that holds an item's expiry time.
	TTLAttribute  string  `yaml:"ttlAttribute"`
	LocalIndexes  []Index `yaml:"localIndexes"`
	GlobalIndexes []Index `yaml:"globalIndexes"`
	// Stream enables the table's stream with this view type: KEYS_ONLY,
	// NEW_IMAGE, OLD_IMAGE or NEW_AND_OLD_IMAGES. Empty: no stream.
	Stream string `yaml:"stream"`
	// Persistence keeps the data of this table across a restart of an emulator
	// given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

// Key is a key attribute; Type is S (the default), N or B.
type Key struct {
	Name string `yaml:"name"`
	Type string `yaml:"type"`
}

// Index is a secondary index. A local index takes the table's partition key
// and needs only a sort key.
type Index struct {
	Name         string `yaml:"name"`
	PartitionKey *Key   `yaml:"partitionKey"`
	SortKey      *Key   `yaml:"sortKey"`
	// PartitionKeys and SortKeys give a global index a multi-attribute key,
	// of up to four attributes each, in place of PartitionKey and SortKey.
	PartitionKeys []Key `yaml:"partitionKeys"`
	SortKeys      []Key `yaml:"sortKeys"`
	// Projection is ALL (the default), KEYS_ONLY or INCLUDE.
	Projection       string   `yaml:"projection"`
	NonKeyAttributes []string `yaml:"nonKeyAttributes"`
}

func (d DynamoDB) validate() error {
	tables := map[string]bool{}
	for i, t := range d.Tables {
		switch {
		case t.Name == "":
			return fmt.Errorf("dynamodb.tables[%d]: name is required", i)
		case tables[t.Name]:
			return fmt.Errorf("dynamodb.tables: %q is declared twice", t.Name)
		case t.PartitionKey.Name == "":
			return fmt.Errorf("dynamodb.tables: %q needs a partitionKey", t.Name)
		case !validStreamViewType(t.Stream):
			return fmt.Errorf("dynamodb.tables: %q: stream %q is not one of KEYS_ONLY, NEW_IMAGE, OLD_IMAGE "+
				"and NEW_AND_OLD_IMAGES", t.Name, t.Stream)
		}
		tables[t.Name] = true
	}
	return nil
}

func (d DynamoDB) apply(tables *dynamodb.Service) error {
	for _, t := range d.Tables {
		if err := tables.EnsureTable(t.spec()); err != nil {
			if errors.Is(err, dynamodb.ErrSpecMismatch) {
				return conflict("dynamodb table", t.Name, err)
			}
			return fmt.Errorf("dynamodb table %q: %w", t.Name, err)
		}
	}
	return nil
}

func (t Table) spec() dynamodb.TableSpec {
	spec := dynamodb.TableSpec{
		Name:         t.Name,
		PartitionKey: t.PartitionKey.attribute(),
		SortKey:      optionalKey(t.SortKey),
		TTLAttribute: t.TTLAttribute,
	}
	spec.StreamViewType = t.Stream
	for _, index := range t.LocalIndexes {
		spec.LocalIndexes = append(spec.LocalIndexes, index.spec())
	}
	for _, index := range t.GlobalIndexes {
		spec.GlobalIndexes = append(spec.GlobalIndexes, index.spec())
	}
	return spec
}

func (i Index) spec() dynamodb.IndexSpec {
	spec := dynamodb.IndexSpec{
		Name:    i.Name,
		SortKey: optionalKey(i.SortKey),
		Projection: dynamodb.Projection{
			Type:             i.Projection,
			NonKeyAttributes: i.NonKeyAttributes,
		},
	}
	if i.PartitionKey != nil {
		spec.PartitionKey = i.PartitionKey.attribute()
	}
	for _, k := range i.PartitionKeys {
		spec.PartitionKeys = append(spec.PartitionKeys, k.attribute())
	}
	for _, k := range i.SortKeys {
		spec.SortKeys = append(spec.SortKeys, k.attribute())
	}
	return spec
}

func (k Key) attribute() dynamodb.KeyAttribute {
	kind := k.Type
	if kind == "" {
		kind = dynamodb.TypeString
	}
	return dynamodb.KeyAttribute{Name: k.Name, Type: kind}
}

func optionalKey(k *Key) *dynamodb.KeyAttribute {
	if k == nil {
		return nil
	}
	attribute := k.attribute()
	return &attribute
}

func validStreamViewType(v string) bool {
	switch v {
	case "", dynamodb.StreamKeysOnly, dynamodb.StreamNewImage, dynamodb.StreamOldImage, dynamodb.StreamNewAndOldImages:
		return true
	}
	return false
}
