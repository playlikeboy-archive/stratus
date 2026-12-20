package dynamodb

import (
	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

const (
	// maxItemBytes is DynamoDB's item size limit, 400 KB.
	maxItemBytes = 400 * 1024
	// The longest values of a partition key and of a sort key, of a table or
	// of an index.
	maxPartitionKeyBytes = 2048
	maxSortKeyBytes      = 1024
)

// keyBytes is the length of a key value that DynamoDB limits: the UTF-8
// bytes of a string, the bytes of a binary.
func keyBytes(v attr.Value) int {
	switch v.Type {
	case attr.S:
		return len(v.S)
	case attr.B:
		return len(v.B)
	}
	return 0
}

// keyLimit is the longest value the table's key attribute name may have.
func (t *table) keyLimit(name string) int {
	if name == t.spec.PartitionKey.Name {
		return maxPartitionKeyBytes
	}
	return maxSortKeyBytes
}

func keyWord(limit int) string {
	if limit == maxPartitionKeyBytes {
		return "hash"
	}
	return "range"
}

// checkKey checks a key given to GetItem, DeleteItem, UpdateItem and the
// like: exactly the table's key attributes, of the right types.
func (t *table) checkKey(key attr.Item) error {
	want := 1
	if t.spec.SortKey != nil {
		want = 2
	}
	if len(key) != want {
		return errValidation("The provided key element does not match the schema")
	}
	for name := range t.keyOf(key) {
		v, ok := key[name]
		if !ok || v.Type != t.types[name] {
			return errValidation("The provided key element does not match the schema")
		}
		if err := checkKeyValue(name, v, t.keyLimit(name)); err != nil {
			return err
		}
	}
	return nil
}

// checkKeyValue checks a value of a table's key attribute: not empty, and no
// longer than limit, the most bytes a partition or a sort key may have.
func checkKeyValue(name string, v attr.Value, limit int) error {
	switch {
	case keyBytes(v) > limit:
		return errValidation("One or more parameter values were invalid: Size of %skey has exceeded the "+
			"maximum size limit of %d bytes. Key: %s", keyWord(limit), limit, name)
	case v.Type == attr.S && v.S == "":
		return errValidation("One or more parameter values are not valid. The AttributeValue for a key "+
			"attribute cannot contain an empty string value. Key: %s", name)
	case v.Type == attr.B && len(v.B) == 0:
		return errValidation("One or more parameter values are not valid. The AttributeValue for a key "+
			"attribute cannot contain an empty binary value. Key: %s", name)
	}
	return nil
}

// checkItem checks an item about to be stored: its key attributes, the
// index key attributes it has, and its size.
func (t *table) checkItem(item attr.Item) error {
	for name := range t.keyOf(item) {
		v, ok := item[name]
		if !ok {
			return errValidation("One or more parameter values were invalid: Missing the key %s in the item", name)
		}
		if v.Type != t.types[name] {
			return errValidation("One or more parameter values were invalid: Type mismatch for key %s "+
				"expected: %s actual: %s", name, t.types[name], v.Type)
		}
		if err := checkKeyValue(name, v, t.keyLimit(name)); err != nil {
			return err
		}
	}
	for i := range t.spec.allIndexes() {
		if err := t.checkIndexKeys(t.spec.indexAt(i), item); err != nil {
			return err
		}
	}
	if attr.ItemSize(item) > maxItemBytes {
		return errValidation("Item size has exceeded the maximum allowed size")
	}
	return nil
}

// checkIndexKeys checks the index key attributes item has; an item without
// them is simply absent from the index.
func (t *table) checkIndexKeys(ix *IndexSpec, item attr.Item) error {
	for i, k := range []*KeyAttribute{&ix.PartitionKey, ix.SortKey} {
		if k == nil {
			continue
		}
		limit := maxPartitionKeyBytes
		if i > 0 {
			limit = maxSortKeyBytes
		}
		v, ok := item[k.Name]
		if !ok {
			continue
		}
		if v.Type != attr.Type(k.Type) {
			return errValidation("One or more parameter values were invalid: Type mismatch for Index Key %s "+
				"Expected: %s Actual: %s IndexName: %s", k.Name, k.Type, v.Type, ix.Name)
		}
		if (v.Type == attr.S && v.S == "") || (v.Type == attr.B && len(v.B) == 0) {
			return errValidation("One or more parameter values are not valid. A value specified for a "+
				"secondary index key is not supported. The AttributeValue for a key attribute cannot contain "+
				"an empty string value. IndexName: %s, IndexKey: %s", ix.Name, k.Name)
		}
		if keyBytes(v) > limit {
			return errValidation("One or more parameter values were invalid: Size of %skey has exceeded the "+
				"maximum size limit of %d bytes. IndexName: %s, IndexKey: %s", keyWord(limit), limit, ix.Name, k.Name)
		}
	}
	return nil
}

// checkUpdatedKey rejects an update that writes a key attribute.
func (t *table) checkUpdatedKey(paths []string) error {
	for _, top := range paths {
		if _, isKey := t.keyOf(attr.Item{})[top]; isKey {
			return errValidation("One or more parameter values were invalid: Cannot update attribute %s. "+
				"This attribute is part of the key", top)
		}
	}
	return nil
}
