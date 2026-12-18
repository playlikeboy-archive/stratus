package manifest

import (
	"strings"
	"testing"

	"github.com/stratus-emulator/stratus/internal/dynamodb"
)

func TestATableStreamIsDeclaredAndChangedInPlace(t *testing.T) {
	targets := newTargets(t)
	declare := func(stream string) error {
		text := "dynamodb:\n  tables:\n    - name: orders\n      partitionKey: {name: id}\n"
		if stream != "" {
			text += "      stream: " + stream + "\n"
		}
		return mustParse(t, text).Apply(targets)
	}
	if err := declare(dynamodb.StreamNewAndOldImages); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	first := targets.DynamoDB.LatestStreamARN("orders")
	if first == "" {
		t.Fatal("the table has no stream")
	}
	if err := declare(dynamodb.StreamNewAndOldImages); err != nil {
		t.Fatal(err)
	}
	if got := targets.DynamoDB.LatestStreamARN("orders"); got != first {
		t.Errorf("the same manifest again replaced the stream: %s, want %s", got, first)
	}
	if err := declare(dynamodb.StreamKeysOnly); err != nil {
		t.Fatal(err)
	}
	streams := targets.DynamoDB.Streams("orders")
	if len(streams) != 2 || streams[0].Status != dynamodb.StreamDisabled || streams[1].ViewType != dynamodb.StreamKeysOnly ||
		streams[1].Status != dynamodb.StreamEnabled {
		t.Errorf("after a change of view type: %+v, want the old stream disabled and a KEYS_ONLY one", streams)
	}
	if err := declare(""); err != nil {
		t.Fatal(err)
	}
	if got := targets.DynamoDB.LatestStreamARN("orders"); got != "" {
		t.Errorf("a manifest without a stream left %s enabled", got)
	}
}

func TestAnUnknownStreamViewTypeStopsTheStart(t *testing.T) {
	_, err := Parse([]byte("dynamodb:\n  tables:\n    - name: orders\n      partitionKey: {name: id}\n      stream: ALL\n"))
	if err == nil || !strings.Contains(err.Error(), "stream") {
		t.Fatalf("Parse = %v, want an error naming the stream", err)
	}
}
