package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stratus-emulator/stratus/internal/dynamodb"
)

const streamStateManifest = `
dynamodb:
  tables:
    - name: orders
      partitionKey: {name: id}
      stream: NEW_IMAGE
    - name: scratch
      partitionKey: {name: id}
      stream: KEYS_ONLY
      persistence: false
`

// A table's stream and its records follow the table's persistence.
func TestStreamRecordsAreKeptWithTheirTable(t *testing.T) {
	dir := t.TempDir()
	first := newStateServer(t, dir, streamStateManifest)
	srv := httptest.NewServer(first)
	for _, table := range []string{"orders", "scratch"} {
		req, _ := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(`{"TableName":"`+table+`","Item":{"id":{"S":"a"}}}`))
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810.PutItem")
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("PutItem(%s): %v %v", table, resp, err)
		}
		_ = resp.Body.Close()
	}
	srv.Close()
	arn := first.targets.DynamoDB.LatestStreamARN("orders")
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := newStateServer(t, dir, streamStateManifest)
	defer func() { _ = second.Close() }()
	if got := second.targets.DynamoDB.LatestStreamARN("orders"); got != arn {
		t.Errorf("stream of orders after the restart = %s, want %s", got, arn)
	}
	records, err := second.targets.DynamoDB.StreamRecords(arn, "", 0)
	if err != nil || len(records) != 1 || records[0].EventName != dynamodb.EventInsert {
		t.Errorf("records of orders after the restart = %+v, %v", records, err)
	}
	scratch := second.targets.DynamoDB.LatestStreamARN("scratch")
	if records, _ := second.targets.DynamoDB.StreamRecords(scratch, "", 0); len(records) != 0 {
		t.Errorf("the stream of a table not kept has %d records", len(records))
	}

	if err := second.Reset(); err != nil {
		t.Fatal(err)
	}
	if got := second.targets.DynamoDB.LatestStreamARN("orders"); got == "" {
		t.Error("no stream after a reset")
	} else if records, _ := second.targets.DynamoDB.StreamRecords(got, "", 0); len(records) != 0 {
		t.Errorf("%d records after a reset, want none", len(records))
	}
}
