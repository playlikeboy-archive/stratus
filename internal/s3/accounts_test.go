package s3

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

// Accounts share the buckets: a name is taken once, each account lists its
// own, and everyone reaches a bucket by name.
func TestAccountsShareTheBucketNamespace(t *testing.T) {
	home := New(awsapi.Identity{Account: "000000000000", Region: "eu-central-1"}, clock.NewFake(time.Unix(1700000000, 0)), t.TempDir())
	other := home.ForAccount("111111111111")
	if err := home.CreateBucket("mine", BucketOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := other.CreateBucket("theirs", BucketOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := other.CreateBucket("mine", BucketOptions{}); err == nil || !strings.Contains(err.Error(), "BucketAlreadyExists") {
		t.Errorf("creating another account's bucket: %v", err)
	}
	if err := home.CreateBucket("mine", BucketOptions{}); err == nil || !strings.Contains(err.Error(), "BucketAlreadyOwnedByYou") {
		t.Errorf("creating one's own bucket again: %v", err)
	}
	if err := other.EnsureBucket("mine", BucketOptions{}); err == nil {
		t.Error("EnsureBucket took over another account's bucket")
	}
	list := func(s *Service) string {
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		return rec.Body.String()
	}
	if got := list(home); !strings.Contains(got, "<Name>mine</Name>") || strings.Contains(got, "theirs") || !strings.Contains(got, "<ID>000000000000</ID>") {
		t.Errorf("the home account lists %s", got)
	}
	if got := list(other); !strings.Contains(got, "<Name>theirs</Name>") || strings.Contains(got, "<Name>mine</Name>") || !strings.Contains(got, "<ID>111111111111</ID>") {
		t.Errorf("the other account lists %s", got)
	}
	if got := other.Buckets(); len(got) != 1 || got[0].Name != "theirs" {
		t.Errorf("the other account's summaries: %v", got)
	}
	// The other account writes to the home account's bucket.
	if err := other.PutObject("mine", "k", []byte("v"), ObjectOptions{}); err != nil {
		t.Errorf("writing to another account's bucket: %v", err)
	}
	if owner, ok := other.BucketOwner("mine"); !ok || owner != "000000000000" {
		t.Errorf("the owner of mine: %q", owner)
	}

	// The snapshot keeps the owner, and leaves it out for the home account.
	data, err := home.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), `"owner"`) != 1 || !strings.Contains(string(data), `"owner":"111111111111"`) {
		t.Errorf("the snapshot's owners: %s", data)
	}
	home.Reset()
	if err := home.Restore(data, nil); err != nil {
		t.Fatal(err)
	}
	if owner, _ := home.BucketOwner("theirs"); owner != "111111111111" {
		t.Errorf("after Restore theirs belongs to %q", owner)
	}
	if owner, _ := home.BucketOwner("mine"); owner != "000000000000" {
		t.Errorf("after Restore mine belongs to %q", owner)
	}
}
