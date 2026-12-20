package manifest

import (
	"testing"

	"github.com/stratus-emulator/stratus/internal/dynamodb"
)

// A global index declares a multi-attribute key with partitionKeys and
// sortKeys; applying the manifest again finds the same table.
func TestAGlobalIndexDeclaresAMultiAttributeKey(t *testing.T) {
	targets := newTargets(t)
	const text = `
dynamodb:
  tables:
    - name: matches
      partitionKey: {name: matchId}
      globalIndexes:
        - name: by-region
          partitionKeys: [{name: tournamentId}, {name: region}]
          sortKeys: [{name: round}, {name: points, type: N}]
        - name: by-player
          partitionKey: {name: player}
          sortKeys: [{name: matchDate}, {name: round}]
`
	for range 2 {
		if err := mustParse(t, text).Apply(targets); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}
	info, err := targets.DynamoDB.Table("matches")
	if err != nil {
		t.Fatalf("Table: %v", err)
	}
	region, player := info.Spec.GlobalIndexes[0], info.Spec.GlobalIndexes[1]
	if got := region.PartitionAttributes(); len(got) != 2 || got[1] != (dynamodb.KeyAttribute{Name: "region", Type: "S"}) {
		t.Errorf("by-region partition key = %+v", got)
	}
	if got := region.SortAttributes(); len(got) != 2 || got[1] != (dynamodb.KeyAttribute{Name: "points", Type: "N"}) {
		t.Errorf("by-region sort key = %+v", got)
	}
	if got := player.SortAttributes(); len(player.PartitionAttributes()) != 1 || len(got) != 2 || got[0].Name != "matchDate" {
		t.Errorf("by-player = %+v", player)
	}

	// A local index has no multi-attribute key.
	err = mustParse(t, `
dynamodb:
  tables:
    - name: other
      partitionKey: {name: id}
      sortKey: {name: at}
      localIndexes:
        - name: by-two
          sortKeys: [{name: a}, {name: b}]
`).Apply(targets)
	if err == nil {
		t.Error("a local index with sortKeys was applied")
	}
}
