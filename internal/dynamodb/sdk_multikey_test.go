package dynamodb

import (
	"errors"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

func keySchema(hash []string, sort ...string) []types.KeySchemaElement {
	var ks []types.KeySchemaElement
	for _, name := range hash {
		ks = append(ks, types.KeySchemaElement{AttributeName: aws.String(name), KeyType: types.KeyTypeHash})
	}
	for _, name := range sort {
		ks = append(ks, types.KeySchemaElement{AttributeName: aws.String(name), KeyType: types.KeyTypeRange})
	}
	return ks
}

func stringDefinitions(names ...string) []types.AttributeDefinition {
	var defs []types.AttributeDefinition
	for _, name := range names {
		defs = append(defs, types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: types.ScalarAttributeTypeS})
	}
	return defs
}

func schemaText(ks []types.KeySchemaElement) string {
	out := ""
	for _, k := range ks {
		out += aws.ToString(k.AttributeName) + ":" + string(k.KeyType) + " "
	}
	return out
}

// createMatches makes the table of the multi-attribute keys guide, with its
// two global indexes and its eight matches.
func createMatches(t *testing.T, h *harness) {
	t.Helper()
	_, err := h.client.CreateTable(t.Context(), &sdk.CreateTableInput{
		TableName:            aws.String("TournamentMatches"),
		KeySchema:            keySchema([]string{"matchId"}),
		AttributeDefinitions: stringDefinitions("matchId", "tournamentId", "region", "round", "bracket", "player1Id", "matchDate"),
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName:  aws.String("TournamentRegionIndex"),
				KeySchema:  keySchema([]string{"tournamentId", "region"}, "round", "bracket", "matchId"),
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName:  aws.String("PlayerMatchHistoryIndex"),
				KeySchema:  keySchema([]string{"player1Id"}, "matchDate", "round"),
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
		BillingMode: types.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	for _, m := range [][]string{
		{"match-001", "WINTER2024", "NA-EAST", "FINALS", "CHAMPIONSHIP", "101", "2024-01-20"},
		{"match-002", "WINTER2024", "NA-EAST", "SEMIFINALS", "UPPER", "101", "2024-01-18"},
		{"match-003", "WINTER2024", "NA-EAST", "SEMIFINALS", "UPPER", "103", "2024-01-18"},
		{"match-004", "WINTER2024", "NA-EAST", "QUARTERFINALS", "UPPER", "101", "2024-01-15"},
		{"match-005", "WINTER2024", "NA-WEST", "FINALS", "CHAMPIONSHIP", "102", "2024-01-20"},
		{"match-006", "WINTER2024", "NA-WEST", "SEMIFINALS", "UPPER", "102", "2024-01-18"},
		{"match-007", "SPRING2024", "NA-EAST", "QUARTERFINALS", "UPPER", "101", "2024-03-15"},
		{"match-008", "SPRING2024", "NA-EAST", "QUARTERFINALS", "LOWER", "103", "2024-03-15"},
	} {
		h.put(t, "TournamentMatches", map[string]types.AttributeValue{
			"matchId": str(m[0]), "tournamentId": str(m[1]), "region": str(m[2]), "round": str(m[3]),
			"bracket": str(m[4]), "player1Id": str(m[5]), "matchDate": str(m[6]), "score": str("3-1"),
		})
	}
}

// matchQuery queries an index of TournamentMatches; the values are named
// :a, :b and so on, and # names the reserved words region and round.
func matchQuery(index, condition string, vals ...string) *sdk.QueryInput {
	in := &sdk.QueryInput{
		TableName: aws.String("TournamentMatches"), IndexName: aws.String(index),
		KeyConditionExpression:    aws.String(condition),
		ExpressionAttributeValues: map[string]types.AttributeValue{},
	}
	names := map[string]string{}
	for _, word := range []string{"region", "round"} {
		if containsWord(condition, "#"+word) {
			names["#"+word] = word
		}
	}
	if len(names) > 0 {
		in.ExpressionAttributeNames = names
	}
	for i, v := range vals {
		in.ExpressionAttributeValues[":"+string(rune('a'+i))] = str(v)
	}
	return in
}

func containsWord(s, word string) bool {
	for i := 0; i+len(word) <= len(s); i++ {
		if s[i:i+len(word)] == word {
			return true
		}
	}
	return false
}

func matchIDs(t *testing.T, items []map[string]types.AttributeValue) []string {
	t.Helper()
	ids := make([]string, len(items))
	for i, item := range items {
		ids[i] = getS(t, item, "matchId")
	}
	return ids
}

// The walk through DynamoDB's guide to multi-attribute keys: a global index
// whose partition key has two attributes and whose sort key has three.
func TestMultiAttributeKeyQueries(t *testing.T) {
	h := start(t)
	createMatches(t, h)
	ctx := t.Context()

	d, err := h.client.DescribeTable(ctx, &sdk.DescribeTableInput{TableName: aws.String("TournamentMatches")})
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	gsis := d.Table.GlobalSecondaryIndexes
	if len(gsis) != 2 ||
		schemaText(gsis[0].KeySchema) != "tournamentId:HASH region:HASH round:RANGE bracket:RANGE matchId:RANGE " ||
		schemaText(gsis[1].KeySchema) != "player1Id:HASH matchDate:RANGE round:RANGE " {
		t.Fatalf("index key schemas = %+v", gsis)
	}
	if n := aws.ToInt64(gsis[0].ItemCount); n != 8 {
		t.Errorf("TournamentRegionIndex has %d items, want 8", n)
	}
	if len(d.Table.AttributeDefinitions) != 7 {
		t.Errorf("%d attribute definitions, want 7", len(d.Table.AttributeDefinitions))
	}

	const pk = "tournamentId = :a AND #region = :b"
	for _, tt := range []struct {
		name, index, cond string
		vals              []string
		want              []string
	}{
		{"every partition key attribute", "TournamentRegionIndex", pk,
			[]string{"WINTER2024", "NA-EAST"}, []string{"match-001", "match-004", "match-002", "match-003"}},
		{"the first sort key attribute", "TournamentRegionIndex", pk + " AND #round = :c",
			[]string{"WINTER2024", "NA-EAST", "SEMIFINALS"}, []string{"match-002", "match-003"}},
		{"the first two", "TournamentRegionIndex", pk + " AND #round = :c AND bracket = :d",
			[]string{"WINTER2024", "NA-EAST", "SEMIFINALS", "UPPER"}, []string{"match-002", "match-003"}},
		{"all three", "TournamentRegionIndex", pk + " AND #round = :c AND bracket = :d AND matchId = :e",
			[]string{"WINTER2024", "NA-EAST", "SEMIFINALS", "UPPER", "match-002"}, []string{"match-002"}},
		{"in any written order", "TournamentRegionIndex", "bracket = :d AND #region = :b AND #round = :c AND tournamentId = :a",
			[]string{"WINTER2024", "NA-EAST", "SEMIFINALS", "UPPER"}, []string{"match-002", "match-003"}},
		{"an inequality last", "TournamentRegionIndex", pk + " AND #round = :c AND bracket = :d AND matchId > :e",
			[]string{"WINTER2024", "NA-EAST", "SEMIFINALS", "UPPER", "match-002"}, []string{"match-003"}},
		{"BETWEEN on the first", "TournamentRegionIndex", pk + " AND #round BETWEEN :c AND :d",
			[]string{"WINTER2024", "NA-EAST", "QUARTERFINALS", "SEMIFINALS"}, []string{"match-004", "match-002", "match-003"}},
		{"begins_with last", "TournamentRegionIndex", pk + " AND #round = :c AND begins_with(bracket, :d)",
			[]string{"SPRING2024", "NA-EAST", "QUARTERFINALS", "U"}, []string{"match-007"}},
		{"a single partition key attribute", "PlayerMatchHistoryIndex", "player1Id = :a",
			[]string{"101"}, []string{"match-004", "match-002", "match-001", "match-007"}},
		{"a range of its first sort key attribute", "PlayerMatchHistoryIndex", "player1Id = :a AND matchDate BETWEEN :b AND :c",
			[]string{"101", "2024-01-01", "2024-01-31"}, []string{"match-004", "match-002", "match-001"}},
		{"both sort key attributes", "PlayerMatchHistoryIndex", "player1Id = :a AND matchDate = :b AND #round = :c",
			[]string{"101", "2024-01-18", "SEMIFINALS"}, []string{"match-002"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			out, err := h.client.Query(ctx, matchQuery(tt.index, tt.cond, tt.vals...))
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if got := matchIDs(t, out.Items); !slices.Equal(got, tt.want) {
				t.Errorf("matches = %v, want %v", got, tt.want)
			}
		})
	}

	for _, tt := range []struct {
		name, cond string
		vals       []string
		msg        string
	}{
		{"a partition key attribute missing", "tournamentId = :a", []string{"WINTER2024"},
			"Query condition missed key schema element: region"},
		{"an inequality on a partition key attribute", "tournamentId = :a AND #region > :b", []string{"WINTER2024", "NA"},
			"Query key condition not supported"},
		{"the first sort key attribute skipped", pk + " AND bracket = :c", []string{"WINTER2024", "NA-EAST", "UPPER"},
			"Query condition missed key schema element: round"},
		{"a gap", pk + " AND #round = :c AND matchId = :d", []string{"WINTER2024", "NA-EAST", "SEMIFINALS", "match-002"},
			"Query condition missed key schema element: bracket"},
		{"a condition after an inequality", pk + " AND #round > :c AND bracket = :d",
			[]string{"WINTER2024", "NA-EAST", "QUARTERFINALS", "UPPER"}, "Query key condition not supported"},
		{"two inequalities", pk + " AND #round > :c AND bracket > :d",
			[]string{"WINTER2024", "NA-EAST", "QUARTERFINALS", "L"}, "Query key condition not supported"},
		{"an attribute that is no key", pk + " AND score = :c", []string{"WINTER2024", "NA-EAST", "3-1"},
			"Query condition missed key schema element: round"},
		{"two conditions on one attribute", pk + " AND #round = :c AND #round = :d",
			[]string{"WINTER2024", "NA-EAST", "FINALS", "SEMIFINALS"}, "one condition per key"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := h.client.Query(ctx, matchQuery("TournamentRegionIndex", tt.cond, tt.vals...))
			wantAPIError(t, err, "ValidationException", tt.msg)
		})
	}

	// A filter may not name a key attribute of the index, any of them.
	in := matchQuery("TournamentRegionIndex", pk, "WINTER2024", "NA-EAST")
	in.FilterExpression = aws.String("bracket = :c")
	in.ExpressionAttributeValues[":c"] = str("UPPER")
	_, err = h.client.Query(ctx, in)
	wantAPIError(t, err, "ValidationException", "Primary key attribute: bracket")

	// The legacy KeyConditions follow the same rules.
	eq := func(v string) types.Condition {
		return types.Condition{ComparisonOperator: types.ComparisonOperatorEq, AttributeValueList: []types.AttributeValue{str(v)}}
	}
	legacy, err := h.client.Query(ctx, &sdk.QueryInput{
		TableName: aws.String("TournamentMatches"), IndexName: aws.String("TournamentRegionIndex"),
		KeyConditions: map[string]types.Condition{
			"tournamentId": eq("WINTER2024"), "region": eq("NA-EAST"), "round": eq("SEMIFINALS"),
		},
	})
	if err != nil || !slices.Equal(matchIDs(t, legacy.Items), []string{"match-002", "match-003"}) {
		t.Fatalf("Query with KeyConditions = %v, %v", legacy, err)
	}
	_, err = h.client.Query(ctx, &sdk.QueryInput{
		TableName: aws.String("TournamentMatches"), IndexName: aws.String("TournamentRegionIndex"),
		KeyConditions: map[string]types.Condition{"tournamentId": eq("WINTER2024")},
	})
	wantAPIError(t, err, "ValidationException", "Query condition missed key schema element: region")
}

// Pages of a query on a multi-attribute key: the LastEvaluatedKey holds every
// key attribute of the index and of the table, and both directions work.
func TestMultiAttributeKeyPagination(t *testing.T) {
	h := start(t)
	createMatches(t, h)
	ctx := t.Context()
	for _, forward := range []bool{true, false} {
		want := []string{"match-001", "match-004", "match-002", "match-003"}
		if !forward {
			slices.Reverse(want)
		}
		var got []string
		var start map[string]types.AttributeValue
		for {
			in := matchQuery("TournamentRegionIndex", "tournamentId = :a AND #region = :b", "WINTER2024", "NA-EAST")
			in.Limit, in.ExclusiveStartKey, in.ScanIndexForward = aws.Int32(1), start, aws.Bool(forward)
			out, err := h.client.Query(ctx, in)
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			got = append(got, matchIDs(t, out.Items)...)
			if start = out.LastEvaluatedKey; start == nil {
				break
			}
			if len(start) != 5 {
				t.Fatalf("LastEvaluatedKey = %v, want tournamentId, region, round, bracket and matchId", start)
			}
			for _, name := range []string{"tournamentId", "region", "round", "bracket", "matchId"} {
				getS(t, start, name)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("forward %v: pages = %v, want %v", forward, got, want)
		}
	}

	// A Scan of the index walks its eight items in pages too.
	seen := 0
	var start map[string]types.AttributeValue
	for {
		out, err := h.client.Scan(ctx, &sdk.ScanInput{
			TableName: aws.String("TournamentMatches"), IndexName: aws.String("PlayerMatchHistoryIndex"),
			Limit: aws.Int32(3), ExclusiveStartKey: start,
		})
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		seen += len(out.Items)
		if start = out.LastEvaluatedKey; start == nil {
			break
		}
		if len(start) != 4 {
			t.Fatalf("LastEvaluatedKey = %v, want player1Id, matchDate, round and matchId", start)
		}
	}
	if seen != 8 {
		t.Errorf("the scan saw %d items, want 8", seen)
	}

	// A start key that lacks one of the index's key attributes is refused.
	in := matchQuery("TournamentRegionIndex", "tournamentId = :a AND #region = :b", "WINTER2024", "NA-EAST")
	in.ExclusiveStartKey = map[string]types.AttributeValue{
		"tournamentId": str("WINTER2024"), "region": str("NA-EAST"), "round": str("FINALS"), "matchId": str("match-001"),
	}
	_, err := h.client.Query(ctx, in)
	wantAPIError(t, err, "ValidationException", "starting key")
}

// An item is in an index with a multi-attribute key only when it has every
// attribute of the key, and each must have the key's type.
func TestMultiAttributeKeySparseIndex(t *testing.T) {
	h := start(t)
	createMatches(t, h)
	ctx := t.Context()
	count := func(index string) int32 {
		t.Helper()
		out, err := h.client.Scan(ctx, &sdk.ScanInput{TableName: aws.String("TournamentMatches"), IndexName: aws.String(index)})
		if err != nil {
			t.Fatalf("Scan %s: %v", index, err)
		}
		return out.Count
	}
	// No region: out of TournamentRegionIndex, in PlayerMatchHistoryIndex.
	h.put(t, "TournamentMatches", map[string]types.AttributeValue{
		"matchId": str("match-100"), "tournamentId": str("WINTER2024"), "round": str("FINALS"),
		"bracket": str("UPPER"), "player1Id": str("101"), "matchDate": str("2024-02-01"),
	})
	// No bracket, one of the sort key attributes: out of it as well.
	h.put(t, "TournamentMatches", map[string]types.AttributeValue{
		"matchId": str("match-101"), "tournamentId": str("WINTER2024"), "region": str("NA-EAST"), "round": str("FINALS"),
	})
	if got := count("TournamentRegionIndex"); got != 8 {
		t.Errorf("TournamentRegionIndex has %d items, want 8", got)
	}
	if got := count("PlayerMatchHistoryIndex"); got != 9 {
		t.Errorf("PlayerMatchHistoryIndex has %d items, want 9", got)
	}
	// An update that completes the key brings the item into the index.
	if _, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
		TableName: aws.String("TournamentMatches"), Key: map[string]types.AttributeValue{"matchId": str("match-101")},
		UpdateExpression:          aws.String("SET bracket = :b"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":b": str("UPPER")},
	}); err != nil {
		t.Fatalf("UpdateItem: %v", err)
	}
	if got := count("TournamentRegionIndex"); got != 9 {
		t.Errorf("TournamentRegionIndex has %d items after the update, want 9", got)
	}

	_, err := h.client.PutItem(ctx, &sdk.PutItemInput{TableName: aws.String("TournamentMatches"), Item: map[string]types.AttributeValue{
		"matchId": str("match-102"), "tournamentId": str("WINTER2024"), "region": str("NA-EAST"), "round": str("FINALS"),
		"bracket": num("7"),
	}})
	wantAPIError(t, err, "ValidationException", "Type mismatch for Index Key bracket")
	_, err = h.client.PutItem(ctx, &sdk.PutItemInput{TableName: aws.String("TournamentMatches"), Item: map[string]types.AttributeValue{
		"matchId": str("match-102"), "region": str(""),
	}})
	wantAPIError(t, err, "ValidationException", "IndexKey: region")
}

// UpdateTable creates an index with a multi-attribute key over the items
// there, with numbers among its sort key attributes and a KEYS_ONLY
// projection, which holds every key attribute.
func TestMultiAttributeKeyIndexCreatedByUpdateTable(t *testing.T) {
	h := start(t)
	createMatches(t, h)
	ctx := t.Context()
	for id, points := range map[string]string{"match-001": "1000", "match-002": "5", "match-003": "500", "match-004": "50"} {
		if _, err := h.client.UpdateItem(ctx, &sdk.UpdateItemInput{
			TableName: aws.String("TournamentMatches"), Key: map[string]types.AttributeValue{"matchId": str(id)},
			UpdateExpression:          aws.String("SET points = :p"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":p": num(points)},
		}); err != nil {
			t.Fatalf("UpdateItem: %v", err)
		}
	}
	out, err := h.client.UpdateTable(ctx, &sdk.UpdateTableInput{
		TableName: aws.String("TournamentMatches"),
		AttributeDefinitions: append(stringDefinitions("tournamentId", "region"),
			types.AttributeDefinition{AttributeName: aws.String("points"), AttributeType: types.ScalarAttributeTypeN}),
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{
			IndexName:  aws.String("PointsIndex"),
			KeySchema:  keySchema([]string{"tournamentId"}, "region", "points"),
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
		}}},
	})
	if err != nil {
		t.Fatalf("UpdateTable: %v", err)
	}
	created := out.TableDescription.GlobalSecondaryIndexes[2]
	if schemaText(created.KeySchema) != "tournamentId:HASH region:RANGE points:RANGE " || aws.ToInt64(created.ItemCount) != 4 {
		t.Fatalf("the new index = %s with %d items", schemaText(created.KeySchema), aws.ToInt64(created.ItemCount))
	}
	q, err := h.client.Query(ctx, &sdk.QueryInput{
		TableName: aws.String("TournamentMatches"), IndexName: aws.String("PointsIndex"),
		KeyConditionExpression:    aws.String("tournamentId = :t AND #r = :r AND points > :p"),
		ExpressionAttributeNames:  map[string]string{"#r": "region"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":t": str("WINTER2024"), ":r": str("NA-EAST"), ":p": num("5")},
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	// Numbers sort by value: 50, 500, 1000.
	if got := matchIDs(t, q.Items); !slices.Equal(got, []string{"match-004", "match-003", "match-001"}) {
		t.Errorf("matches by points = %v", got)
	}
	if len(q.Items[0]) != 4 || getN(t, q.Items[0], "points") != "50" || getS(t, q.Items[0], "region") != "NA-EAST" {
		t.Errorf("a KEYS_ONLY item = %v, want tournamentId, region, points and matchId", q.Items[0])
	}
	_, err = h.client.Query(ctx, &sdk.QueryInput{
		TableName: aws.String("TournamentMatches"), IndexName: aws.String("PointsIndex"),
		KeyConditionExpression:    aws.String("tournamentId = :t AND #r = :r AND points > :p"),
		ExpressionAttributeNames:  map[string]string{"#r": "region"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":t": str("WINTER2024"), ":r": str("NA-EAST"), ":p": str("5")},
	})
	wantAPIError(t, err, "ValidationException", "does not match schema type")
}

func TestMultiAttributeKeySchemaRules(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	create := func(name string, gsi, lsi []types.KeySchemaElement, defs ...string) error {
		in := &sdk.CreateTableInput{
			TableName:            aws.String(name),
			KeySchema:            keySchema([]string{"id"}, "at"),
			AttributeDefinitions: stringDefinitions(append([]string{"id", "at"}, defs...)...),
			BillingMode:          types.BillingModePayPerRequest,
		}
		if gsi != nil {
			in.GlobalSecondaryIndexes = []types.GlobalSecondaryIndex{{
				IndexName: aws.String("gsi"), KeySchema: gsi, Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			}}
		}
		if lsi != nil {
			in.LocalSecondaryIndexes = []types.LocalSecondaryIndex{{
				IndexName: aws.String("lsi"), KeySchema: lsi, Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			}}
		}
		_, err := h.client.CreateTable(ctx, in)
		return err
	}
	// Four of each is the most.
	if err := create("most", keySchema([]string{"a", "b", "c", "d"}, "e", "f", "g", "h"), nil,
		"a", "b", "c", "d", "e", "f", "g", "h"); err != nil {
		t.Fatalf("CreateTable with 4 partition and 4 sort keys: %v", err)
	}
	err := create("five-hash", keySchema([]string{"a", "b", "c", "d", "e"}), nil, "a", "b", "c", "d", "e")
	wantAPIError(t, err, "ValidationException", "up to 4 partition keys")
	err = create("five-range", keySchema([]string{"a"}, "b", "c", "d", "e", "f"), nil, "a", "b", "c", "d", "e", "f")
	wantAPIError(t, err, "ValidationException", "up to 4 sort keys")
	mixed := append(keySchema([]string{"a"}, "b"), types.KeySchemaElement{AttributeName: aws.String("c"), KeyType: types.KeyTypeHash})
	err = create("hash-after-range", mixed, nil, "a", "b", "c")
	wantAPIError(t, err, "ValidationException", "Invalid KeySchema")
	err = create("range-first", keySchema(nil, "a", "b"), nil, "a", "b")
	wantAPIError(t, err, "ValidationException", "The first KeySchemaElement is not a HASH key type")
	err = create("twice", keySchema([]string{"a", "b"}, "a"), nil, "a", "b")
	wantAPIError(t, err, "ValidationException", "more than once")
	err = create("undefined", keySchema([]string{"a", "b"}), nil, "a")
	wantAPIError(t, err, "ValidationException", "not defined in AttributeDefinitions")
	// Only a global index has multi-attribute keys: not a local one, nor the table.
	err = create("local", nil, keySchema([]string{"id"}, "a", "b"), "a", "b")
	wantAPIError(t, err, "ValidationException", "keySchema")
	_, err = h.client.CreateTable(ctx, &sdk.CreateTableInput{
		TableName: aws.String("table"), KeySchema: keySchema([]string{"id", "at"}),
		AttributeDefinitions: stringDefinitions("id", "at"), BillingMode: types.BillingModePayPerRequest,
	})
	wantAPIError(t, err, "ValidationException", "The second KeySchemaElement is not a RANGE key type")
}

// The Go API, which the manifest uses, and a snapshot keep multi-attribute keys.
func TestMultiAttributeKeysInSpecAndSnapshot(t *testing.T) {
	spec := func() TableSpec {
		return TableSpec{
			Name:         "matches",
			PartitionKey: KeyAttribute{Name: "matchId", Type: TypeString},
			GlobalIndexes: []IndexSpec{{
				Name:          "by-region",
				PartitionKeys: []KeyAttribute{{Name: "tournamentId", Type: TypeString}, {Name: "region", Type: TypeString}},
				SortKeys:      []KeyAttribute{{Name: "round", Type: TypeString}, {Name: "points", Type: TypeNumber}},
			}, {
				// One attribute given as a list is the single form.
				Name: "by-player", PartitionKeys: []KeyAttribute{{Name: "player", Type: TypeString}},
			}},
		}
	}
	h := start(t)
	if err := h.svc.EnsureTable(spec()); err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	if err := h.svc.EnsureTable(spec()); err != nil {
		t.Fatalf("EnsureTable again: %v", err)
	}
	other := spec()
	other.GlobalIndexes[0].SortKeys = other.GlobalIndexes[0].SortKeys[:1]
	if err := h.svc.EnsureTable(other); !errors.Is(err, ErrSpecMismatch) {
		t.Errorf("EnsureTable with another sort key = %v, want ErrSpecMismatch", err)
	}
	h.put(t, "matches", map[string]types.AttributeValue{
		"matchId": str("m1"), "tournamentId": str("W"), "region": str("EU"), "round": str("FINALS"), "points": num("3"),
	})

	data, err := h.svc.Snapshot(nil)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	next := New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clock.NewFake(testStart))
	if err := next.Restore(data, nil); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if err := next.EnsureTable(spec()); err != nil {
		t.Fatalf("EnsureTable over the restored table: %v", err)
	}
	info, err := next.Table("matches")
	if err != nil {
		t.Fatalf("Table: %v", err)
	}
	g := info.Spec.GlobalIndexes[0]
	if len(g.PartitionAttributes()) != 2 || len(g.SortAttributes()) != 2 || g.PartitionKey.Name != "tournamentId" ||
		g.SortKey == nil || g.SortKey.Name != "round" || g.SortAttributes()[1] != (KeyAttribute{Name: "points", Type: TypeNumber}) {
		t.Errorf("the restored index = %+v", g)
	}
	if p := info.Spec.GlobalIndexes[1]; p.PartitionKey.Name != "player" || p.PartitionKeys != nil {
		t.Errorf("by-player = %+v, want the single form", p)
	}
	items, matched, err := next.SearchItems("matches", ItemSearch{Index: "by-region", PartitionKey: "W"}, 10)
	if err != nil || matched != 1 || len(items) != 1 {
		t.Errorf("SearchItems on the restored index = %v, %d, %v", items, matched, err)
	}

	for name, bad := range map[string]IndexSpec{
		"five attributes": {Name: "gsi", PartitionKeys: []KeyAttribute{{Name: "a", Type: "S"}, {Name: "b", Type: "S"},
			{Name: "c", Type: "S"}, {Name: "d", Type: "S"}, {Name: "e", Type: "S"}}},
		"two firsts": {Name: "gsi", PartitionKey: KeyAttribute{Name: "x", Type: "S"},
			PartitionKeys: []KeyAttribute{{Name: "a", Type: "S"}, {Name: "b", Type: "S"}}},
		"a repeated attribute": {Name: "gsi", PartitionKey: KeyAttribute{Name: "a", Type: "S"},
			SortKeys: []KeyAttribute{{Name: "b", Type: "S"}, {Name: "a", Type: "S"}}},
	} {
		s := TableSpec{Name: "bad", PartitionKey: KeyAttribute{Name: "id", Type: "S"}, GlobalIndexes: []IndexSpec{bad}}
		if err := h.svc.CreateTable(s); err == nil {
			t.Errorf("%s: CreateTable succeeded", name)
		}
	}
	local := TableSpec{Name: "bad", PartitionKey: KeyAttribute{Name: "id", Type: "S"}, SortKey: &KeyAttribute{Name: "at", Type: "S"},
		LocalIndexes: []IndexSpec{{Name: "lsi", SortKeys: []KeyAttribute{{Name: "a", Type: "S"}, {Name: "b", Type: "S"}}}}}
	if err := h.svc.CreateTable(local); err == nil {
		t.Error("a local index with a multi-attribute sort key: CreateTable succeeded")
	}
}
