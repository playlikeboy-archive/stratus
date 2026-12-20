package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/s3"
)

// What the pages of the first five kinds show besides their own data: a
// table's stream and tags, a Kinesis stream's consumers, a state machine's
// versions and aliases, a bucket's stored configuration.

const (
	dynamoJSON  = "application/x-amz-json-1.0"
	kinesisJSON = "application/x-amz-json-1.1"
	sfnJSON     = "application/x-amz-json-1.0"
	// maxStreamRecords is how many of a table stream's latest records its
	// page shows.
	maxStreamRecords = 20
)

// ---------- DynamoDB: stream and tags ----------

type tableExtra struct {
	Stream  *dynamodb.StreamInfo // the latest stream, enabled or not
	Records []streamRecordRow    // its newest records, newest first
	Tags    map[string]string
}

type streamRecordRow struct {
	Event, Sequence string
	At              time.Time
	Keys            string // DynamoDB JSON, on one line
	New, Old        string // DynamoDB JSON, indented; empty when the view type leaves it out
	TTL             bool   // a deletion by TTL
}

func compactJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func indentedJSON(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}

func (s *account) loadTableExtra(p *detailPage) {
	x := &tableExtra{}
	if streams := s.targets.DynamoDB.Streams(p.Name); len(streams) > 0 {
		latest := streams[len(streams)-1]
		x.Stream = &latest
		records, err := s.targets.DynamoDB.StreamRecords(latest.ARN, "", 0)
		if err == nil {
			for i := len(records) - 1; i >= 0 && len(x.Records) < maxStreamRecords; i-- {
				r := records[i]
				row := streamRecordRow{Event: r.EventName, Sequence: r.DynamoDB.SequenceNumber,
					At: time.Unix(r.DynamoDB.ApproximateCreationDateTime, 0), Keys: compactJSON(r.DynamoDB.Keys), TTL: r.UserIdentity != nil}
				if r.DynamoDB.NewImage != nil {
					row.New = indentedJSON(r.DynamoDB.NewImage)
				}
				if r.DynamoDB.OldImage != nil {
					row.Old = indentedJSON(r.DynamoDB.OldImage)
				}
				x.Records = append(x.Records, row)
			}
		}
	}
	if p.Table != nil {
		var out struct{ Tags []struct{ Key, Value string } }
		if s.callJSONOut("DynamoDB_20120810.ListTagsOfResource", dynamoJSON, map[string]string{"ResourceArn": p.Table.ARN}, &out) == nil {
			x.Tags = map[string]string{}
			for _, t := range out.Tags {
				x.Tags[t.Key] = t.Value
			}
		}
	}
	p.TableExtra = x
}

// ---------- Kinesis: consumers ----------

type consumerRow struct {
	ConsumerName, ConsumerARN, ConsumerStatus string
	ConsumerCreationTimestamp                 float64
}

// Created is when the consumer was registered.
func (c consumerRow) Created() time.Time { return fromEpoch(c.ConsumerCreationTimestamp) }

func (s *account) loadStreamExtra(p *detailPage) {
	if p.Stream == nil {
		return
	}
	var out struct{ Consumers []consumerRow }
	if s.callJSONOut("Kinesis_20131202.ListStreamConsumers", kinesisJSON, map[string]any{"StreamARN": p.Stream.ARN, "MaxResults": 100}, &out) == nil {
		p.Consumers = out.Consumers
		slices.SortFunc(p.Consumers, func(a, b consumerRow) int { return strings.Compare(a.ConsumerName, b.ConsumerName) })
	}
}

// ---------- Step Functions: versions and aliases ----------

type machineExtra struct {
	Versions []machineVersion // newest first
	Aliases  []machineAlias   // by name
}

type machineVersion struct {
	ARN, Number string
	Created     time.Time
}

type machineAlias struct {
	ARN, Name, Description string
	Created, Updated       time.Time
	Routes                 []aliasRoute
}

type aliasRoute struct {
	Version string // the version number
	Weight  int
}

func (s *account) sfnCall(action string, in, out any) error {
	return s.callJSONOut("AWSStepFunctions."+action, sfnJSON, in, out)
}

func (s *account) loadMachineExtra(p *detailPage) {
	arn := s.targets.SFN.StateMachineARN(p.Name)
	x := &machineExtra{}
	var versions struct {
		StateMachineVersions []struct {
			StateMachineVersionArn string  `json:"stateMachineVersionArn"`
			CreationDate           float64 `json:"creationDate"`
		} `json:"stateMachineVersions"`
	}
	if s.sfnCall("ListStateMachineVersions", map[string]any{"stateMachineArn": arn, "maxResults": 1000}, &versions) == nil {
		for _, v := range versions.StateMachineVersions {
			x.Versions = append(x.Versions, machineVersion{ARN: v.StateMachineVersionArn, Number: lastARNPart(v.StateMachineVersionArn), Created: fromEpoch(v.CreationDate)})
		}
	}
	var aliases struct {
		StateMachineAliases []struct {
			StateMachineAliasArn string `json:"stateMachineAliasArn"`
		} `json:"stateMachineAliases"`
	}
	if s.sfnCall("ListStateMachineAliases", map[string]any{"stateMachineArn": arn, "maxResults": 100}, &aliases) == nil {
		for _, a := range aliases.StateMachineAliases {
			var d struct {
				Name                 string  `json:"name"`
				Description          string  `json:"description"`
				CreationDate         float64 `json:"creationDate"`
				UpdateDate           float64 `json:"updateDate"`
				RoutingConfiguration []struct {
					StateMachineVersionArn string `json:"stateMachineVersionArn"`
					Weight                 int    `json:"weight"`
				} `json:"routingConfiguration"`
			}
			if s.sfnCall("DescribeStateMachineAlias", map[string]string{"stateMachineAliasArn": a.StateMachineAliasArn}, &d) != nil {
				continue
			}
			row := machineAlias{ARN: a.StateMachineAliasArn, Name: d.Name, Description: d.Description, Created: fromEpoch(d.CreationDate), Updated: fromEpoch(d.UpdateDate)}
			for _, r := range d.RoutingConfiguration {
				row.Routes = append(row.Routes, aliasRoute{Version: lastARNPart(r.StateMachineVersionArn), Weight: r.Weight})
			}
			x.Aliases = append(x.Aliases, row)
		}
		slices.SortFunc(x.Aliases, func(a, b machineAlias) int { return strings.Compare(a.Name, b.Name) })
	}
	p.MachineExtra = x
}

// ---------- S3: the stored configuration ----------

func (s *account) loadBucketExtra(p *detailPage) {
	if c, err := s.targets.S3.BucketConfig(p.Name); err == nil {
		p.BucketConfig = &c
	}
}

// storedNames are the stored configuration documents of a bucket, sorted.
func storedNames(c *s3.BucketConfigView) []string {
	var out []string
	for k := range c.Stored {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func (s *account) registerUIExtras() {
	k := func(op string, do operation) { s.operation("kinesis", "stream", "Kinesis", s.loadStream, op, do) }
	k("register-consumer", func(p *detailPage, r *http.Request) (string, error) {
		name := formValue(r, "consumer")
		return "Registered consumer " + name + ".", s.callJSON("Kinesis_20131202.RegisterStreamConsumer", kinesisJSON,
			map[string]string{"StreamARN": s.streamARN(p.Name), "ConsumerName": name})
	})
	k("deregister-consumer", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("consumer")
		return "Deregistered consumer " + name + ".", s.callJSON("Kinesis_20131202.DeregisterStreamConsumer", kinesisJSON,
			map[string]string{"StreamARN": s.streamARN(p.Name), "ConsumerName": name})
	})

	m := func(op string, do operation) {
		s.operation("states", "machine", "Step Functions", s.loadMachine, op, do)
	}
	m("publish", func(p *detailPage, r *http.Request) (string, error) {
		in := map[string]string{"stateMachineArn": s.targets.SFN.StateMachineARN(p.Name)}
		if d := formValue(r, "description"); d != "" {
			in["description"] = d
		}
		var out struct {
			StateMachineVersionArn string `json:"stateMachineVersionArn"`
		}
		err := s.sfnCall("PublishStateMachineVersion", in, &out)
		return "Published version " + lastARNPart(out.StateMachineVersionArn) + ".", err
	})
	m("alias", func(p *detailPage, r *http.Request) (string, error) {
		name, version := formValue(r, "alias"), formValue(r, "version")
		if name == "" || version == "" {
			return "", errors.New("give the alias a name and the version it runs; publish a version first")
		}
		arn := s.targets.SFN.StateMachineARN(p.Name)
		routes := []map[string]any{{"stateMachineVersionArn": arn + ":" + version, "weight": 100}}
		if second := formValue(r, "second"); second != "" && second != version {
			w, err := strconv.Atoi(formValue(r, "weight"))
			if err != nil || w < 1 || w > 99 {
				return "", errors.New("the share of the second version is a whole percentage from 1 to 99")
			}
			routes[0]["weight"] = 100 - w
			routes = append(routes, map[string]any{"stateMachineVersionArn": arn + ":" + second, "weight": w})
		}
		in := map[string]any{"routingConfiguration": routes, "description": r.FormValue("description")}
		aliasARN := arn + ":" + name
		var probe struct{}
		if s.sfnCall("DescribeStateMachineAlias", map[string]string{"stateMachineAliasArn": aliasARN}, &probe) == nil {
			in["stateMachineAliasArn"] = aliasARN
			return "Updated alias " + name + ".", s.sfnCall("UpdateStateMachineAlias", in, nil)
		}
		in["name"] = name
		return "Created alias " + name + ".", s.sfnCall("CreateStateMachineAlias", in, nil)
	})
	m("delete-alias", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("alias")
		return "Deleted alias " + name + ".", s.sfnCall("DeleteStateMachineAlias",
			map[string]string{"stateMachineAliasArn": s.targets.SFN.StateMachineARN(p.Name) + ":" + name}, nil)
	})
	m("delete-version", func(p *detailPage, r *http.Request) (string, error) {
		n := r.FormValue("version")
		return "Deleted version " + n + ".", s.sfnCall("DeleteStateMachineVersion",
			map[string]string{"stateMachineVersionArn": s.targets.SFN.StateMachineARN(p.Name) + ":" + n}, nil)
	})
}

func (s *account) streamARN(name string) string {
	if info, err := s.targets.Kinesis.Stream(name); err == nil {
		return info.ARN
	}
	return ""
}
