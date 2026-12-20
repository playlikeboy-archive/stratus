package dynamodb

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation, of DynamoDB and
// of DynamoDB Streams, asks a first. It must be called before the service
// serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authInput holds the members by which a request names its tables, indexes
// and streams.
type authInput struct {
	TableName     string
	IndexName     string
	ResourceArn   string
	StreamArn     string
	ShardIterator string
	RequestItems  map[string]json.RawMessage
	TransactItems []struct {
		ConditionCheck, Put, Delete, Update, Get *struct{ TableName string }
	}
	Tags    []struct{ Key, Value string }
	TagKeys []string
}

func (in *authInput) tags() map[string]string {
	if len(in.Tags) == 0 {
		return nil
	}
	m := make(map[string]string, len(in.Tags))
	for _, t := range in.Tags {
		m[t.Key] = t.Value
	}
	return m
}

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, in *authInput) []awsapi.Access

// onTable is an operation that needs action on the table of TableName.
func onTable(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.tableAccess(action, in.TableName, "")}
	}
}

// onTableOrIndex is a read of the table or, with IndexName, of that index
// of it: the index has an ARN of its own.
func onTableOrIndex(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.tableAccess(action, in.TableName, in.IndexName)}
	}
}

// onEachTable is a batch operation: action on every table it names.
func onEachTable(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		out := make([]awsapi.Access, 0, len(in.RequestItems))
		for name := range in.RequestItems {
			out = append(out, s.tableAccess(action, name, ""))
		}
		if len(out) == 0 {
			out = append(out, awsapi.Allow(action, "*"))
		}
		return out
	}
}

// onTagged is an operation on the table ResourceArn names.
func onTagged(action string, more func(awsapi.Access, *authInput) awsapi.Access) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		a := awsapi.Allow(action, in.ResourceArn)
		if name, ok := strings.CutPrefix(in.ResourceArn, s.identity.ARN("dynamodb", "table/")); ok {
			a = s.tableAccess(action, name, "")
		}
		if more != nil {
			a = more(a, in)
		}
		return []awsapi.Access{a}
	}
}

// authorizations names, for each operation, the IAM actions it needs and
// the tables they are needed on (Service Authorization Reference, Amazon
// DynamoDB). Every operation has an entry: a test fails when one is
// missing.
var authorizations = map[string]authorization{
	"CreateTable": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.tableAccess("dynamodb:CreateTable", in.TableName, "").RequestTags(in.tags())}
		if len(in.Tags) > 0 {
			out = append(out, s.tableAccess("dynamodb:TagResource", in.TableName, "").RequestTags(in.tags()))
		}
		return out
	},
	"DeleteTable":        onTable("dynamodb:DeleteTable"),
	"DescribeTable":      onTable("dynamodb:DescribeTable"),
	"UpdateTable":        onTable("dynamodb:UpdateTable"),
	"UpdateTimeToLive":   onTable("dynamodb:UpdateTimeToLive"),
	"DescribeTimeToLive": onTable("dynamodb:DescribeTimeToLive"),
	"PutItem":            onTable("dynamodb:PutItem"),
	"GetItem":            onTable("dynamodb:GetItem"),
	"UpdateItem":         onTable("dynamodb:UpdateItem"),
	"DeleteItem":         onTable("dynamodb:DeleteItem"),
	"Query":              onTableOrIndex("dynamodb:Query"),
	"Scan":               onTableOrIndex("dynamodb:Scan"),
	"BatchGetItem":       onEachTable("dynamodb:BatchGetItem"),
	"BatchWriteItem":     onEachTable("dynamodb:BatchWriteItem"),
	"ListTables": func(*Service, *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("dynamodb:ListTables", "*")}
	},
	// A transaction needs, for each of its actions, the permission of the
	// single-item operation: GetItem, PutItem, UpdateItem, DeleteItem, or
	// ConditionCheckItem.
	"TransactGetItems": func(s *Service, in *authInput) []awsapi.Access {
		var out []awsapi.Access
		for _, item := range in.TransactItems {
			if item.Get != nil {
				out = append(out, s.tableAccess("dynamodb:GetItem", item.Get.TableName, ""))
			}
		}
		return orAny(out, "dynamodb:GetItem")
	},
	"TransactWriteItems": func(s *Service, in *authInput) []awsapi.Access {
		var out []awsapi.Access
		for _, item := range in.TransactItems {
			for action, part := range map[string]*struct{ TableName string }{
				"dynamodb:ConditionCheckItem": item.ConditionCheck, "dynamodb:PutItem": item.Put,
				"dynamodb:DeleteItem": item.Delete, "dynamodb:UpdateItem": item.Update,
			} {
				if part != nil {
					out = append(out, s.tableAccess(action, part.TableName, ""))
				}
			}
		}
		return orAny(out, "dynamodb:PutItem")
	},
	"TagResource": onTagged("dynamodb:TagResource", func(a awsapi.Access, in *authInput) awsapi.Access {
		return a.RequestTags(in.tags())
	}),
	"UntagResource": onTagged("dynamodb:UntagResource", func(a awsapi.Access, in *authInput) awsapi.Access {
		return a.Key("aws:TagKeys", in.TagKeys...)
	}),
	"ListTagsOfResource": onTagged("dynamodb:ListTagsOfResource", nil),
}

// streamAuthorizations are the authorizations of the DynamoDB Streams API.
var streamAuthorizations = map[string]authorization{
	"ListStreams": func(*Service, *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("dynamodb:ListStreams", "*")}
	},
	"DescribeStream": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("dynamodb:DescribeStream", in.StreamArn)}
	},
	"GetShardIterator": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("dynamodb:GetShardIterator", in.StreamArn)}
	},
	// The stream of an iterator is the one it was issued for.
	"GetRecords": func(_ *Service, in *authInput) []awsapi.Access {
		arn := ""
		if it, err := decodeStreamIterator(in.ShardIterator); err == nil {
			arn = it.arn
		}
		return []awsapi.Access{awsapi.Allow("dynamodb:GetRecords", arn)}
	},
}

// orAny is out, or action on every resource for a request that names none:
// the operation rejects it, but only for a caller who may run it at all.
func orAny(out []awsapi.Access, action string) []awsapi.Access {
	if len(out) == 0 {
		return []awsapi.Access{awsapi.Allow(action, "*")}
	}
	return out
}

// tableAccess is action on the table with the name, or on one of its
// indexes, with the table's tags.
func (s *Service) tableAccess(action, name, index string) awsapi.Access {
	if name == "" {
		return awsapi.Allow(action, "*")
	}
	arn := s.identity.ARN("dynamodb", "table/"+name)
	if strings.HasPrefix(name, "arn:") {
		// A table may be named by its ARN, as that of another account is.
		arn = name
		name = name[strings.LastIndex(name, "/")+1:]
	}
	if index != "" {
		arn += "/index/" + index
	}
	a := awsapi.Allow(action, arn)
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.tables[name]; ok {
		a = a.ResourceTags(t.tags)
	}
	return a
}

// authorize asks the authorizer whether the caller may run the operation
// of table.
func (s *Service) authorize(r *http.Request, table map[string]authorization, operation string, body []byte) error {
	fn, ok := table[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the DynamoDB operation " + operation + ".")
	}
	var in authInput
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// errAccessDenied is DynamoDB's answer to a request IAM denies.
func errAccessDenied(message string) *apiError {
	return &apiError{status: http.StatusBadRequest, namespace: "com.amazon.coral.service",
		code: "AccessDeniedException", message: message}
}
