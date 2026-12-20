package dynamodb

import (
	"strings"
)

// tableName resolves what a request gives as TableName: a table's name or,
// as DynamoDB also takes there, the table's ARN. A value that begins "arn:"
// must be the ARN of a table of this service's region and account:
// anything else that begins so is a ValidationException, except the ARN of
// another account's table, which is not found here, as stratus has no
// resource policies that could give access to it.
func (s *Service) tableName(ref string) (string, error) {
	if !strings.HasPrefix(ref, "arn:") {
		return ref, nil
	}
	// arn:<partition>:dynamodb:<region>:<account>:table/<name>
	parts := strings.SplitN(ref, ":", 6)
	if len(parts) != 6 || parts[1] != "aws" || parts[2] != "dynamodb" {
		return "", errValidation("Invalid table ARN: %s is not the ARN of a DynamoDB table", ref)
	}
	name, ok := strings.CutPrefix(parts[5], "table/")
	if !ok || !validTableName.MatchString(name) {
		return "", errValidation("Invalid table ARN: %s is not the ARN of a DynamoDB table", ref)
	}
	if parts[3] != s.identity.Region {
		return "", errValidation("Invalid table ARN: %s is of the region %s, and this request was sent to %s",
			ref, parts[3], s.identity.Region)
	}
	if parts[4] != s.identity.Account {
		return "", errResourceNotFound("Requested resource not found: Table: " + ref + " not found")
	}
	return name, nil
}

// isARN reports whether a request named its table by ARN; the response then
// names it so too.
func isARN(ref string) bool { return strings.HasPrefix(ref, "arn:") }
