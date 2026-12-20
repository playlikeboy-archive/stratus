package iampolicy

import (
	"testing"
)

// ctx builds a request context; a key with no values is present but empty.
type ctx map[string][]string

// TestConditionOperators checks each operator as the IAM User Guide
// describes it ("Condition operators", "Single-valued vs. multivalued
// context keys", "Policy variables"): a statement allowing everything under
// one condition is evaluated for an IAM user named alice.
func TestConditionOperators(t *testing.T) {
	cases := []struct {
		name      string
		condition string
		ctx       ctx
		want      bool
	}{
		// String operators.
		{"StringEquals match", `{"StringEquals":{"aws:PrincipalTag/job-category":"iamuser-admin"}}`, ctx{"aws:PrincipalTag/job-category": {"iamuser-admin"}}, true},
		{"StringEquals other value", `{"StringEquals":{"aws:PrincipalTag/job-category":"iamuser-admin"}}`, ctx{"aws:PrincipalTag/job-category": {"dev-ops"}}, false},
		{"StringEquals missing key", `{"StringEquals":{"aws:PrincipalTag/job-category":"iamuser-admin"}}`, nil, false},
		{"StringEquals is case-sensitive", `{"StringEquals":{"k":"Value"}}`, ctx{"k": {"value"}}, false},
		{"StringEquals has no wildcards", `{"StringEquals":{"k":"a*"}}`, ctx{"k": {"abc"}}, false},
		{"StringEquals literal star", `{"StringEquals":{"k":"a*"}}`, ctx{"k": {"a*"}}, true},
		{"StringEquals policy values are ORed", `{"StringEquals":{"k":["x","y"]}}`, ctx{"k": {"y"}}, true},
		{"StringEquals number value", `{"StringEquals":{"k":10}}`, ctx{"k": {"10"}}, true},
		{"condition key is case-insensitive", `{"StringEquals":{"AWS:SourceVpc":"vpc-1"}}`, ctx{"aws:sourcevpc": {"vpc-1"}}, true},
		{"StringNotEquals other value", `{"StringNotEquals":{"k":"x"}}`, ctx{"k": {"y"}}, true},
		{"StringNotEquals same value", `{"StringNotEquals":{"k":"x"}}`, ctx{"k": {"x"}}, false},
		{"StringNotEquals missing key", `{"StringNotEquals":{"k":"x"}}`, nil, true},
		{"StringNotEquals policy values are NORed", `{"StringNotEquals":{"k":["x","y"]}}`, ctx{"k": {"y"}}, false},
		{"StringNotEquals none of the values", `{"StringNotEquals":{"k":["x","y"]}}`, ctx{"k": {"z"}}, true},
		{"StringEqualsIgnoreCase", `{"StringEqualsIgnoreCase":{"aws:RequestTag/environment":["preprod","storage"]}}`, ctx{"aws:RequestTag/environment": {"PreProd"}}, true},
		{"StringEqualsIgnoreCase other", `{"StringEqualsIgnoreCase":{"k":"preprod"}}`, ctx{"k": {"prod"}}, false},
		{"StringNotEqualsIgnoreCase same", `{"StringNotEqualsIgnoreCase":{"k":"preprod"}}`, ctx{"k": {"PREPROD"}}, false},
		{"StringNotEqualsIgnoreCase other", `{"StringNotEqualsIgnoreCase":{"k":"preprod"}}`, ctx{"k": {"prod"}}, true},
		{"StringLike star", `{"StringLike":{"s3:prefix":"home/*"}}`, ctx{"s3:prefix": {"home/alice/x"}}, true},
		{"StringLike question mark", `{"StringLike":{"k":"t?.micro"}}`, ctx{"k": {"t2.micro"}}, true},
		{"StringLike no match", `{"StringLike":{"k":"t?.micro"}}`, ctx{"k": {"t22.micro"}}, false},
		{"StringLike is case-sensitive", `{"StringLike":{"k":"home/*"}}`, ctx{"k": {"Home/x"}}, false},
		{"StringLike needs a wildcard for partial matches", `{"StringLike":{"k":"home"}}`, ctx{"k": {"home/x"}}, false},
		{"StringNotLike match", `{"StringNotLike":{"k":"home/*"}}`, ctx{"k": {"home/x"}}, false},
		{"StringNotLike no match", `{"StringNotLike":{"k":"home/*"}}`, ctx{"k": {"tmp/x"}}, true},
		{"StringNotLike missing key", `{"StringNotLike":{"k":"home/*"}}`, nil, true},

		// Numeric operators.
		{"NumericEquals", `{"NumericEquals":{"k":"10"}}`, ctx{"k": {"10.0"}}, true},
		{"NumericEquals other", `{"NumericEquals":{"k":10}}`, ctx{"k": {"11"}}, false},
		{"NumericNotEquals", `{"NumericNotEquals":{"k":10}}`, ctx{"k": {"11"}}, true},
		{"NumericNotEquals same", `{"NumericNotEquals":{"k":10}}`, ctx{"k": {"10"}}, false},
		{"NumericNotEquals missing key", `{"NumericNotEquals":{"k":10}}`, nil, true},
		{"NumericLessThan", `{"NumericLessThan":{"k":10}}`, ctx{"k": {"9.5"}}, true},
		{"NumericLessThan equal", `{"NumericLessThan":{"k":10}}`, ctx{"k": {"10"}}, false},
		{"NumericLessThanEquals", `{"NumericLessThanEquals":{"s3:max-keys":"10"}}`, ctx{"s3:max-keys": {"10"}}, true},
		{"NumericLessThanEquals above", `{"NumericLessThanEquals":{"s3:max-keys":"10"}}`, ctx{"s3:max-keys": {"11"}}, false},
		{"NumericLessThanEquals missing key", `{"NumericLessThanEquals":{"s3:max-keys":"10"}}`, nil, false},
		{"NumericGreaterThan", `{"NumericGreaterThan":{"k":-1}}`, ctx{"k": {"0"}}, true},
		{"NumericGreaterThanEquals", `{"NumericGreaterThanEquals":{"k":3600}}`, ctx{"k": {"3599"}}, false},
		{"NumericEquals not a number", `{"NumericEquals":{"k":10}}`, ctx{"k": {"ten"}}, false},
		{"NumericNotEquals not a number", `{"NumericNotEquals":{"k":10}}`, ctx{"k": {"ten"}}, false},

		// Date operators.
		{"DateGreaterThan", `{"DateGreaterThan":{"aws:TokenIssueTime":"2020-01-01T00:00:01Z"}}`, ctx{"aws:TokenIssueTime": {"2020-06-01T12:00:00Z"}}, true},
		{"DateGreaterThan before", `{"DateGreaterThan":{"aws:TokenIssueTime":"2020-01-01T00:00:01Z"}}`, ctx{"aws:TokenIssueTime": {"2019-12-31T23:59:59Z"}}, false},
		{"DateGreaterThan missing key", `{"DateGreaterThan":{"aws:TokenIssueTime":"2020-01-01T00:00:01Z"}}`, nil, false},
		{"DateLessThan epoch context", `{"DateLessThan":{"aws:CurrentTime":"2020-01-01T00:00:00Z"}}`, ctx{"aws:CurrentTime": {"1500000000"}}, true},
		{"DateLessThan epoch policy", `{"DateLessThan":{"aws:EpochTime":1577836800}}`, ctx{"aws:EpochTime": {"1577836801"}}, false},
		{"DateLessThanEquals", `{"DateLessThanEquals":{"k":"2020-01-01"}}`, ctx{"k": {"2020-01-01T00:00:00Z"}}, true},
		{"DateGreaterThanEquals", `{"DateGreaterThanEquals":{"k":"2020-01-01T00:00:00+02:00"}}`, ctx{"k": {"2019-12-31T22:00:00Z"}}, true},
		{"DateEquals", `{"DateEquals":{"k":"2020-01-01T00:00:00Z"}}`, ctx{"k": {"1577836800"}}, true},
		{"DateNotEquals", `{"DateNotEquals":{"k":"2020-01-01T00:00:00Z"}}`, ctx{"k": {"1577836801"}}, true},
		{"DateNotEquals missing key", `{"DateNotEquals":{"k":"2020-01-01T00:00:00Z"}}`, nil, true},
		{"Date not a date", `{"DateLessThan":{"k":"2020-01-01T00:00:00Z"}}`, ctx{"k": {"soon"}}, false},

		// Bool.
		{"Bool true", `{"Bool":{"aws:SecureTransport":"true"}}`, ctx{"aws:SecureTransport": {"true"}}, true},
		{"Bool JSON boolean", `{"Bool":{"aws:SecureTransport":true}}`, ctx{"aws:SecureTransport": {"TRUE"}}, true},
		{"Bool false", `{"Bool":{"aws:SecureTransport":"false"}}`, ctx{"aws:SecureTransport": {"true"}}, false},
		{"Bool false matches false", `{"Bool":{"aws:SecureTransport":"false"}}`, ctx{"aws:SecureTransport": {"false"}}, true},
		{"Bool missing key", `{"Bool":{"aws:SecureTransport":"false"}}`, nil, false},
		{"Bool not a boolean", `{"Bool":{"k":"true"}}`, ctx{"k": {"1"}}, false},

		// BinaryEquals compares bytes of base64 values.
		{"BinaryEquals", `{"BinaryEquals":{"key":"QmluYXJ5VmFsdWVJbkJhc2U2NA=="}}`, ctx{"key": {"QmluYXJ5VmFsdWVJbkJhc2U2NA=="}}, true},
		{"BinaryEquals other", `{"BinaryEquals":{"key":"QmluYXJ5VmFsdWVJbkJhc2U2NA=="}}`, ctx{"key": {"ASIAIOSFODNN7EXAMPLE"}}, false},
		{"BinaryEquals missing key", `{"BinaryEquals":{"key":"QmluYXJ5VmFsdWVJbkJhc2U2NA=="}}`, nil, false},

		// IP addresses.
		{"IpAddress in range", `{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, ctx{"aws:SourceIp": {"203.0.113.77"}}, true},
		{"IpAddress out of range", `{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, ctx{"aws:SourceIp": {"203.0.114.1"}}, false},
		{"IpAddress single address is /32", `{"IpAddress":{"aws:SourceIp":"10.0.0.1"}}`, ctx{"aws:SourceIp": {"10.0.0.1"}}, true},
		{"IpAddress single address other", `{"IpAddress":{"aws:SourceIp":"10.0.0.1"}}`, ctx{"aws:SourceIp": {"10.0.0.2"}}, false},
		{"IpAddress IPv6", `{"IpAddress":{"aws:SourceIp":["203.0.113.0/24","2001:DB8:1234:5678::/64"]}}`, ctx{"aws:SourceIp": {"2001:db8:1234:5678::1"}}, true},
		{"IpAddress unmasked range", `{"IpAddress":{"aws:SourceIp":"203.0.113.9/24"}}`, ctx{"aws:SourceIp": {"203.0.113.200"}}, true},
		{"IpAddress missing key", `{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, nil, false},
		{"IpAddress not an address", `{"IpAddress":{"aws:SourceIp":"0.0.0.0/0"}}`, ctx{"aws:SourceIp": {"vpce-1"}}, false},
		{"NotIpAddress in range", `{"NotIpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, ctx{"aws:SourceIp": {"203.0.113.77"}}, false},
		{"NotIpAddress out of range", `{"NotIpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, ctx{"aws:SourceIp": {"192.0.2.1"}}, true},
		{"NotIpAddress missing key", `{"NotIpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, nil, true},

		// ARN operators: each segment matched separately, case-sensitive.
		{"ArnEquals", `{"ArnEquals":{"aws:SourceArn":"arn:aws:sns:REGION:123456789012:TOPIC-ID"}}`, ctx{"aws:SourceArn": {"arn:aws:sns:REGION:123456789012:TOPIC-ID"}}, true},
		{"ArnEquals takes wildcards", `{"ArnEquals":{"aws:SourceArn":"arn:aws:sns:*:123456789012:*"}}`, ctx{"aws:SourceArn": {"arn:aws:sns:us-east-1:123456789012:topic"}}, true},
		{"ArnLike", `{"ArnLike":{"aws:SourceArn":"arn:aws:s3:::bucket-*"}}`, ctx{"aws:SourceArn": {"arn:aws:s3:::bucket-1"}}, true},
		{"ArnLike is case-sensitive", `{"ArnLike":{"aws:SourceArn":"arn:aws:s3:::bucket-*"}}`, ctx{"aws:SourceArn": {"arn:aws:s3:::Bucket-1"}}, false},
		{"ArnLike star stays in its segment", `{"ArnLike":{"k":"arn:aws:iam::1*2:role/r"}}`, ctx{"k": {"arn:aws:iam::1:x:2:role/r"}}, false},
		{"ArnLike star in segment", `{"ArnLike":{"k":"arn:aws:iam::1*2:role/r"}}`, ctx{"k": {"arn:aws:iam::1002:role/r"}}, true},
		{"ArnLike missing key", `{"ArnLike":{"aws:SourceArn":"arn:aws:s3:::b"}}`, nil, false},
		{"ArnNotEquals", `{"ArnNotEquals":{"aws:SourceArn":"arn:aws:s3:::b"}}`, ctx{"aws:SourceArn": {"arn:aws:s3:::c"}}, true},
		{"ArnNotLike match", `{"ArnNotLike":{"aws:SourceArn":"arn:aws:s3:::*"}}`, ctx{"aws:SourceArn": {"arn:aws:s3:::c"}}, false},
		{"ArnNotLike missing key", `{"ArnNotLike":{"aws:SourceArn":"arn:aws:s3:::*"}}`, nil, true},

		// Null tests presence only.
		{"Null true absent", `{"Null":{"aws:TokenIssueTime":"true"}}`, nil, true},
		{"Null true present", `{"Null":{"aws:TokenIssueTime":"true"}}`, ctx{"aws:TokenIssueTime": {"2020-01-01T00:00:00Z"}}, false},
		{"Null false present", `{"Null":{"aws:TokenIssueTime":"false"}}`, ctx{"aws:TokenIssueTime": {"2020-01-01T00:00:00Z"}}, true},
		{"Null false absent", `{"Null":{"aws:TokenIssueTime":false}}`, nil, false},
		{"Null empty set is absent", `{"Null":{"aws:TagKeys":"true"}}`, ctx{"aws:TagKeys": {}}, true},

		// IfExists: a missing key makes the condition true.
		{"StringLikeIfExists missing key", `{"StringLikeIfExists":{"ec2:InstanceType":["t1.*","t2.*","m3.*"]}}`, nil, true},
		{"StringLikeIfExists match", `{"StringLikeIfExists":{"ec2:InstanceType":["t1.*","t2.*","m3.*"]}}`, ctx{"ec2:InstanceType": {"t2.micro"}}, true},
		{"StringLikeIfExists mismatch", `{"StringLikeIfExists":{"ec2:InstanceType":["t1.*","t2.*","m3.*"]}}`, ctx{"ec2:InstanceType": {"m5.large"}}, false},
		{"StringNotEqualsIfExists missing key", `{"StringNotEqualsIfExists":{"k":"x"}}`, nil, true},
		{"StringNotEqualsIfExists same", `{"StringNotEqualsIfExists":{"k":"x"}}`, ctx{"k": {"x"}}, false},
		{"NumericLessThanIfExists missing key", `{"NumericLessThanIfExists":{"k":1}}`, nil, true},
		{"BoolIfExists present", `{"BoolIfExists":{"aws:MultiFactorAuthPresent":"true"}}`, ctx{"aws:MultiFactorAuthPresent": {"false"}}, false},
		{"IpAddressIfExists missing key", `{"IpAddressIfExists":{"aws:SourceIp":"10.0.0.0/8"}}`, nil, true},
		{"ArnLikeIfExists missing key", `{"ArnLikeIfExists":{"aws:SourceArn":"arn:aws:s3:::x"}}`, nil, true},
		{"DateLessThanIfExists missing key", `{"DateLessThanIfExists":{"k":"2020-01-01"}}`, nil, true},

		// Set qualifiers.
		{"ForAllValues missing key", `{"ForAllValues:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, nil, true},
		{"ForAllValues empty set", `{"ForAllValues:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, ctx{"aws:TagKeys": {}}, true},
		{"ForAllValues empty string", `{"ForAllValues:StringEquals":{"aws:TagKeys":["environment"]}}`, ctx{"aws:TagKeys": {""}}, true},
		{"ForAllValues subset", `{"ForAllValues:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, ctx{"aws:TagKeys": {"environment"}}, true},
		{"ForAllValues all", `{"ForAllValues:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, ctx{"aws:TagKeys": {"environment", "cost-center"}}, true},
		{"ForAllValues extra value", `{"ForAllValues:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, ctx{"aws:TagKeys": {"environment", "dept"}}, false},
		{"ForAllValues with Null false missing key", `{"ForAllValues:StringEquals":{"aws:TagKeys":["environment"]},"Null":{"aws:TagKeys":"false"}}`, nil, false},
		{"ForAllValues:StringLike", `{"ForAllValues:StringLike":{"k":["a*","b*"]}}`, ctx{"k": {"a1", "b2"}}, true},
		{"ForAllValues:StringLike one off", `{"ForAllValues:StringLike":{"k":["a*","b*"]}}`, ctx{"k": {"a1", "c2"}}, false},
		{"ForAllValues:StringNotEquals none match", `{"ForAllValues:StringNotEquals":{"k":["x","y"]}}`, ctx{"k": {"a", "b"}}, true},
		{"ForAllValues:StringNotEquals one matches", `{"ForAllValues:StringNotEquals":{"k":["x","y"]}}`, ctx{"k": {"a", "y"}}, false},
		{"ForAllValues:StringNotLike missing key", `{"ForAllValues:StringNotLike":{"aws:ResourceOrgPaths":["o-a1b2c3d4e5/r-ab12/ou-ab12-11111111/*"]}}`, nil, true},
		{"ForAllValues:ArnLike", `{"ForAllValues:ArnLike":{"k":"arn:aws:s3:::b/*"}}`, ctx{"k": {"arn:aws:s3:::b/1", "arn:aws:s3:::b/2"}}, true},
		{"ForAllValues:Bool", `{"ForAllValues:Bool":{"k":"true"}}`, ctx{"k": {"true", "false"}}, false},
		{"ForAnyValue missing key", `{"ForAnyValue:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, nil, false},
		{"ForAnyValue empty set", `{"ForAnyValue:StringEquals":{"aws:TagKeys":["environment"]}}`, ctx{"aws:TagKeys": {}}, false},
		{"ForAnyValue one matches", `{"ForAnyValue:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, ctx{"aws:TagKeys": {"environment", "dept"}}, true},
		{"ForAnyValue none matches", `{"ForAnyValue:StringEquals":{"aws:TagKeys":["environment","cost-center"]}}`, ctx{"aws:TagKeys": {"dept"}}, false},
		{"ForAnyValue is case-sensitive", `{"ForAnyValue:StringEquals":{"aws:TagKeys":"environment"}}`, ctx{"aws:TagKeys": {"Environment"}}, false},
		{"ForAnyValue:StringNotEquals one differs", `{"ForAnyValue:StringNotEquals":{"k":["x"]}}`, ctx{"k": {"x", "z"}}, true},
		{"ForAnyValue:StringNotEquals all match", `{"ForAnyValue:StringNotEquals":{"k":["x","y"]}}`, ctx{"k": {"x", "y"}}, false},
		{"ForAnyValue:StringNotEquals missing key", `{"ForAnyValue:StringNotEquals":{"k":["x"]}}`, nil, false},
		{"ForAnyValue:StringLikeIfExists missing key", `{"ForAnyValue:StringLikeIfExists":{"k":"a*"}}`, nil, true},
		{"ForAnyValue:NumericGreaterThan", `{"ForAnyValue:NumericGreaterThan":{"k":5}}`, ctx{"k": {"1", "6"}}, true},
		{"for-all qualifier is case-insensitive", `{"forallvalues:stringequals":{"k":"a"}}`, ctx{"k": {"a"}}, true},

		// A multivalued key without a qualifier: a positive operator needs
		// one value to match, a negated one needs all values to match none.
		{"multivalued StringEquals", `{"StringEquals":{"k":"b"}}`, ctx{"k": {"a", "b"}}, true},
		{"multivalued StringNotEquals", `{"StringNotEquals":{"k":"b"}}`, ctx{"k": {"a", "b"}}, false},

		// Several operators and keys are ANDed.
		{"two keys both match", `{"StringEquals":{"a":"1","b":"2"}}`, ctx{"a": {"1"}, "b": {"2"}}, true},
		{"two keys one fails", `{"StringEquals":{"a":"1","b":"2"}}`, ctx{"a": {"1"}, "b": {"3"}}, false},
		{"two operators", `{"StringEquals":{"a":"1"},"NumericLessThan":{"n":5}}`, ctx{"a": {"1"}, "n": {"7"}}, false},

		// Policy variables in condition values.
		{"variable", `{"StringEquals":{"s3:prefix":"home/${aws:username}"}}`, ctx{"s3:prefix": {"home/alice"}}, true},
		{"variable other user", `{"StringEquals":{"s3:prefix":"home/${aws:username}"}}`, ctx{"s3:prefix": {"home/bob"}}, false},
		{"variable StringLike", `{"StringLike":{"s3:prefix":["","home/","home/${aws:username}/*"]}}`, ctx{"s3:prefix": {"home/alice/docs"}}, true},
		{"variable from context", `{"StringEquals":{"aws:ResourceTag/owner":"${aws:PrincipalTag/owner}"}}`, ctx{"aws:ResourceTag/owner": {"x"}, "aws:PrincipalTag/owner": {"x"}}, true},
		{"variable key case", `{"StringEquals":{"k":"${AWS:USERNAME}"}}`, ctx{"k": {"alice"}}, true},
		// "Policy variables with no value": positive operators don't match,
		// negated ones do.
		{"unresolved variable StringEquals", `{"StringEquals":{"s3:ExistingObjectTag/Team":"${aws:PrincipalTag/Team}"}}`, ctx{"s3:ExistingObjectTag/Team": {"x"}}, false},
		{"unresolved variable StringNotEquals", `{"StringNotEquals":{"s3:ExistingObjectTag/Team":"${aws:PrincipalTag/Team}"}}`, ctx{"s3:ExistingObjectTag/Team": {"x"}}, true},
		{"multivalued key as variable", `{"StringEquals":{"k":"${aws:TagKeys}"}}`, ctx{"k": {"a"}, "aws:TagKeys": {"a", "b"}}, false},
		{"variable default", `{"StringEquals":{"k":"${aws:PrincipalTag/team, 'company-wide'}"}}`, ctx{"k": {"company-wide"}}, true},
		{"escape star", `{"StringLike":{"k":"a${*}"}}`, ctx{"k": {"ab"}}, false},
		{"escape star literal", `{"StringLike":{"k":"a${*}"}}`, ctx{"k": {"a*"}}, true},
		{"escape question and dollar", `{"StringEquals":{"k":"${?}${$}"}}`, ctx{"k": {"?$"}}, true},
		{"derived key aws:PrincipalType", `{"StringEquals":{"aws:PrincipalType":"User"}}`, nil, true},
		{"context overrides derived key", `{"StringEquals":{"aws:username":"bob"}}`, ctx{"aws:username": {"bob"}}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			doc := `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":` + c.condition + `}}`
			p := mustParse(t, "p", doc)
			req := &Request{
				Principal: Principal{ARN: "arn:aws:iam::111122223333:user/alice", UserID: "AIDAALICE"},
				Action:    "s3:ListBucket", Resource: "arn:aws:s3:::b", Context: c.ctx,
			}
			r := Evaluate(req, Policies{Identity: []*Policy{p}})
			if r.Allowed() != c.want {
				t.Errorf("allowed = %v, want %v (%v)", r.Allowed(), c.want, r)
			}
		})
	}
}

func TestVariablesNeedVersion2012(t *testing.T) {
	for _, version := range []string{`"Version":"2008-10-17",`, ``} {
		doc := `{` + version + `"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{"k":"${aws:username}"}}}}`
		p := mustParse(t, "p", doc)
		req := &Request{Principal: Principal{ARN: "arn:aws:iam::111122223333:user/alice"}, Action: "s3:ListBucket", Resource: "*"}
		for value, want := range map[string]bool{"alice": false, "${aws:username}": true} {
			req.Context = ctx{"k": {value}}
			if got := Evaluate(req, Policies{Identity: []*Policy{p}}).Allowed(); got != want {
				t.Errorf("%s value %q: allowed = %v, want %v", version, value, got, want)
			}
		}
	}
}
