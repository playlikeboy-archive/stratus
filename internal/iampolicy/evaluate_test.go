package iampolicy

import (
	"testing"
)

const (
	acct  = "111122223333"
	other = "444455556666"
)

var (
	alice    = Principal{ARN: "arn:aws:iam::" + acct + ":user/alice", UserID: "AIDAALICE"}
	bob      = Principal{ARN: "arn:aws:iam::" + acct + ":user/bob", UserID: "AIDABOB"}
	root     = Principal{ARN: "arn:aws:iam::" + acct + ":root"}
	session  = Principal{ARN: "arn:aws:sts::" + acct + ":assumed-role/Dev/sess", UserID: "AROADEV:sess"}
	foreign  = Principal{ARN: "arn:aws:sts::" + other + ":assumed-role/Demo/carlos", UserID: "AROADEMO:carlos"}
	fedUser  = Principal{ARN: "arn:aws:sts::" + acct + ":federated-user/fed", UserID: acct + ":fed", SourceARN: "arn:aws:iam::" + acct + ":user/alice"}
	otherBob = Principal{ARN: "arn:aws:iam::" + other + ":user/bob", UserID: "AIDAOTHERBOB"}
)

const (
	allowAll     = `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"*","Resource":"*"}}`
	allowS3      = `{"Version":"2012-10-17","Statement":{"Sid":"S3","Effect":"Allow","Action":"s3:*","Resource":"*"}}`
	allowSQS     = `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"sqs:*","Resource":"*"}}`
	allowGetOnly = `{"Version":"2012-10-17","Statement":{"Sid":"Get","Effect":"Allow","Action":"s3:GetObject","Resource":"*"}}`
)

// bucketPolicy grants s3:* on arn:aws:s3:::b to principal (a Principal
// element's JSON).
func bucketPolicy(principal string) string {
	return `{"Version":"2012-10-17","Statement":{"Sid":"Grant","Effect":"Allow","Principal":` + principal + `,"Action":"s3:*","Resource":["arn:aws:s3:::b","arn:aws:s3:::b/*"]}}`
}

type evalCase struct {
	name      string
	principal Principal
	action    string
	resource  string
	resAcct   string
	context   map[string][]string
	identity  []string
	resPolicy string
	boundary  string
	session   []string
	required  bool

	want     Decision
	wantType PolicyType
	wantSid  string
}

func runEvalCases(t *testing.T, cases []evalCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var ps Policies
			for i, d := range c.identity {
				ps.Identity = append(ps.Identity, mustParse(t, "identity-"+string(rune('a'+i)), d))
			}
			if c.resPolicy != "" {
				ps.Resource = mustParse(t, "resource", c.resPolicy)
			}
			if c.boundary != "" {
				ps.Boundary = mustParse(t, "boundary", c.boundary)
			}
			for _, d := range c.session {
				ps.Session = append(ps.Session, mustParse(t, "session", d))
			}
			ps.ResourceRequired = c.required
			action, resource := c.action, c.resource
			if action == "" {
				action = "s3:GetObject"
			}
			if resource == "" {
				resource = "arn:aws:s3:::b/key"
			}
			req := &Request{Principal: c.principal, Action: action, Resource: resource, ResourceAccount: c.resAcct, Context: c.context}
			r := Evaluate(req, ps)
			if r.Decision != c.want || r.PolicyType != c.wantType || (c.wantSid != "" && r.Sid != c.wantSid) {
				t.Errorf("Evaluate = %v (%+v), want %v by %v sid %q", r, r, c.want, c.wantType, c.wantSid)
			}
		})
	}
}

// carlosPolicy and carlosBucket are the example of "Policy evaluation for
// requests within a single account" in the IAM User Guide.
const carlosPolicy = `{
    "Version":"2012-10-17",
    "Statement": [
        {"Sid": "AllowS3ListRead", "Effect": "Allow",
         "Action": ["s3:GetBucketLocation","s3:GetAccountPublicAccessBlock","s3:ListAccessPoints","s3:ListAllMyBuckets"],
         "Resource": "arn:aws:s3:::*"},
        {"Sid": "AllowS3Self", "Effect": "Allow", "Action": "s3:*",
         "Resource": ["arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar/*","arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar"]},
        {"Sid": "DenyS3Logs", "Effect": "Deny", "Action": "s3:*", "Resource": "arn:aws:s3:::*log*"}
    ]
}`

const carlosBucket = `{
    "Version":"2012-10-17",
    "Statement": [{
        "Effect": "Allow",
        "Principal": {"AWS": "arn:aws:iam::123456789012:user/carlossalazar"},
        "Action": "s3:*",
        "Resource": ["arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar/*","arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar"]
    }]
}`

// demoRole and productionBucket are the example of "Cross-account policy
// evaluation logic".
const demoRole = `{
    "Version":"2012-10-17",
    "Statement": [
        {"Sid": "AllowS3ListRead", "Effect": "Allow", "Action": "s3:ListAllMyBuckets", "Resource": "*"},
        {"Sid": "AllowS3ProductionObjectActions", "Effect": "Allow", "Action": "s3:*Object*", "Resource": "arn:aws:s3:::amzn-s3-demo-bucket-production/*"},
        {"Sid": "DenyS3Logs", "Effect": "Deny", "Action": "s3:*", "Resource": ["arn:aws:s3:::*log*","arn:aws:s3:::*log*/*"]}
    ]
}`

const productionBucket = `{
    "Version":"2012-10-17",
    "Statement": [{
        "Effect": "Allow",
        "Action": ["s3:GetObject*","s3:PutObject*","s3:ReplicateObject","s3:RestoreObject"],
        "Principal": {"AWS": "arn:aws:iam::444455556666:role/Demo"},
        "Resource": "arn:aws:s3:::amzn-s3-demo-bucket-production/*"
    }]
}`

func TestEvaluateOrder(t *testing.T) {
	carlos := Principal{ARN: "arn:aws:iam::123456789012:user/carlossalazar"}
	runEvalCases(t, []evalCase{
		{name: "no policy: implicit deny", principal: alice, want: ImplicitDeny, wantType: IdentityBased},
		{name: "allow", principal: alice, identity: []string{allowS3}, want: Allow, wantType: IdentityBased, wantSid: "S3"},
		{name: "allow in a second policy", principal: alice, identity: []string{allowSQS, allowS3}, want: Allow, wantType: IdentityBased},
		{name: "other service: implicit deny", principal: alice, action: "sqs:SendMessage", resource: "arn:aws:sqs:us-east-1:" + acct + ":q", identity: []string{allowS3}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "explicit deny beats allow", principal: alice, identity: []string{allowAll, `{"Statement":[{"Sid":"x","Effect":"Allow","Action":"s3:*","Resource":"*"},{"Sid":"NoGet","Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`}, want: ExplicitDeny, wantType: IdentityBased, wantSid: "NoGet"},
		{name: "deny of another action", principal: alice, action: "s3:PutObject", identity: []string{allowAll, `{"Statement":{"Effect":"Deny","Action":"s3:GetObject","Resource":"*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "deny on its own: still explicit", principal: alice, identity: []string{`{"Statement":{"Sid":"D","Effect":"Deny","Action":"*","Resource":"*"}}`}, want: ExplicitDeny, wantType: IdentityBased, wantSid: "D"},

		{name: "docs: carlos writes to a log bucket", principal: carlos, action: "s3:PutObject", resource: "arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar-logs/f", identity: []string{carlosPolicy}, want: ExplicitDeny, wantType: IdentityBased, wantSid: "DenyS3Logs"},
		{name: "docs: carlos writes to his bucket", principal: carlos, action: "s3:PutObject", resource: "arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar/f", identity: []string{carlosPolicy}, resPolicy: carlosBucket, want: Allow, wantType: IdentityBased, wantSid: "AllowS3Self"},
		{name: "docs: carlos with the bucket policy alone", principal: carlos, action: "s3:PutObject", resource: "arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar/f", resPolicy: carlosBucket, want: Allow, wantType: ResourceBased},
		{name: "docs: carlos lists buckets", principal: carlos, action: "s3:ListAllMyBuckets", resource: "arn:aws:s3:::x", identity: []string{carlosPolicy}, want: Allow, wantType: IdentityBased, wantSid: "AllowS3ListRead"},
	})
}

func TestEvaluateMatching(t *testing.T) {
	runEvalCases(t, []evalCase{
		{name: "action is case-insensitive", principal: alice, action: "S3:getobject", identity: []string{`{"Statement":{"Effect":"Allow","Action":"s3:Get*","Resource":"*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "action question mark", principal: alice, action: "s3:GetObject", identity: []string{`{"Statement":{"Effect":"Allow","Action":"s3:GetObjec?","Resource":"*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "action wildcard mismatch", principal: alice, action: "s3:PutObject", identity: []string{`{"Statement":{"Effect":"Allow","Action":"s3:Get*","Resource":"*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "action wildcard in the middle", principal: alice, action: "s3:GetObjectTagging", identity: []string{`{"Statement":{"Effect":"Allow","Action":"s3:*Object*","Resource":"*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "action without wildcard is exact", principal: alice, action: "s3:GetObjectAcl", identity: []string{allowGetOnly}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "resource is case-sensitive", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:s3:::B/*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "resource wildcard", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:s3:::b/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "resource of the bucket does not cover objects", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:s3:::b"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "resource list", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":["arn:aws:s3:::a/*","arn:aws:s3:::b/*"]}}`}, want: Allow, wantType: IdentityBased},
		{name: "resource region wildcard", principal: alice, action: "dynamodb:GetItem", resource: "arn:aws:dynamodb:us-east-1:" + acct + ":table/t", identity: []string{`{"Statement":{"Effect":"Allow","Action":"dynamodb:*","Resource":"arn:aws:dynamodb:*:` + acct + `:table/t"}}`}, want: Allow, wantType: IdentityBased},
		{name: "resource question mark", principal: alice, resource: "arn:aws:s3:::b/k1", identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:s3:::b/k?"}}`}, want: Allow, wantType: IdentityBased},
		{name: "resource star spans slashes", principal: alice, resource: "arn:aws:s3:::amzn-s3-demo-bucket/1/2/test/3/object.jpg", identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:s3:::amzn-s3-demo-bucket/*/test/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "resource docs non-match", principal: alice, resource: "arn:aws:s3:::amzn-s3-demo-bucket/1-test/object.jpg", identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:s3:::amzn-s3-demo-bucket/*/test/*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "resource segment star does not cross colons", principal: alice, action: "sqs:SendMessage", resource: "arn:aws:sqs:us-east-1:" + acct + ":q", identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:sqs:us*1:` + acct + `:q"}}`}, want: Allow, wantType: IdentityBased},
		{name: "resource trailing star crosses colons", principal: alice, action: "sqs:SendMessage", resource: "arn:aws:sqs:us-east-1:" + acct + ":q", identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:sqs:*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "resource with colons in its last part", principal: alice, action: "lambda:InvokeFunction", resource: "arn:aws:lambda:us-east-1:" + acct + ":function:f:live", identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"arn:aws:lambda:us-east-1:` + acct + `:function:f*"}}`}, want: Allow, wantType: IdentityBased},

		{name: "NotAction allows the rest", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","NotAction":"iam:*","Resource":"*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "NotAction excludes", principal: alice, action: "iam:CreateUser", resource: "arn:aws:iam::" + acct + ":user/x", identity: []string{`{"Statement":{"Effect":"Allow","NotAction":"iam:*","Resource":"*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "Deny with NotAction denies the rest", principal: alice, action: "s3:PutObject", identity: []string{allowAll, `{"Statement":{"Sid":"OnlyReads","Effect":"Deny","NotAction":["s3:Get*","s3:List*"],"Resource":"*"}}`}, want: ExplicitDeny, wantType: IdentityBased, wantSid: "OnlyReads"},
		{name: "Deny with NotAction spares the listed", principal: alice, action: "s3:GetObject", identity: []string{allowAll, `{"Statement":{"Effect":"Deny","NotAction":["s3:Get*","s3:List*"],"Resource":"*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "NotResource allows the rest", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","Action":"s3:*","NotResource":"arn:aws:s3:::b/secret/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "NotResource excludes", principal: alice, resource: "arn:aws:s3:::b/secret/x", identity: []string{`{"Statement":{"Effect":"Allow","Action":"s3:*","NotResource":"arn:aws:s3:::b/secret/*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "Deny with NotResource", principal: alice, resource: "arn:aws:s3:::c/x", identity: []string{allowAll, `{"Statement":{"Sid":"OnlyB","Effect":"Deny","Action":"s3:*","NotResource":["arn:aws:s3:::b","arn:aws:s3:::b/*"]}}`}, want: ExplicitDeny, wantType: IdentityBased, wantSid: "OnlyB"},
		{name: "Deny with NotResource spares the listed", principal: alice, identity: []string{allowAll, `{"Statement":{"Effect":"Deny","Action":"s3:*","NotResource":["arn:aws:s3:::b","arn:aws:s3:::b/*"]}}`}, want: Allow, wantType: IdentityBased},
		{name: "NotAction with NotResource", principal: alice, action: "sqs:SendMessage", resource: "arn:aws:sqs:us-east-1:" + acct + ":q", identity: []string{`{"Statement":{"Effect":"Allow","NotAction":"s3:*","NotResource":"arn:aws:sqs:*:*:secret"}}`}, want: Allow, wantType: IdentityBased},
		{name: "condition failing: statement does not apply", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"Bool":{"aws:SecureTransport":"true"}}}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "deny condition with missing key does not apply", principal: alice, identity: []string{allowAll, `{"Statement":{"Effect":"Deny","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:RequestedRegion":"eu-west-1"}}}}`}, want: Allow, wantType: IdentityBased},
		{name: "deny StringNotEquals with missing key applies", principal: alice, identity: []string{allowAll, `{"Statement":{"Sid":"Region","Effect":"Deny","Action":"*","Resource":"*","Condition":{"StringNotEquals":{"aws:RequestedRegion":"eu-west-1"}}}}`}, want: ExplicitDeny, wantType: IdentityBased, wantSid: "Region"},
		// "If you are using an "Effect": StringNotEqualsIfExists, the
		// request is still denied even if the condition key is not present."
		{name: "deny StringNotEqualsIfExists with missing key applies", principal: alice, identity: []string{allowAll, `{"Statement":{"Effect":"Deny","Action":"*","Resource":"*","Condition":{"StringNotEqualsIfExists":{"aws:RequestedRegion":"eu-west-1"}}}}`}, want: ExplicitDeny, wantType: IdentityBased},
		{name: "deny StringEqualsIfExists with missing key applies", principal: alice, identity: []string{allowAll, `{"Statement":{"Effect":"Deny","Action":"*","Resource":"*","Condition":{"StringEqualsIfExists":{"aws:RequestedRegion":"eu-west-1"}}}}`}, want: ExplicitDeny, wantType: IdentityBased},
		{name: "deny StringEqualsIfExists with other value does not apply", principal: alice, context: map[string][]string{"aws:RequestedRegion": {"us-east-1"}}, identity: []string{allowAll, `{"Statement":{"Effect":"Deny","Action":"*","Resource":"*","Condition":{"StringEqualsIfExists":{"aws:RequestedRegion":"eu-west-1"}}}}`}, want: Allow, wantType: IdentityBased},
		{name: "deny ForAnyValue with missing key does not apply", principal: alice, identity: []string{allowAll, `{"Statement":{"Effect":"Deny","Action":"*","Resource":"*","Condition":{"ForAnyValue:StringEquals":{"aws:TagKeys":"x"}}}}`}, want: Allow, wantType: IdentityBased},
		{name: "allow ForAllValues with missing key applies", principal: alice, identity: []string{`{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"ForAllValues:StringEquals":{"aws:TagKeys":"x"}}}}`}, want: Allow, wantType: IdentityBased},
	})
}

func TestEvaluateVariables(t *testing.T) {
	home := `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/home/${aws:username}/*"}}`
	runEvalCases(t, []evalCase{
		{name: "own home", principal: alice, resource: "arn:aws:s3:::b/home/alice/f", identity: []string{home}, want: Allow, wantType: IdentityBased},
		{name: "other home", principal: alice, resource: "arn:aws:s3:::b/home/bob/f", identity: []string{home}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "no aws:username for a role session", principal: session, resource: "arn:aws:s3:::b/home/sess/f", identity: []string{home}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "unresolved variable in NotResource excludes nothing", principal: session, resource: "arn:aws:s3:::b/home/x/f", identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","NotResource":"arn:aws:s3:::b/home/${aws:username}/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "version 2008: literal", principal: alice, resource: "arn:aws:s3:::b/home/alice/f", identity: []string{`{"Version":"2008-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/home/${aws:username}/*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "version 2008: literal match", principal: alice, resource: "arn:aws:s3:::b/home/${aws:username}/f", identity: []string{`{"Version":"2008-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/home/${aws:username}/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "no version: literal", principal: alice, resource: "arn:aws:s3:::b/home/alice/f", identity: []string{`{"Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/home/${aws:username}/*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "aws:userid", principal: session, resource: "arn:aws:s3:::b/AROADEV:sess/f", identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/${aws:userid}/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "aws:PrincipalAccount", principal: alice, action: "sqs:SendMessage", resource: "arn:aws:sqs:us-east-1:" + acct + ":q", identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"sqs:*","Resource":"arn:aws:sqs:*:${aws:PrincipalAccount}:*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "aws:PrincipalArn of a session is the role", principal: session, identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::` + acct + `:role/Dev"}}}}`}, want: Allow, wantType: IdentityBased},
		{name: "context key as variable", principal: alice, resource: "arn:aws:s3:::b-yellow/f", context: map[string][]string{"aws:PrincipalTag/team": {"yellow"}}, identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b-${aws:PrincipalTag/team, 'company-wide'}/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "variable default", principal: alice, resource: "arn:aws:s3:::b-company-wide/f", identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b-${aws:PrincipalTag/team, 'company-wide'}/*"}}`}, want: Allow, wantType: IdentityBased},
		{name: "variable value is literal", principal: alice, resource: "arn:aws:s3:::b-x/f", context: map[string][]string{"aws:PrincipalTag/team": {"*"}}, identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b-${aws:PrincipalTag/team}/*"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "escaped star is literal", principal: alice, resource: "arn:aws:s3:::b/x", identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/${*}"}}`}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "escaped star matches a star", principal: alice, resource: "arn:aws:s3:::b/*", identity: []string{`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/${*}"}}`}, want: Allow, wantType: IdentityBased},
		{name: "deny with variable", principal: alice, resource: "arn:aws:s3:::b/home/alice/f", identity: []string{allowAll, `{"Version":"2012-10-17","Statement":{"Sid":"NotOwn","Effect":"Deny","Action":"s3:*","Resource":"arn:aws:s3:::b/home/*","Condition":{"StringNotLike":{"s3:prefix":"home/${aws:username}/*"}}}}`}, context: map[string][]string{"s3:prefix": {"home/alice/x"}}, want: Allow, wantType: IdentityBased},
	})
}

func TestEvaluateBoundariesAndSessions(t *testing.T) {
	s3Only := `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":["s3:*","cloudwatch:*","ec2:*"],"Resource":"*"}}`
	sqsOnly := allowSQS
	runEvalCases(t, []evalCase{
		{name: "boundary allows", principal: alice, identity: []string{allowAll}, boundary: s3Only, want: Allow, wantType: IdentityBased},
		{name: "boundary does not allow", principal: alice, identity: []string{allowAll}, boundary: sqsOnly, want: ImplicitDeny, wantType: PermissionsBoundary},
		{name: "boundary alone grants nothing", principal: alice, boundary: s3Only, want: ImplicitDeny, wantType: IdentityBased},
		{name: "explicit deny in boundary", principal: alice, identity: []string{allowAll}, boundary: `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*"},{"Sid":"NoLogs","Effect":"Deny","Action":"*","Resource":"arn:aws:s3:::*log*"}]}`, resource: "arn:aws:s3:::logs/x", want: ExplicitDeny, wantType: PermissionsBoundary, wantSid: "NoLogs"},
		// "Evaluating effective permissions with boundaries": an explicit
		// deny in a boundary beats a resource-based grant, an implicit one
		// does not limit a grant to an IAM user.
		{name: "boundary deny beats resource grant", principal: alice, resource: "arn:aws:s3:::b/x", identity: []string{allowAll}, resPolicy: bucketPolicy(`{"AWS":"` + alice.ARN + `"}`), boundary: `{"Statement":{"Effect":"Deny","Action":"s3:*","Resource":"*"}}`, want: ExplicitDeny, wantType: PermissionsBoundary},
		{name: "resource grant to a user ignores the boundary", principal: alice, resPolicy: bucketPolicy(`{"AWS":"` + alice.ARN + `"}`), boundary: sqsOnly, want: Allow, wantType: ResourceBased, wantSid: "Grant"},
		{name: "resource grant to a role is limited by the boundary", principal: session, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:role/Dev"}`), boundary: sqsOnly, want: ImplicitDeny, wantType: PermissionsBoundary},
		{name: "resource grant to a role within the boundary", principal: session, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:role/Dev"}`), boundary: s3Only, want: Allow, wantType: ResourceBased},
		{name: "resource grant to a role without boundary", principal: session, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:role/Dev"}`), want: Allow, wantType: ResourceBased},
		{name: "resource grant to the session ignores the boundary", principal: session, resPolicy: bucketPolicy(`{"AWS":"` + session.ARN + `"}`), boundary: sqsOnly, want: Allow, wantType: ResourceBased},
		{name: "resource grant to everyone ignores the boundary", principal: session, resPolicy: bucketPolicy(`"*"`), boundary: sqsOnly, want: Allow, wantType: ResourceBased},
		{name: "resource grant to the account defers to identity", principal: session, resPolicy: bucketPolicy(`{"AWS":"` + acct + `"}`), identity: []string{allowAll}, boundary: sqsOnly, want: ImplicitDeny, wantType: PermissionsBoundary},

		{name: "session policy allows", principal: session, identity: []string{allowAll}, session: []string{allowS3}, want: Allow, wantType: IdentityBased},
		{name: "session policy does not allow", principal: session, identity: []string{allowAll}, session: []string{sqsOnly}, want: ImplicitDeny, wantType: SessionPolicy},
		{name: "session policies combine", principal: session, identity: []string{allowAll}, session: []string{sqsOnly, allowGetOnly}, want: Allow, wantType: IdentityBased},
		{name: "session policy grants nothing alone", principal: session, session: []string{allowAll}, want: ImplicitDeny, wantType: IdentityBased},
		{name: "explicit deny in session policy", principal: session, identity: []string{allowAll}, session: []string{`{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*"},{"Sid":"S","Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`}, want: ExplicitDeny, wantType: SessionPolicy, wantSid: "S"},
		{name: "boundary and session policy both checked", principal: session, identity: []string{allowAll}, boundary: s3Only, session: []string{sqsOnly}, want: ImplicitDeny, wantType: SessionPolicy},
		// "Session policies" in the IAM User Guide: a grant to the role is
		// limited by session policies, a grant to the session is not.
		{name: "resource grant to the role limited by session policy", principal: session, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:role/Dev"}`), session: []string{sqsOnly}, want: ImplicitDeny, wantType: SessionPolicy},
		{name: "resource grant to the session ignores session policy", principal: session, resPolicy: bucketPolicy(`{"AWS":"` + session.ARN + `"}`), session: []string{sqsOnly}, want: Allow, wantType: ResourceBased},
		{name: "resource grant to everyone ignores session policy", principal: session, resPolicy: bucketPolicy(`"*"`), session: []string{sqsOnly}, want: Allow, wantType: ResourceBased},

		// Federated users (GetFederationToken).
		{name: "federated user: grant to its ARN", principal: fedUser, resPolicy: bucketPolicy(`{"AWS":"` + fedUser.ARN + `"}`), session: []string{sqsOnly}, want: Allow, wantType: ResourceBased},
		{name: "federated user: grant to its IAM user is limited", principal: fedUser, resPolicy: bucketPolicy(`{"AWS":"` + alice.ARN + `"}`), session: []string{sqsOnly}, want: ImplicitDeny, wantType: SessionPolicy},
		{name: "federated user: grant to its IAM user within session policy", principal: fedUser, resPolicy: bucketPolicy(`{"AWS":"` + alice.ARN + `"}`), session: []string{allowS3}, want: Allow, wantType: ResourceBased},
	})
}

func TestEvaluateResourcePolicies(t *testing.T) {
	rolePath := Principal{ARN: "arn:aws:sts::" + acct + ":assumed-role/Dev/sess", SourceARN: "arn:aws:iam::" + acct + ":role/team/Dev"}
	runEvalCases(t, []evalCase{
		{name: "same account: resource grant alone", principal: alice, resPolicy: bucketPolicy(`{"AWS":"` + alice.ARN + `"}`), want: Allow, wantType: ResourceBased, wantSid: "Grant"},
		{name: "same account: grant to another user", principal: bob, resPolicy: bucketPolicy(`{"AWS":"` + alice.ARN + `"}`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "same account: grant to the account id needs identity", principal: alice, resPolicy: bucketPolicy(`{"AWS":"` + acct + `"}`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "same account: grant to the root ARN needs identity", principal: alice, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:root"}`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "same account: grant to the account with identity", principal: alice, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:root"}`), identity: []string{allowS3}, want: Allow, wantType: IdentityBased},
		{name: "same account: identity alone", principal: alice, resPolicy: bucketPolicy(`{"AWS":"` + bob.ARN + `"}`), identity: []string{allowS3}, want: Allow, wantType: IdentityBased},
		{name: "same account: resource policy for another resource", principal: alice, resource: "arn:aws:s3:::c/k", resPolicy: bucketPolicy(`"*"`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "statement without Principal grants no one", principal: alice, resPolicy: `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*"}}`, want: ImplicitDeny, wantType: IdentityBased},
		{name: "grant to a user id", principal: alice, resPolicy: bucketPolicy(`{"AWS":"AIDAALICE"}`), want: Allow, wantType: ResourceBased},
		{name: "grant to everyone with AWS star", principal: alice, resPolicy: bucketPolicy(`{"AWS":"*"}`), want: Allow, wantType: ResourceBased},
		{name: "grant to a role matches its session", principal: session, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:role/Dev"}`), want: Allow, wantType: ResourceBased},
		{name: "grant to a role with a path matches its session", principal: rolePath, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:role/team/Dev"}`), want: Allow, wantType: ResourceBased},
		{name: "grant to another role", principal: session, resPolicy: bucketPolicy(`{"AWS":"arn:aws:iam::` + acct + `:role/Ops"}`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "grant to another session of the role", principal: session, resPolicy: bucketPolicy(`{"AWS":"arn:aws:sts::` + acct + `:assumed-role/Dev/other"}`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "grant to a role id matches its session", principal: session, resPolicy: bucketPolicy(`{"AWS":"AROADEV"}`), want: Allow, wantType: ResourceBased},
		{name: "grant to a list of principals", principal: bob, resPolicy: bucketPolicy(`{"AWS":["` + alice.ARN + `","` + bob.ARN + `"]}`), want: Allow, wantType: ResourceBased},
		{name: "resource deny to everyone", principal: alice, identity: []string{allowAll}, resPolicy: `{"Statement":{"Sid":"Lock","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*"}}`, want: ExplicitDeny, wantType: ResourceBased, wantSid: "Lock"},
		{name: "resource deny to the account covers its users", principal: alice, identity: []string{allowAll}, resPolicy: `{"Statement":{"Effect":"Deny","Principal":{"AWS":"` + acct + `"},"Action":"s3:*","Resource":"*"}}`, want: ExplicitDeny, wantType: ResourceBased},
		{name: "resource deny to a role covers its sessions", principal: session, identity: []string{allowAll}, resPolicy: `{"Statement":{"Effect":"Deny","Principal":{"AWS":"arn:aws:iam::` + acct + `:role/Dev"},"Action":"s3:*","Resource":"*"}}`, want: ExplicitDeny, wantType: ResourceBased},
		{name: "resource deny to another user", principal: alice, identity: []string{allowAll}, resPolicy: `{"Statement":{"Effect":"Deny","Principal":{"AWS":"` + bob.ARN + `"},"Action":"s3:*","Resource":"*"}}`, want: Allow, wantType: IdentityBased},
		{name: "resource deny without Principal applies to no one", principal: alice, identity: []string{allowAll}, resPolicy: `{"Statement":{"Effect":"Deny","Action":"s3:*","Resource":"*"}}`, want: Allow, wantType: IdentityBased},
		{name: "docs: deny unless aws:PrincipalArn", principal: session, identity: []string{allowAll}, resPolicy: `{"Version":"2012-10-17","Statement":{"Sid":"DenyCrossAuditAccess","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"*","Condition":{"ArnNotEquals":{"aws:PrincipalArn":"arn:aws:iam::` + acct + `:role/read-only-role"}}}}`, want: ExplicitDeny, wantType: ResourceBased, wantSid: "DenyCrossAuditAccess"},
		{name: "docs: aws:PrincipalArn exempts the role's sessions", principal: Principal{ARN: "arn:aws:sts::" + acct + ":assumed-role/read-only-role/s"}, identity: []string{allowAll}, resPolicy: `{"Version":"2012-10-17","Statement":{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"*","Condition":{"ArnNotEquals":{"aws:PrincipalArn":"arn:aws:iam::` + acct + `:role/read-only-role"}}}}`, want: Allow, wantType: IdentityBased},
	})
}

func TestEvaluateCrossAccount(t *testing.T) {
	runEvalCases(t, []evalCase{
		{name: "docs: Demo role writes to the production bucket", principal: foreign, action: "s3:PutObject", resource: "arn:aws:s3:::amzn-s3-demo-bucket-production/f", resAcct: acct, identity: []string{demoRole}, resPolicy: productionBucket, want: Allow, wantType: ResourceBased},
		{name: "docs: Demo role writes to the logs bucket", principal: foreign, action: "s3:PutObject", resource: "arn:aws:s3:::amzn-s3-demo-bucket-production-logs/f", resAcct: acct, identity: []string{demoRole}, want: ExplicitDeny, wantType: IdentityBased, wantSid: "DenyS3Logs"},
		{name: "docs: Demo role may not delete", principal: foreign, action: "s3:DeleteObject", resource: "arn:aws:s3:::amzn-s3-demo-bucket-production/f", resAcct: acct, identity: []string{demoRole}, resPolicy: productionBucket, want: ImplicitDeny, wantType: ResourceBased},
		{name: "identity alone is not enough", principal: otherBob, resAcct: acct, identity: []string{allowAll}, want: ImplicitDeny, wantType: ResourceBased},
		{name: "resource alone is not enough", principal: otherBob, resAcct: acct, resPolicy: bucketPolicy(`{"AWS":"` + otherBob.ARN + `"}`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "both allow", principal: otherBob, resAcct: acct, identity: []string{allowS3}, resPolicy: bucketPolicy(`{"AWS":"` + otherBob.ARN + `"}`), want: Allow, wantType: ResourceBased},
		{name: "grant to the account", principal: otherBob, resAcct: acct, identity: []string{allowS3}, resPolicy: bucketPolicy(`{"AWS":"` + other + `"}`), want: Allow, wantType: ResourceBased},
		{name: "grant to everyone", principal: otherBob, resAcct: acct, identity: []string{allowS3}, resPolicy: bucketPolicy(`"*"`), want: Allow, wantType: ResourceBased},
		{name: "grant to everyone without identity", principal: otherBob, resAcct: acct, resPolicy: bucketPolicy(`"*"`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "grant to another account", principal: otherBob, resAcct: acct, identity: []string{allowS3}, resPolicy: bucketPolicy(`{"AWS":"` + acct + `"}`), want: ImplicitDeny, wantType: ResourceBased},
		{name: "boundary limits cross-account", principal: otherBob, resAcct: acct, identity: []string{allowS3}, boundary: allowSQS, resPolicy: bucketPolicy(`{"AWS":"` + otherBob.ARN + `"}`), want: ImplicitDeny, wantType: PermissionsBoundary},
		{name: "session policy limits a grant to the session", principal: foreign, resAcct: acct, identity: []string{allowS3}, session: []string{allowSQS}, resPolicy: bucketPolicy(`{"AWS":"` + foreign.ARN + `"}`), want: ImplicitDeny, wantType: SessionPolicy},
		{name: "account from the resource ARN", principal: otherBob, action: "sqs:SendMessage", resource: "arn:aws:sqs:us-east-1:" + acct + ":q", identity: []string{allowSQS}, want: ImplicitDeny, wantType: ResourceBased},
		{name: "resource policy of the other account", principal: otherBob, action: "sqs:SendMessage", resource: "arn:aws:sqs:us-east-1:" + acct + ":q", identity: []string{allowSQS}, resPolicy: `{"Statement":{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::` + other + `:root"},"Action":"sqs:SendMessage","Resource":"arn:aws:sqs:us-east-1:` + acct + `:q"}}`, want: Allow, wantType: ResourceBased},
		{name: "S3 ARN without account counts as same account", principal: otherBob, identity: []string{allowS3}, want: Allow, wantType: IdentityBased},
		{name: "explicit deny in resource policy", principal: otherBob, resAcct: acct, identity: []string{allowS3}, resPolicy: `{"Statement":[{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*"},{"Sid":"No","Effect":"Deny","Principal":{"AWS":"` + other + `"},"Action":"s3:GetObject","Resource":"*"}]}`, want: ExplicitDeny, wantType: ResourceBased, wantSid: "No"},
	})
}

func TestEvaluateSpecialPrincipals(t *testing.T) {
	sqsPolicy := `{"Version":"2012-10-17","Statement":{"Sid":"SNS","Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"arn:aws:sqs:us-east-1:` + acct + `:q","Condition":{"ArnEquals":{"aws:SourceArn":"arn:aws:sns:us-east-1:` + acct + `:topic"}}}}`
	queue := "arn:aws:sqs:us-east-1:" + acct + ":q"
	sns := Principal{Service: "sns.amazonaws.com"}
	runEvalCases(t, []evalCase{
		{name: "root: allowed without policies", principal: root, want: Allow, wantType: IdentityBased},
		{name: "root: resource deny applies", principal: root, resPolicy: `{"Statement":{"Effect":"Deny","Principal":"*","Action":"*","Resource":"*"}}`, want: ExplicitDeny, wantType: ResourceBased},
		{name: "root: other account's resource needs its policy", principal: Principal{ARN: "arn:aws:iam::" + other + ":root"}, resAcct: acct, want: ImplicitDeny, wantType: ResourceBased},
		{name: "root: other account grants the account", principal: Principal{ARN: "arn:aws:iam::" + other + ":root"}, resAcct: acct, resPolicy: bucketPolicy(`{"AWS":"` + other + `"}`), want: Allow, wantType: ResourceBased},
		{name: "unrestricted principal", principal: Principal{ARN: alice.ARN, Unrestricted: true}, want: Allow, wantType: IdentityBased},
		{name: "unrestricted principal ignores boundary", principal: Principal{ARN: alice.ARN, Unrestricted: true}, boundary: allowSQS, want: Allow, wantType: IdentityBased},
		{name: "unrestricted principal: identity deny applies", principal: Principal{ARN: alice.ARN, Unrestricted: true}, identity: []string{`{"Statement":{"Effect":"Deny","Action":"*","Resource":"*"}}`}, want: ExplicitDeny, wantType: IdentityBased},
		{name: "unrestricted principal: resource deny applies", principal: Principal{ARN: alice.ARN, Unrestricted: true}, resPolicy: `{"Statement":{"Effect":"Deny","Principal":{"AWS":"` + alice.ARN + `"},"Action":"*","Resource":"*"}}`, want: ExplicitDeny, wantType: ResourceBased},

		{name: "service allowed with its source", principal: sns, action: "sqs:SendMessage", resource: queue, context: map[string][]string{"aws:SourceArn": {"arn:aws:sns:us-east-1:" + acct + ":topic"}}, resPolicy: sqsPolicy, want: Allow, wantType: ResourceBased, wantSid: "SNS"},
		{name: "service without its source", principal: sns, action: "sqs:SendMessage", resource: queue, resPolicy: sqsPolicy, want: ImplicitDeny, wantType: ResourceBased},
		{name: "another service", principal: Principal{Service: "events.amazonaws.com"}, action: "sqs:SendMessage", resource: queue, context: map[string][]string{"aws:SourceArn": {"arn:aws:sns:us-east-1:" + acct + ":topic"}}, resPolicy: sqsPolicy, want: ImplicitDeny, wantType: ResourceBased},
		{name: "service without resource policy", principal: sns, action: "sqs:SendMessage", resource: queue, identity: []string{allowAll}, want: ImplicitDeny, wantType: ResourceBased},
		{name: "service and aws:PrincipalServiceName", principal: sns, action: "sqs:SendMessage", resource: queue, resPolicy: `{"Statement":{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:PrincipalServiceName":"sns.amazonaws.com"},"Bool":{"aws:PrincipalIsAWSService":"true"}}}}`, want: Allow, wantType: ResourceBased},
		{name: "service is not a user", principal: sns, action: "sqs:SendMessage", resource: queue, resPolicy: bucketPolicy(`{"AWS":"` + acct + `"}`), want: ImplicitDeny, wantType: ResourceBased},

		{name: "anonymous with public policy", principal: Principal{}, resPolicy: bucketPolicy(`"*"`), want: Allow, wantType: ResourceBased},
		{name: "anonymous without public policy", principal: Principal{}, resPolicy: bucketPolicy(`{"AWS":"` + acct + `"}`), want: ImplicitDeny, wantType: ResourceBased},
		{name: "anonymous: aws:PrincipalType", principal: Principal{}, resPolicy: `{"Statement":{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:PrincipalType":"Anonymous","aws:userid":"anonymous"}}}}`, want: Allow, wantType: ResourceBased},
	})
}

func TestEvaluateNotPrincipal(t *testing.T) {
	deny := func(entries string) string {
		return `{"Statement":{"Sid":"OnlyListed","Effect":"Deny","NotPrincipal":{"AWS":[` + entries + `]},"Action":"s3:*","Resource":"*"}}`
	}
	runEvalCases(t, []evalCase{
		{name: "listed user and account: not denied", principal: alice, identity: []string{allowAll}, resPolicy: deny(`"` + acct + `","` + alice.ARN + `"`), want: Allow, wantType: IdentityBased},
		{name: "unlisted user: denied", principal: bob, identity: []string{allowAll}, resPolicy: deny(`"` + acct + `","` + alice.ARN + `"`), want: ExplicitDeny, wantType: ResourceBased, wantSid: "OnlyListed"},
		// "you must also specify the account ARN of the not-denied
		// principal. Otherwise, the policy might deny access to the entire
		// account containing the principal."
		{name: "user listed without its account: denied", principal: alice, identity: []string{allowAll}, resPolicy: deny(`"` + alice.ARN + `"`), want: ExplicitDeny, wantType: ResourceBased},
		{name: "session exempt by role and account", principal: session, identity: []string{allowAll}, resPolicy: deny(`"arn:aws:iam::` + acct + `:root","arn:aws:iam::` + acct + `:role/Dev"`), want: Allow, wantType: IdentityBased},
		{name: "session exempt by session and account", principal: session, identity: []string{allowAll}, resPolicy: deny(`"` + acct + `","` + session.ARN + `"`), want: Allow, wantType: IdentityBased},
		{name: "session of another role", principal: session, identity: []string{allowAll}, resPolicy: deny(`"` + acct + `","arn:aws:iam::` + acct + `:role/Ops"`), want: ExplicitDeny, wantType: ResourceBased},
		{name: "root exempt by its account", principal: root, resPolicy: deny(`"` + acct + `"`), want: Allow, wantType: IdentityBased},
		{name: "other account: denied", principal: otherBob, resAcct: acct, identity: []string{allowAll}, resPolicy: `{"Statement":[{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*"},{"Effect":"Deny","NotPrincipal":{"AWS":"` + acct + `"},"Action":"*","Resource":"*"}]}`, want: ExplicitDeny, wantType: ResourceBased},
		// "The NotPrincipal element with a Deny effect will always deny any
		// IAM principal that has a permissions boundary policy attached."
		{name: "principal with a boundary is always denied", principal: alice, identity: []string{allowAll}, boundary: allowAll, resPolicy: deny(`"` + acct + `","` + alice.ARN + `"`), want: ExplicitDeny, wantType: ResourceBased},
		{name: "service exempt", principal: Principal{Service: "logs.amazonaws.com"}, resPolicy: `{"Statement":[{"Effect":"Allow","Principal":{"Service":"logs.amazonaws.com"},"Action":"*","Resource":"*"},{"Effect":"Deny","NotPrincipal":{"Service":"logs.amazonaws.com"},"Action":"*","Resource":"*"}]}`, want: Allow, wantType: ResourceBased},
	})
}

func TestEvaluateResourceRequired(t *testing.T) {
	trust := func(principal string) string {
		return `{"Version":"2012-10-17","Statement":{"Sid":"Trust","Effect":"Allow","Principal":` + principal + `,"Action":"sts:AssumeRole"}}`
	}
	role := "arn:aws:iam::" + acct + ":role/Dev"
	assume := `{"Statement":{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"` + role + `"}}`
	runEvalCases(t, []evalCase{
		{name: "trust grants the account, identity allows", principal: alice, action: "sts:AssumeRole", resource: role, required: true, resPolicy: trust(`{"AWS":"` + acct + `"}`), identity: []string{assume}, want: Allow, wantType: IdentityBased},
		{name: "trust grants the account, identity does not", principal: alice, action: "sts:AssumeRole", resource: role, required: true, resPolicy: trust(`{"AWS":"` + acct + `"}`), want: ImplicitDeny, wantType: IdentityBased},
		{name: "trust grants the user", principal: alice, action: "sts:AssumeRole", resource: role, required: true, resPolicy: trust(`{"AWS":"` + alice.ARN + `"}`), want: Allow, wantType: ResourceBased, wantSid: "Trust"},
		{name: "trust does not name the caller", principal: bob, action: "sts:AssumeRole", resource: role, required: true, resPolicy: trust(`{"AWS":"` + alice.ARN + `"}`), identity: []string{assume}, want: ImplicitDeny, wantType: ResourceBased},
		{name: "no trust policy", principal: alice, action: "sts:AssumeRole", resource: role, required: true, identity: []string{assume}, want: ImplicitDeny, wantType: ResourceBased},
		{name: "root needs the trust policy too", principal: root, action: "sts:AssumeRole", resource: role, required: true, resPolicy: trust(`{"Service":"lambda.amazonaws.com"}`), want: ImplicitDeny, wantType: ResourceBased},
		{name: "cross-account trust", principal: otherBob, action: "sts:AssumeRole", resource: role, required: true, resPolicy: trust(`{"AWS":"` + other + `"}`), identity: []string{assume}, want: Allow, wantType: ResourceBased},
		{name: "service trust", principal: Principal{Service: "lambda.amazonaws.com"}, action: "sts:AssumeRole", resource: role, required: true, resPolicy: trust(`{"Service":["lambda.amazonaws.com","events.amazonaws.com"]}`), want: Allow, wantType: ResourceBased},
		{name: "web identity trust", principal: Principal{Federated: "cognito-identity.amazonaws.com"}, action: "sts:AssumeRoleWithWebIdentity", resource: role, required: true,
			context:   map[string][]string{"cognito-identity.amazonaws.com:aud": {"us-east-1:pool"}},
			resPolicy: `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"Federated":"cognito-identity.amazonaws.com"},"Action":"sts:AssumeRoleWithWebIdentity","Condition":{"StringEquals":{"cognito-identity.amazonaws.com:aud":"us-east-1:pool"}}}}`,
			want:      Allow, wantType: ResourceBased},
		{name: "web identity of another provider", principal: Principal{Federated: "accounts.google.com"}, action: "sts:AssumeRoleWithWebIdentity", resource: role, required: true,
			resPolicy: `{"Statement":{"Effect":"Allow","Principal":{"Federated":"cognito-identity.amazonaws.com"},"Action":"sts:AssumeRoleWithWebIdentity"}}`,
			want:      ImplicitDeny, wantType: ResourceBased},
	})
}

func TestEvaluateReportsPolicyName(t *testing.T) {
	a := mustParse(t, "arn:aws:iam::aws:policy/ReadOnly", allowGetOnly)
	d := mustParse(t, "deny-inline", `{"Statement":[{"Effect":"Allow","Action":"s3:List*","Resource":"*"},{"Sid":"NoDelete","Effect":"Deny","Action":"s3:Delete*","Resource":"*"}]}`)
	req := &Request{Principal: alice, Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"}
	r := Evaluate(req, Policies{Identity: []*Policy{d, a}})
	if r != (Result{Decision: Allow, PolicyType: IdentityBased, PolicyName: "arn:aws:iam::aws:policy/ReadOnly", Sid: "Get", Statement: 0}) {
		t.Errorf("allow = %+v", r)
	}
	req.Action = "s3:DeleteObject"
	r = Evaluate(req, Policies{Identity: []*Policy{a, d}})
	if r != (Result{Decision: ExplicitDeny, PolicyType: IdentityBased, PolicyName: "deny-inline", Sid: "NoDelete", Statement: 1}) {
		t.Errorf("deny = %+v", r)
	}
	req.Action = "s3:PutObject"
	r = Evaluate(req, Policies{Identity: []*Policy{a, d}})
	if r != (Result{Decision: ImplicitDeny, PolicyType: IdentityBased, Statement: -1}) {
		t.Errorf("implicit deny = %+v", r)
	}
}

func TestEvaluateContextKeyCase(t *testing.T) {
	p := mustParse(t, "p", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:RequestedRegion":"eu-west-1"}}}}`)
	req := &Request{Principal: alice, Action: "s3:GetObject", Resource: "*", Context: map[string][]string{"AWS:REQUESTEDREGION": {"eu-west-1"}}}
	if !Evaluate(req, Policies{Identity: []*Policy{p}}).Allowed() {
		t.Error("context keys must be case-insensitive")
	}
}

func BenchmarkEvaluate(b *testing.B) {
	id, _ := Parse(carlosPolicy)
	res, _ := Parse(bucketPolicy(`{"AWS":"` + alice.ARN + `"}`))
	req := &Request{Principal: alice, Action: "s3:PutObject", Resource: "arn:aws:s3:::amzn-s3-demo-bucket-carlossalazar/f"}
	ps := Policies{Identity: []*Policy{id}, Resource: res}
	b.ReportAllocs()
	for b.Loop() {
		Evaluate(req, ps)
	}
}
