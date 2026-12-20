package iampolicy

import (
	"errors"
	"net/url"
	"strings"
	"testing"
)

func mustParse(t *testing.T, name, document string) *Policy {
	t.Helper()
	p, err := Parse(document)
	if err != nil {
		t.Fatalf("Parse(%s): %v", document, err)
	}
	p.Name = name
	return p
}

func TestParseAccepts(t *testing.T) {
	cases := []struct {
		name       string
		doc        string
		statements int
	}{
		{"statement object", `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"*"}}`, 1},
		{"statement list", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:Get*","s3:List*"],"Resource":["*"]},{"Sid":"D","Effect":"Deny","NotAction":"s3:*","NotResource":"arn:aws:s3:::b"}]}`, 2},
		// internal/iam's stand-in for AWS managed policies.
		{"empty statement list", `{"Version":"2012-10-17","Statement":[]}`, 0},
		{"no version", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*"}}`, 1},
		{"version 2008", `{"Version":"2008-10-17","Id":"x","Statement":{"Effect":"Allow","Action":"*","Resource":"*"}}`, 1},
		{"trust policy without Resource", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":["lambda.amazonaws.com","events.amazonaws.com"]},"Action":"sts:AssumeRole"}]}`, 1},
		{"principal forms", `{"Statement":{"Effect":"Allow","Principal":{"AWS":["123456789012","arn:aws:iam::123456789012:root","arn:aws:iam::123456789012:user/a","arn:aws:sts::123456789012:assumed-role/R/s"],"Federated":"cognito-identity.amazonaws.com","CanonicalUser":"79a59df9"},"Action":"*"}}`, 1},
		{"principal star", `{"Statement":{"Effect":"Deny","Principal":"*","Action":"*","Resource":"*"}}`, 1},
		{"not principal", `{"Statement":{"Effect":"Deny","NotPrincipal":{"AWS":"123456789012"},"Action":"*","Resource":"*"}}`, 1},
		{"condition types", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{
			"NumericLessThanEquals":{"s3:max-keys":10},
			"Bool":{"aws:SecureTransport":true},
			"DateGreaterThan":{"aws:CurrentTime":"2020-01-01T00:00:00Z"},
			"ForAllValues:StringEquals":{"aws:TagKeys":["a","b"]},
			"ForAnyValue:StringLikeIfExists":{"aws:TagKeys":"a*"},
			"IpAddress":{"aws:SourceIp":["203.0.113.0/24","2001:DB8:1234:5678::/64","10.0.0.1"]},
			"BinaryEquals":{"k":"QmluYXJ5VmFsdWVJbkJhc2U2NA=="},
			"Null":{"aws:TokenIssueTime":"false"},
			"stringequals":{"k":"v"}}}}`, 1},
		{"white space", " \n{ \"Statement\" : [ { \"Effect\" : \"Allow\" , \"Action\" : \"*\" } ] } ", 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p, err := Parse(c.doc)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if p.Statements() != c.statements {
				t.Errorf("statements = %d, want %d", p.Statements(), c.statements)
			}
		})
	}
}

func TestParseURLEncoded(t *testing.T) {
	doc := `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:Get*","Resource":"arn:aws:s3:::b/a+b c"}}`
	// As internal/iam encodes documents on the wire.
	encoded := strings.ReplaceAll(url.QueryEscape(doc), "+", "%20")
	p, err := Parse(encoded)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if p.Version != Version2012 || p.Statements() != 1 {
		t.Fatalf("parsed %+v", p)
	}
	decoded, err := DecodeDocument(encoded)
	if err != nil || decoded != doc {
		t.Errorf("DecodeDocument = %q, %v", decoded, err)
	}
	req := &Request{Principal: Principal{ARN: "arn:aws:iam::111122223333:user/a"}, Action: "s3:GetObject", Resource: "arn:aws:s3:::b/a+b c"}
	if r := Evaluate(req, Policies{Identity: []*Policy{p}}); !r.Allowed() {
		t.Errorf("Evaluate = %v", r)
	}
}

func TestParseRejects(t *testing.T) {
	cases := []struct {
		name, doc, wantErr string
	}{
		{"empty", ``, "JSON object"},
		{"not JSON", `{"Statement":`, "policy document"},
		{"array", `[]`, "JSON object"},
		{"no statement", `{"Version":"2012-10-17"}`, "needs a Statement"},
		{"unknown version", `{"Version":"2020-01-01","Statement":[]}`, "Version"},
		{"unknown element", `{"Statement":[],"Foo":1}`, "unknown element"},
		{"statement string", `{"Statement":"x"}`, "object or a list"},
		{"statement item not object", `{"Statement":["x"]}`, "JSON object"},
		{"missing effect", `{"Statement":{"Action":"*","Resource":"*"}}`, "Effect"},
		{"bad effect", `{"Statement":{"Effect":"allow","Action":"*","Resource":"*"}}`, "Effect"},
		{"no action", `{"Statement":{"Effect":"Allow","Resource":"*"}}`, "Action"},
		{"action and not action", `{"Statement":{"Effect":"Allow","Action":"*","NotAction":"s3:*","Resource":"*"}}`, "Action"},
		{"resource and not resource", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","NotResource":"*"}}`, "NotResource"},
		{"principal and not principal", `{"Statement":{"Effect":"Deny","Action":"*","Principal":"*","NotPrincipal":"*"}}`, "NotPrincipal"},
		{"not principal with allow", `{"Statement":{"Effect":"Allow","Action":"*","NotPrincipal":{"AWS":"123456789012"}}}`, "Deny"},
		{"principal string", `{"Statement":{"Effect":"Allow","Action":"*","Principal":"123456789012"}}`, "Principal"},
		{"unknown principal type", `{"Statement":{"Effect":"Allow","Action":"*","Principal":{"Group":"x"}}}`, "principal type"},
		{"unknown statement element", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Foo":"x"}}`, "unknown statement element"},
		{"empty action list", `{"Statement":{"Effect":"Allow","Action":[],"Resource":"*"}}`, "empty"},
		{"empty action", `{"Statement":{"Effect":"Allow","Action":"","Resource":"*"}}`, "empty"},
		{"action number", `{"Statement":{"Effect":"Allow","Action":5,"Resource":"*"}}`, "string"},
		{"unknown operator", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringMatches":{"k":"v"}}}}`, "unknown condition operator"},
		{"bad qualifier", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"ForSomeValues:StringEquals":{"k":"v"}}}}`, "unknown condition operator"},
		{"null if exists", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"NullIfExists":{"k":"true"}}}}`, "invalid condition operator"},
		{"bad number", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"NumericEquals":{"k":"ten"}}}}`, "invalid number"},
		{"bad date", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"DateLessThan":{"k":"tomorrow"}}}}`, "invalid date"},
		{"bad bool", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"Bool":{"k":"yes"}}}}`, "invalid boolean"},
		{"bad ip", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"IpAddress":{"k":"10.0.0.0/33"}}}}`, "invalid IP"},
		{"bad base64", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"BinaryEquals":{"k":"!!"}}}}`, "base64"},
		{"condition value object", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{"k":{"a":"b"}}}}}`, "condition value"},
		{"condition block not object", `{"Statement":{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":"v"}}}`, "JSON object"},
		{"bad url encoding", `%7B%ZZ`, "URL-encoded"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(c.doc)
			if err == nil {
				t.Fatalf("Parse succeeded")
			}
			if !errors.Is(err, ErrMalformed) {
				t.Errorf("error %v does not wrap ErrMalformed", err)
			}
			if !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("error %q does not mention %q", err, c.wantErr)
			}
		})
	}
}
