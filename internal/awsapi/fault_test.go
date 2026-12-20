package awsapi

import (
	"net/http"
	"testing"
)

func TestResourceMatches(t *testing.T) {
	for _, tc := range []struct {
		want, arn string
		match     bool
	}{
		{"arn:aws:dynamodb:eu-central-1:000000000000:table/orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"table/orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders/index/by-status", true},
		{"by-status", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders/index/by-status", true},
		{"order", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"table", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"arn:aws:dynamodb:*:table/ord*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"arn:aws:dynamodb:*:table/x*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"*", "anything", true},
		{"jobs", "arn:aws:sqs:eu-central-1:000000000000:jobs", true},
		{"files", "arn:aws:s3:::files", true},
		{"files", "arn:aws:s3:::files/a/b.txt", true},
		{"a", "arn:aws:s3:::files/a/b.txt", false},
		{"files/a/b.txt", "arn:aws:s3:::files/a/b.txt", true},
		{"resize", "arn:aws:lambda:eu-central-1:000000000000:function:resize:3", true},
		{"/app/db/url", "arn:aws:ssm:eu-central-1:000000000000:parameter/app/db/url", true},
		{"db-password", "arn:aws:secretsmanager:eu-central-1:000000000000:secret:db-password-AbCdEf", true},
		{"arn:aws:sqs:eu-central-1:000000000000:other", "arn:aws:sqs:eu-central-1:000000000000:jobs", false},
	} {
		if got := ResourceMatches(tc.want, tc.arn); got != tc.match {
			t.Errorf("ResourceMatches(%q, %q) = %v, want %v", tc.want, tc.arn, got, tc.match)
		}
	}
}

func TestFaultError(t *testing.T) {
	defaults := FaultErrors{
		FaultThrottling: {Status: 429, Code: "TooManyRequestsException", Message: "slow down"},
	}
	for _, tc := range []struct {
		fault Fault
		want  *Error
	}{
		{Fault{Kind: FaultThrottling}, &Error{Status: 429, Code: "TooManyRequestsException", Message: "slow down"}},
		{Fault{Kind: FaultThrottling, Message: "m"}, &Error{Status: 429, Code: "TooManyRequestsException", Message: "m"}},
		{Fault{Kind: FaultThrottling, Code: "Other"}, &Error{Status: 429, Code: "Other", Message: "stratus: injected fault"}},
		{Fault{Kind: FaultError, Code: "Custom", Status: http.StatusConflict, Message: "m"}, &Error{Status: 409, Code: "Custom", Message: "m"}},
		{Fault{Kind: FaultError, Code: "Custom"}, &Error{Status: 400, Code: "Custom", Message: "stratus: injected fault"}},
		{Fault{Kind: FaultInternalError}, nil},
	} {
		got := tc.fault.Error(defaults)
		if (got == nil) != (tc.want == nil) || got != nil && *got != *tc.want {
			t.Errorf("%+v: got %+v, want %+v", tc.fault, got, tc.want)
		}
	}
}
