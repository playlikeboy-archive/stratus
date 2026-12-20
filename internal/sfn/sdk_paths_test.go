package sfn_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
)

// Paths follow the JsonPath syntax: wildcards, recursive descent, slices and
// filters work wherever a path is not a reference path, and such a path
// gives the list of its matches.
func TestSDKRichJSONPaths(t *testing.T) {
	e := newEnv(t)
	def := `{"StartAt":"Pick","States":{
	  "Pick":{"Type":"Pass","InputPath":"$.orders[*].items[*]",
	    "Parameters":{"products.$":"$[*].product","cheap.$":"$[?(@.price < 15)].product","prices.$":"$[*].price","count.$":"States.ArrayLength($[*])"},
	    "Assign":{"prices.$":"$..prices[*]","first.$":"$.products[:1]"},
	    "ResultPath":"$.picked","OutputPath":"$..products","Next":"Send"},
	  "Send":{"Type":"Task","Resource":"` + sendResource + `",
	    "Parameters":{"QueueUrl":"q","MessageBody":{"flat.$":"$[*][*]","prices.$":"$prices[*]"}},
	    "ResultSelector":{"ids.$":"$..MessageId"},"ResultPath":"$.sent","OutputPath":"$.sent","Next":"Each"},
	  "Each":{"Type":"Map","ItemsPath":"$.ids","ItemSelector":{"id.$":"$$.Map.Item.Value","all.$":"$.ids[*]","first.$":"$first[*]"},
	    "ItemProcessor":{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}},"End":true}}}`
	arn := e.create(t, "paths", def)
	out, err := e.client.StartExecution(t.Context(), &awssfn.StartExecutionInput{StateMachineArn: aws.String(arn),
		Input: aws.String(`{"orders":[{"items":[{"product":"pen","price":10},{"product":"ink","price":20}]},{"items":[{"product":"nib","price":5}]}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	done := e.wait(t, aws.ToString(out.ExecutionArn), types.ExecutionStatusSucceeded)
	if got, want := aws.ToString(done.Output), `[{"all":["m-1"],"first":["pen"],"id":"m-1"}]`; got != want {
		t.Errorf("output = %s, want %s", got, want)
	}
	calls := e.calledWith()
	if want := `{"MessageBody":{"flat":["pen","ink","nib"],"prices":[10,20,5]},"QueueUrl":"q"}`; len(calls) != 1 || calls[0] != want {
		t.Errorf("task parameters = %v, want %s", calls, want)
	}
	for _, ev := range e.history(t, aws.ToString(out.ExecutionArn)) {
		if d := ev.StateExitedEventDetails; d != nil && aws.ToString(d.Name) == "Pick" {
			if got := d.AssignedVariables["prices"]; got != `[10,20,5]` {
				t.Errorf("assigned prices = %s", got)
			}
			if got, want := aws.ToString(d.Output), `[["pen","ink","nib"]]`; got != want {
				t.Errorf("Pick output = %s, want %s", got, want)
			}
		}
	}
}

// A reference path identifies a single node: ResultPath, ItemsPath, a Choice
// Variable and the ...Path fields take no wildcard, .., slice or filter.
func TestSDKReferencePathsStayRestricted(t *testing.T) {
	e := newEnv(t)
	pass := `"P":{"Type":"Pass","End":true}`
	for name, def := range map[string]string{
		"ResultPath":  `{"StartAt":"A","States":{"A":{"Type":"Pass","ResultPath":"$.a[*]","End":true}}}`,
		"ItemsPath":   `{"StartAt":"A","States":{"A":{"Type":"Map","ItemsPath":"$..items","ItemProcessor":{"StartAt":"P","States":{` + pass + `}},"End":true}}}`,
		"Variable":    `{"StartAt":"A","States":{"A":{"Type":"Choice","Choices":[{"Variable":"$.a[?(@.b)]","IsPresent":true,"Next":"P"}]},` + pass + `}}`,
		"operandPath": `{"StartAt":"A","States":{"A":{"Type":"Choice","Choices":[{"Variable":"$.a","NumericEqualsPath":"$.b[0:1]","Next":"P"}]},` + pass + `}}`,
		"SecondsPath": `{"StartAt":"A","States":{"A":{"Type":"Wait","SecondsPath":"$.a.*","End":true}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := e.client.CreateStateMachine(t.Context(), &awssfn.CreateStateMachineInput{
				Name: aws.String("ref-" + name), Definition: aws.String(def), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
			})
			var invalid *types.InvalidDefinition
			if !errors.As(err, &invalid) || !strings.Contains(invalid.ErrorMessage(), "reference path") {
				t.Errorf("error = %v, want InvalidDefinition about a reference path", err)
			}
		})
	}
}
