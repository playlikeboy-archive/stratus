package main

import (
	"flag"
	"testing"

	"github.com/stratus-emulator/stratus/internal/server"
)

// -enforce-iam stands alone or takes a mode.
func TestEnforceIAMFlag(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want server.IAMMode
	}{
		{nil, server.IAMOff},
		{[]string{"-enforce-iam"}, server.IAMEnforce},
		{[]string{"-enforce-iam=true"}, server.IAMEnforce},
		{[]string{"-enforce-iam=enforce"}, server.IAMEnforce},
		{[]string{"-enforce-iam=log"}, server.IAMLog},
		{[]string{"-enforce-iam=false"}, server.IAMOff},
		{[]string{"-enforce-iam", "-listen", ":1"}, server.IAMEnforce},
	} {
		flags := flag.NewFlagSet("stratus", flag.ContinueOnError)
		var iam iamFlag
		flags.Var(&iam, "enforce-iam", "")
		flags.String("listen", "", "")
		if err := flags.Parse(tc.args); err != nil || iam.mode != tc.want {
			t.Errorf("%v: mode %v, %v; want %v", tc.args, iam.mode, err, tc.want)
		}
	}
	flags := flag.NewFlagSet("stratus", flag.ContinueOnError)
	flags.SetOutput(discard{})
	var iam iamFlag
	flags.Var(&iam, "enforce-iam", "")
	if err := flags.Parse([]string{"-enforce-iam=sometimes"}); err == nil {
		t.Error("-enforce-iam=sometimes was accepted")
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
