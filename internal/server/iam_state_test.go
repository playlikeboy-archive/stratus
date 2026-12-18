package server

import (
	"testing"
)

const iamStateManifest = `
iam:
  roles:
    - name: worker
      assumeRolePolicy: {Statement: [{Effect: Allow, Principal: {Service: lambda.amazonaws.com}, Action: "sts:AssumeRole"}]}
`

func TestIAMIsKeptAcrossARestart(t *testing.T) {
	dir := t.TempDir()
	first := newStateServer(t, dir, iamStateManifest)
	before, ok := first.targets.IAM.Role("arn:aws:iam::000000000000:role/worker")
	if !ok {
		t.Fatal("the manifest's role does not exist")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second := newStateServer(t, dir, iamStateManifest)
	defer func() { _ = second.Close() }()
	after, ok := second.targets.IAM.Role("arn:aws:iam::000000000000:role/worker")
	if !ok || after.ID != before.ID {
		t.Fatalf("after a restart the role is %+v, %v; want the id %s kept", after, ok, before.ID)
	}

	if err := second.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	reset, ok := second.targets.IAM.Role("arn:aws:iam::000000000000:role/worker")
	if !ok || reset.ID == before.ID {
		t.Fatalf("after a reset the role is %+v, %v; want it created anew", reset, ok)
	}
}
