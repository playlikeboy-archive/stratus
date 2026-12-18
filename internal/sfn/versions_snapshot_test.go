package sfn

import (
	"testing"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// within polls cond for up to 30 seconds of real time.
func within(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

const failNew = `{"StartAt": "X", "States": {"X": {"Type": "Fail", "Error": "New"}}}`

func TestVersionsAndAliasesSurviveARestore(t *testing.T) {
	f := newFixture(t)
	if err := f.svc.CreateStateMachine("m", waitThenPass); err != nil {
		t.Fatal(err)
	}
	machineARN := f.svc.StateMachineARN("m")
	if _, err := f.svc.publishVersion(machineARN, "", "waits"); err != nil {
		t.Fatal(err)
	}
	updated, _, err := f.svc.updateMachine(machineARN, failNew, "", true, "fails")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.createAlias("live", "the live one", []routeInput{{StateMachineVersionArn: machineARN + ":1", Weight: 100}}); err != nil {
		t.Fatal(err)
	}
	running, err := f.svc.StartExecution(machineARN+":live", "from-alias", `{"n":1}`)
	if err != nil {
		t.Fatal(err)
	}
	within(t, "the wait", func() bool { return hasEvent(f.view(t, running), "WaitStateEntered") })

	data, err := f.svc.Snapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	f.svc.Reset()
	next := New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, f.clk)
	next.RegisterIntegration(sendResource, f.rec.fn)
	t.Cleanup(next.Reset)
	if err := next.Restore(data, nil); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	versions, err := next.listVersions(machineARN)
	if err != nil || len(versions) != 2 || versions[0].arn != machineARN+":2" {
		t.Fatalf("versions after Restore = %+v, %v", versions, err)
	}
	v1, err := next.describeTarget(machineARN + ":1")
	if err != nil || v1.definition != waitThenPass || v1.description != "waits" {
		t.Errorf("version 1 after Restore = %+v, %v", v1, err)
	}
	latest, err := next.describeTarget(machineARN)
	if err != nil || latest.revision != updated.revision || latest.revision == "" {
		t.Errorf("revision after Restore = %q, want %q (%v)", latest.revision, updated.revision, err)
	}
	a, err := next.describeAlias(machineARN + ":live")
	if err != nil || a.description != "the live one" || len(a.routes) != 1 || a.routes[0] != (route{version: 1, weight: 100}) {
		t.Errorf("alias after Restore = %+v, %v", a, err)
	}

	// The restored execution goes on with version 1's definition, not the
	// latest one, which fails.
	g := &fixture{svc: next, clk: f.clk, rec: f.rec}
	g.advance(10 * time.Second)
	within(t, "the restored execution", func() bool { return g.view(t, running).status != statusRunning })
	if v := g.view(t, running); v.status != statusSucceeded || v.versionARN != machineARN+":1" || v.aliasARN != machineARN+":live" {
		t.Errorf("restored execution = %s, version %q, alias %q", v.status, v.versionARN, v.aliasARN)
	}

	// Version numbers go on from the restored ones.
	if _, _, err := next.updateMachine(machineARN, `{"StartAt": "S", "States": {"S": {"Type": "Succeed"}}}`, "", false, ""); err != nil {
		t.Fatal(err)
	}
	v3, err := next.publishVersion(machineARN, "", "")
	if err != nil || v3.version != 3 {
		t.Errorf("the next version after Restore = %+v, %v; want 3", v3, err)
	}

	// A machine left out of the snapshot leaves its versions and aliases out.
	filtered, err := next.Snapshot(func(name string) bool { return name != "m" })
	if err != nil {
		t.Fatal(err)
	}
	third := New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, f.clk)
	t.Cleanup(third.Reset)
	if err := third.Restore(filtered, nil); err != nil {
		t.Fatal(err)
	}
	if len(third.lineages) != 0 {
		t.Errorf("lineages restored for a machine left out: %v", third.lineages)
	}
}

func TestResetDropsVersionsAndAliases(t *testing.T) {
	f := newFixture(t)
	if err := f.svc.CreateStateMachine("m", waitThenPass); err != nil {
		t.Fatal(err)
	}
	machineARN := f.svc.StateMachineARN("m")
	if _, err := f.svc.publishVersion(machineARN, "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.createAlias("live", "", []routeInput{{StateMachineVersionArn: machineARN + ":1", Weight: 100}}); err != nil {
		t.Fatal(err)
	}
	f.svc.Reset()
	if err := f.svc.CreateStateMachine("m", waitThenPass); err != nil {
		t.Fatal(err)
	}
	if versions, err := f.svc.listVersions(machineARN); err != nil || len(versions) != 0 {
		t.Errorf("versions after Reset = %v, %v", versions, err)
	}
	if aliases, err := f.svc.listAliases(machineARN); err != nil || len(aliases) != 0 {
		t.Errorf("aliases after Reset = %v, %v", aliases, err)
	}
	if v, err := f.svc.publishVersion(machineARN, "INITIAL", ""); err != nil || v.version != 1 {
		t.Errorf("the first version after Reset = %+v, %v", v, err)
	}
}
