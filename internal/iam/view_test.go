package iam_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"

	"github.com/stratus-emulator/stratus/internal/iam"
)

func TestViews(t *testing.T) {
	e := newEnv(t)
	if err := e.svc.EnsurePolicy(iam.PolicySpec{Name: "read-orders", Document: readOrders, Tags: map[string]string{"team": "a"}}); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.EnsureRole(iam.RoleSpec{Name: "worker", Description: "runs jobs", AssumeRolePolicy: trust,
		Policies: map[string]string{"logs": readOrders}, ManagedPolicies: []string{"read-orders", "arn:aws:iam::aws:policy/ReadOnlyAccess"}}); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.EnsureGroup(iam.GroupSpec{Name: "devs", ManagedPolicies: []string{"read-orders"}}); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.EnsureUser(iam.UserSpec{Name: "ci", Groups: []string{"devs"}, Tags: map[string]string{"k": "v"}}); err != nil {
		t.Fatal(err)
	}
	key, err := e.client.CreateAccessKey(t.Context(), &awsiam.CreateAccessKeyInput{UserName: aws.String("ci")})
	if err != nil {
		t.Fatal(err)
	}

	roles := e.svc.Entities(iam.EntityRole)
	if len(roles) != 1 || roles[0].Name != "worker" || roles[0].Trust != trust || roles[0].Description != "runs jobs" {
		t.Fatalf("roles: %+v", roles)
	}
	r := roles[0]
	if len(r.Attached) != 2 || r.Attached[0].Name != "read-orders" || !r.Attached[1].AWSManaged {
		t.Errorf("attached: %+v", r.Attached)
	}
	if len(r.Inline) != 1 || r.Inline[0].Name != "logs" || r.Inline[0].Document != readOrders {
		t.Errorf("inline: %+v", r.Inline)
	}

	u, ok := e.svc.Entity(iam.EntityUser, "CI")
	if !ok || u.Name != "ci" || len(u.Groups) != 1 || u.Groups[0] != "devs" || u.Tags["k"] != "v" {
		t.Fatalf("user: %+v %v", u, ok)
	}
	if len(u.AccessKeys) != 1 || u.AccessKeys[0].ID != *key.AccessKey.AccessKeyId || u.AccessKeys[0].Status != "Active" {
		t.Errorf("access keys: %+v", u.AccessKeys)
	}
	g, ok := e.svc.Entity(iam.EntityGroup, "devs")
	if !ok || len(g.Members) != 1 || g.Members[0] != "ci" || len(g.Attached) != 1 {
		t.Errorf("group: %+v %v", g, ok)
	}
	if _, ok := e.svc.Entity(iam.EntityRole, "nobody"); ok {
		t.Error("Entity found a missing role")
	}

	policies := e.svc.ManagedPolicies()
	if len(policies) != 2 {
		t.Fatalf("policies: %+v", policies)
	}
	var arn string
	for _, p := range policies {
		if p.Name == "read-orders" {
			arn = p.ARN
		}
	}
	p, ok := e.svc.ManagedPolicy(arn)
	if !ok || p.AWSManaged || p.Document != readOrders || p.Tags["team"] != "a" || p.DefaultVersion != "v1" {
		t.Fatalf("policy: %+v %v", p, ok)
	}
	if len(p.AttachedTo) != 2 || p.AttachedTo[0] != (iam.EntityRef{Kind: iam.EntityGroup, Name: "devs"}) ||
		p.AttachedTo[1] != (iam.EntityRef{Kind: iam.EntityRole, Name: "worker"}) {
		t.Errorf("attached to: %+v", p.AttachedTo)
	}
	if len(p.Versions) != 1 || !p.Versions[0].Default {
		t.Errorf("versions: %+v", p.Versions)
	}
	if _, ok := e.svc.ManagedPolicy("arn:aws:iam::aws:policy/Nothing"); ok {
		t.Error("ManagedPolicy found a missing policy")
	}
}
