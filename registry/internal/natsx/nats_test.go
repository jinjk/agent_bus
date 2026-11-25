package natsx

import "testing"

func TestConsumerNamesSeparateProjectAndMember(t *testing.T) {
	role, direct := ConsumerNames("A-B", "M", "C", "C")
	otherRole, otherDirect := ConsumerNames("A", "B-C", "M", "B-C")
	if role == otherRole || direct == otherDirect {
		t.Fatal("different project memberships share a consumer")
	}
	demoRole, demoDirect := ConsumerNames("PROJECT-001", "default", "planner", "planner-1")
	if demoRole != "role-11-PROJECT-001-7-default-7-planner-" || demoDirect != "agent-PROJECT-001-planner-1" {
		t.Fatal("demo consumer names do not match the module-role and direct ACLs")
	}
	if got := ModuleRoleSubject("proj1", "billing", "planner"); got != "proj1.billing.planner" {
		t.Fatalf("unexpected module-role subject: %s", got)
	}
	if got := ModuleRoleSubject("bad.project", "billing", "planner"); got != "" {
		t.Fatalf("invalid project token produced subject %q", got)
	}
}
