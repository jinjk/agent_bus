package natsx

import "testing"

func TestConsumerNamesSeparateProjectAndMember(t *testing.T) {
	role, direct := ConsumerNames("A-B", "C", "C")
	otherRole, otherDirect := ConsumerNames("A", "B-C", "B-C")
	if role == otherRole || direct == otherDirect {
		t.Fatal("different project memberships share a consumer")
	}
	demoRole, demoDirect := ConsumerNames("PROJECT-001", "planner", "planner-1")
	if demoRole != "role-PROJECT-001-planner" || demoDirect != "agent-PROJECT-001-planner-1" {
		t.Fatal("demo consumer names must match the preconfigured ACLs")
	}
}
