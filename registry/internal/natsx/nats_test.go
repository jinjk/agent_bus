package natsx

import "testing"

const (
	testProject = "project-11111111-1111-4111-8111-111111111111"
	testModule  = "module-22222222-2222-4222-8222-222222222222"
	testRole    = "role-33333333-3333-4333-8333-333333333333"
	testWorker  = "worker-44444444-4444-4444-8444-444444444444"
	testTask    = "task-55555555-5555-4555-8555-555555555555"
)

func TestRoleAndTaskQueueSubjects(t *testing.T) {
	wantRole := "c-" + testProject + "." + testModule + "." + testRole
	if got := RoleQueueSubject(testProject, testModule, testRole); got != wantRole {
		t.Fatalf("RoleQueueSubject = %q, want %q", got, wantRole)
	}
	if got := RoleQueueSubject("PROJECT-001", testModule, testRole); got != "" {
		t.Fatalf("legacy project ID should be rejected, got %q", got)
	}
	wantTask := "t-" + testTask
	if got := TaskQueueSubject(testTask); got != wantTask {
		t.Fatalf("TaskQueueSubject = %q, want %q", got, wantTask)
	}
	if got := TaskQueueSubject("TASK-1"); got != "" {
		t.Fatalf("legacy task ID should be rejected, got %q", got)
	}
}

func TestACLAllowsRoleAndTaskQueues(t *testing.T) {
	acl, err := ACL(testProject, testModule, testRole, testWorker)
	if err != nil {
		t.Fatalf("ACL failed: %v", err)
	}
	if acl["publish"] == nil || acl["subscribe"] == nil {
		t.Fatalf("unexpected ACL shape: %#v", acl)
	}
	if _, err := ACL("bad", testModule, testRole, testWorker); err == nil {
		t.Fatal("expected invalid project ID to fail ACL")
	}
}

func TestWireSubject(t *testing.T) {
	for address, want := range map[string]string{
		RoleQueueSubject(testProject, testModule, testRole): "c." + testProject + "." + testModule + "." + testRole,
		TaskQueueSubject(testTask):                          "t." + testTask,
		"t-*":                                               "", "$JS.ACK.fake": "", "": "",
	} {
		if got := WireSubject(address); got != want {
			t.Errorf("%q mapped to %q, want %q", address, got, want)
		}
	}
}
