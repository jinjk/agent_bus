package api

import "testing"

func TestTaskScopedKeyUsesOpaqueStorageID(t *testing.T) {
	const storageID = "0123456789abcdef0123456789abcdef"
	main, err := taskScopedKey("proj1", "billing", "planner", "worker-1", "TASK-1", storageID, "result.md")
	if err != nil {
		t.Fatal(err)
	}
	if want := "proj1/billing/planner/worker-1/TASK-1/documents/" + storageID + ".md"; main != want {
		t.Fatalf("main object key = %q, want %q", main, want)
	}
	attachment, err := taskScopedKey("proj1", "billing", "planner", "worker-1", "TASK-1", storageID, "files/plan.md")
	if err != nil {
		t.Fatal(err)
	}
	if want := "proj1/billing/planner/worker-1/TASK-1/documents/" + storageID + ".files/plan.md"; attachment != want {
		t.Fatalf("attachment key = %q, want %q", attachment, want)
	}
}

func TestRevisionKeyPreservesLegacyReadsAndTaskScopedPaths(t *testing.T) {
	legacy := M{
		"storage_layout": "legacy",
		"project_id":     "proj1",
		"document_id":    "M1",
		"revision":       "R1",
	}
	got, err := revisionKey("bucket", legacy, "result.md")
	if err != nil {
		t.Fatal(err)
	}
	if want := "proj1/documents/M1/R1/result.md"; got != want {
		t.Fatalf("legacy key = %q, want %q", got, want)
	}

	taskScoped := M{
		"storage_layout": "task-scoped",
		"storage_uri":    "s3://bucket/proj1/billing/planner/worker-1/TASK-1/documents/0123456789abcdef0123456789abcdef.md",
	}
	got, err = revisionKey("bucket", taskScoped, "files/plan.md")
	if err != nil {
		t.Fatal(err)
	}
	if want := "proj1/billing/planner/worker-1/TASK-1/documents/0123456789abcdef0123456789abcdef.files/plan.md"; got != want {
		t.Fatalf("task-scoped key = %q, want %q", got, want)
	}
}
