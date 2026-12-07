package api

import "testing"

func TestTaskMdFileKeyUsesReadableNamesAndSeq(t *testing.T) {
	const taskID = "task-55555555-5555-4555-8555-555555555555"
	parentDir, fileName, objectKey, err := taskMdFileKey("billing-platform", "invoicing", "planner", taskID, 1000000)
	if err != nil {
		t.Fatal(err)
	}
	if want := "billing-platform/invoicing/planner/" + taskID; parentDir != want {
		t.Fatalf("parentDir = %q, want %q", parentDir, want)
	}
	if want := taskID + "_1000000.md"; fileName != want {
		t.Fatalf("fileName = %q, want %q", fileName, want)
	}
	if want := "billing-platform/invoicing/planner/" + taskID + "/" + taskID + "_1000000.md"; objectKey != want {
		t.Fatalf("objectKey = %q, want %q", objectKey, want)
	}
}

func TestTaskMdFileKeyRejectsInvalidInputs(t *testing.T) {
	const taskID = "task-55555555-5555-4555-8555-555555555555"
	if _, _, _, err := taskMdFileKey("billing-platform", "invoicing", "planner", taskID, 999999); err == nil {
		t.Fatal("expected seq < 1000000 to fail")
	}
	if _, _, _, err := taskMdFileKey("billing-platform", "invoicing", "planner", "TASK-1", 1000000); err == nil {
		t.Fatal("expected legacy TASK-1 to fail")
	}
	if _, _, _, err := taskMdFileKey("../escape", "invoicing", "planner", taskID, 1000000); err == nil {
		t.Fatal("expected path traversal segment to fail")
	}
}
