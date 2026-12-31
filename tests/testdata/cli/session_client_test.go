package cli

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDashboardPreservesFileAtControlSocketPath(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, "control")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "node.sock")
	if err := os.WriteFile(path, []byte("keep me"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := attachToBackgroundNode(root, false); err == nil {
		t.Fatal("expected occupied socket error")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "keep me" {
		t.Fatalf("control path was modified: %q, %v", data, err)
	}
}
