package main_test

import (
	"os/exec"
	"strings"
	"testing"
	"time"
)

// run executes a client command against the cluster and returns its output.
func run(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command(binary(t), args...).CombinedOutput()
	if err != nil {
		t.Fatalf("bigtable %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

func TestCommandLineAgainstALocalCluster(t *testing.T) {
	p := start(t, "local", "-data", t.TempDir(), "-servers", "2")
	lock := p.addr
	eventually(t, 30*time.Second, "the table to be created", func() bool {
		out, err := exec.Command(binary(t), "create-table", "-lock", lock, "-table", "users",
			"-family", "info:3", "-family", "stats", "-split", "m").CombinedOutput()
		_ = out
		return err == nil
	})
	run(t, "set", "-lock", lock, "-table", "users", "-row", "alice", "-col", "info:email", "-value", "a@example.com")
	run(t, "set", "-lock", lock, "-table", "users", "-row", "zed", "-col", "info:email", "-value", "z@example.com")
	run(t, "set", "-lock", lock, "-table", "users", "-row", "alice", "-col", "info:email", "-value", "alice@example.org")

	got := run(t, "get", "-lock", lock, "-table", "users", "-row", "alice")
	if !strings.Contains(got, `info:email`) || !strings.Contains(got, `"alice@example.org"`) || strings.Contains(got, "a@example.com") {
		t.Errorf("get: %q", got)
	}
	got = run(t, "get", "-lock", lock, "-table", "users", "-row", "alice", "-versions", "-1")
	if strings.Count(got, "\n") != 2 {
		t.Errorf("all versions: %q", got)
	}
	got = run(t, "scan", "-lock", lock, "-table", "users")
	if strings.Index(got, "alice") < 0 || strings.Index(got, "zed") < strings.Index(got, "alice") {
		t.Errorf("scan across the split: %q", got)
	}
	if got = run(t, "scan", "-lock", lock, "-table", "users", "-limit", "1"); strings.Contains(got, "zed") {
		t.Errorf("scan -limit 1: %q", got)
	}
	run(t, "incr", "-lock", lock, "-table", "users", "-row", "alice", "-col", "stats:visits", "-delta", "2")
	if got = strings.TrimSpace(run(t, "incr", "-lock", lock, "-table", "users", "-row", "alice", "-col", "stats:visits", "-delta", "3")); got != "5" {
		t.Errorf("incr: %q", got)
	}
	run(t, "delete", "-lock", lock, "-table", "users", "-row", "alice", "-col", "info:email")
	if got = run(t, "get", "-lock", lock, "-table", "users", "-row", "alice", "-col", "info:email"); strings.TrimSpace(got) != "" {
		t.Errorf("after delete: %q", got)
	}
	run(t, "delete", "-lock", lock, "-table", "users", "-row", "zed")
	if got = run(t, "scan", "-lock", lock, "-table", "users", "-col", "info:*"); strings.Contains(got, "zed") {
		t.Errorf("row delete: %q", got)
	}
}
