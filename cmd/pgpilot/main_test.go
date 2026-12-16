package main

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
)

func TestVersionString(t *testing.T) {
	oldVersion, oldCommit := version, commit
	t.Cleanup(func() { version, commit = oldVersion, oldCommit })

	version, commit = "1.2.3", "abc1234"
	want := fmt.Sprintf("pgpilot 1.2.3 (commit abc1234, %s %s/%s)",
		runtime.Version(), runtime.GOOS, runtime.GOARCH)
	if got := versionString(); got != want {
		t.Fatalf("versionString() = %q, want %q", got, want)
	}

	// Unset ldflags still produce something readable.
	version, commit = "", ""
	got := versionString()
	if !strings.HasPrefix(got, "pgpilot dev (commit ") || strings.Contains(got, "commit ,") {
		t.Fatalf("versionString() with no ldflags = %q", got)
	}
}

func TestRunVersionFlag(t *testing.T) {
	if err := run([]string{"-version"}); err != nil {
		t.Fatalf("run(-version) = %v, want nil", err)
	}
}
