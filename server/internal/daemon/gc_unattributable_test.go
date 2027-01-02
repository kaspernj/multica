package daemon

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/multica-ai/multica/server/internal/daemon/execenv"
)

// STOE-2366 measured lane dirs stuck in the no-meta branch forever: no owner
// marker, no GC meta, no task-root record, so the ownership gate skipped them
// on every cycle. These tests cover the two attributions that replaced the
// permanent skip — the stable task-root index and evidence (workspace-dir
// shape, lock liveness, subtree idle) — plus the bounded repo-maintenance
// deferral.

const (
	unattributableWorkspaceID = "11111111-2222-4333-8444-555555555555"
	unattributableTaskID      = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	unattributableAged        = 31 * 24 * time.Hour // GCOrphanTTL is 30d in newGCTestDaemon
)

// createUnattributableTaskDir creates a task dir with no owner marker, no GC
// meta and no task-root record — the state STOE-2366 measured — and sets every
// mtime under it to `age` ago so the subtree-idle gate sees the whole
// directory as idle. Age the contents first and the directory itself last:
// writing a file inside a directory moves the directory's mtime.
func createUnattributableTaskDir(t *testing.T, root, wsDirName, taskDirName string, age time.Duration) string {
	t.Helper()
	taskDir := filepath.Join(root, wsDirName, taskDirName)
	inner := filepath.Join(taskDir, "workdir", "file.txt")
	if err := os.MkdirAll(filepath.Dir(inner), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, inner, 64)
	old := time.Now().Add(-age)
	for _, path := range []string{inner, filepath.Join(taskDir, "workdir"), taskDir} {
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	return taskDir
}

func TestRunGC_ReclaimsUnattributableTaskDirOnEvidence(t *testing.T) {
	t.Parallel()

	d := newGCTestDaemon(t, http.NewServeMux())
	wsDir := filepath.Join(d.cfg.WorkspacesRoot, unattributableWorkspaceID)
	taskDir := createUnattributableTaskDir(t, d.cfg.WorkspacesRoot, unattributableWorkspaceID, "stoe-1-abcdef012345-workdir", unattributableAged)

	d.runGC(t.Context())

	if _, err := os.Stat(taskDir); !os.IsNotExist(err) {
		t.Fatalf("unattributable task dir was not reclaimed: stat err = %v", err)
	}
	// The workspace dir held only this task dir, so it goes with it.
	if _, err := os.Stat(wsDir); !os.IsNotExist(err) {
		t.Fatalf("empty workspace dir was not removed: stat err = %v", err)
	}
}

func TestRunGC_KeepsUnattributableTaskDirWithRecentSubtreeWrite(t *testing.T) {
	t.Parallel()

	d := newGCTestDaemon(t, http.NewServeMux())
	taskDir := createUnattributableTaskDir(t, d.cfg.WorkspacesRoot, unattributableWorkspaceID, "stoe-2-abcdef012345", unattributableAged)
	// A long run writing inside existing files leaves the root mtime frozen;
	// the subtree walk must notice the fresh file and keep the directory.
	writeFile(t, filepath.Join(taskDir, "workdir", "fresh.txt"), 32)

	d.runGC(t.Context())

	if _, err := os.Stat(taskDir); err != nil {
		t.Fatalf("unattributable task dir with a recent write was removed: %v", err)
	}
}

func TestRunGC_KeepsActiveUnattributableTaskDir(t *testing.T) {
	t.Parallel()

	d := newGCTestDaemon(t, http.NewServeMux())
	taskDir := createUnattributableTaskDir(t, d.cfg.WorkspacesRoot, unattributableWorkspaceID, "stoe-3-abcdef012345", unattributableAged)
	release := d.markActiveEnvRoot(taskDir)
	defer release()

	d.runGC(t.Context())

	if _, err := os.Stat(taskDir); err != nil {
		t.Fatalf("active unattributable task dir was removed: %v", err)
	}
}

func TestRunGC_KeepsUnattributableTaskDirUnderForeignWorkspaceShape(t *testing.T) {
	t.Parallel()

	d := newGCTestDaemon(t, http.NewServeMux())
	// Agent homes, cache dirs and hand-made trees parked under the workspaces
	// root are not daemon-managed workspaces; their children must never reach
	// the evidence path.
	for _, wsName := range []string{"agents", "npm-cache", "policy", "stoeckel-hq", "ws1"} {
		taskDir := createUnattributableTaskDir(t, d.cfg.WorkspacesRoot, wsName, "stoe-4-abcdef012345", unattributableAged)
		d.runGC(t.Context())
		if _, err := os.Stat(taskDir); err != nil {
			t.Fatalf("task dir %s under workspace %q was reclaimed: %v", taskDir, wsName, err)
		}
	}
}

func TestUnattributableTaskDirDecision_RecordAttribution(t *testing.T) {
	t.Parallel()

	d := newGCTestDaemon(t, http.NewServeMux())
	frozen, err := execenv.ResolveRootDir(execenv.RootDirParams{
		WorkspacesRoot:  d.cfg.WorkspacesRoot,
		WorkspaceID:     unattributableWorkspaceID,
		WorkspaceSlug:   "stoeckel-hq",
		TaskID:          unattributableTaskID,
		IssueIdentifier: "STOE-1",
	})
	if err != nil {
		t.Fatalf("resolve root: %v", err)
	}
	// The record exists but the directory never kept an owner marker: the
	// record is the only remaining provenance.
	taskDir := createUnattributableTaskDir(t, d.cfg.WorkspacesRoot,
		filepath.Base(filepath.Dir(frozen)), filepath.Base(frozen), unattributableAged)
	d.refreshTaskRootRefs(d.cfg.WorkspacesRoot)

	action, _, removal := d.taskDirGCDecision(t.Context(), taskDir)
	if action != gcActionOrphan {
		t.Fatalf("expected gcActionOrphan, got %d", action)
	}
	if !removal.unattributable || removal.owner == nil || removal.owner.TaskID != unattributableTaskID {
		t.Fatalf("removal details = %+v, want unattributable with the recorded owner", removal)
	}

	// The full cycle reclaims the directory and drops its record with it.
	d.runGC(t.Context())
	if _, err := os.Stat(taskDir); !os.IsNotExist(err) {
		t.Fatalf("attributed task dir was not reclaimed: stat err = %v", err)
	}
	recordDir := filepath.Dir(frozen)
	if _, err := os.Stat(filepath.Join(recordDir, "root.json")); !os.IsNotExist(err) {
		t.Fatalf("task root record was not removed with its directory: stat err = %v", err)
	}
}

func TestApplyGCAction_UnattributableAbortsWhenMarkerAppeared(t *testing.T) {
	t.Parallel()

	d := newGCTestDaemon(t, http.NewServeMux())
	taskDir := createUnattributableTaskDir(t, d.cfg.WorkspacesRoot, unattributableWorkspaceID, "stoe-5-abcdef012345", unattributableAged)

	action, _, removal := d.taskDirGCDecision(t.Context(), taskDir)
	if action != gcActionOrphan || !removal.unattributable {
		t.Fatalf("expected an unattributable orphan decision, got %d %+v", action, removal)
	}

	// A task claims the root between the decision and the reservation: the
	// marker re-proof after reserveEnvRootForGC must keep the directory.
	if err := os.WriteFile(filepath.Join(taskDir, ".task_owner"), []byte(`{"task_id":"claimed"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	stats := &gcStats{byPattern: map[string]int{}}
	cleaned := d.applyGCActionWithChatMeta(t.Context(), taskDir, action, stats, nil, removal)
	if cleaned != 0 || stats.skipped != 1 {
		t.Fatalf("cleaned = %d, skipped = %d, want 0 and 1", cleaned, stats.skipped)
	}
	if _, err := os.Stat(taskDir); err != nil {
		t.Fatalf("claimed task dir was removed: %v", err)
	}
}

func TestIsDaemonWorkspaceDirName(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		want bool
	}{
		{name: unattributableWorkspaceID, want: true},
		{name: "stoeckel-hq-4a05e6ba9da4", want: true},
		{name: "stoeckel-hq-4a05e6ba9da4-task-9337a4ba097e", want: true},
		{name: "agents", want: false},
		{name: "npm-cache", want: false},
		{name: "npm-cache-scratch", want: false},
		{name: "policy", want: false},
		{name: "stoeckel-hq", want: false},
		{name: "ws1", want: false},
		{name: "AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE", want: false},
		{name: "stoeckel-hq-4A05E6BA9DA4", want: false},
	} {
		if got := isDaemonWorkspaceDirName(tc.name); got != tc.want {
			t.Errorf("isDaemonWorkspaceDirName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRepoMaintenanceOverdue(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	now := time.Now()
	if repoMaintenanceOverdue(dir, now) {
		t.Fatal("a repo with no pending marker must not be overdue")
	}
	marker := filepath.Join(dir, repoMaintenanceMarker)
	if err := os.WriteFile(marker, []byte(now.UTC().Format(time.RFC3339Nano)), 0o600); err != nil {
		t.Fatal(err)
	}
	if repoMaintenanceOverdue(dir, now) {
		t.Fatal("a freshly written marker must not be overdue")
	}
	past := now.Add(-25 * time.Hour)
	if err := os.Chtimes(marker, past, past); err != nil {
		t.Fatal(err)
	}
	if !repoMaintenanceOverdue(dir, now) {
		t.Fatal("a marker pending past the deferral bound must be overdue")
	}
}

// TestPruneWorktree_OverdueMaintenanceRunsWhileTasksActive is the bounded
// deferral: this fleet never becomes idle, so an unbounded wait defers the
// maintenance forever. Once the marker is overdue the maintenance runs even
// with tasks active; the foreground-priority gate still yields to a task that
// needs the repo (covered by the repocache tests).
func TestPruneWorktree_OverdueMaintenanceRunsWhileTasksActive(t *testing.T) {
	t.Parallel()

	d := newGCTestDaemon(t, http.NewServeMux())
	wsID := "11111111-1111-1111-1111-111111111111"
	barePath := newEvictTestRepo(t, d, wsID, testRepoURL)
	marker := filepath.Join(barePath, repoMaintenanceMarker)

	d.activeTasks.Add(1)
	defer d.activeTasks.Add(-1)

	// Within the bound: deferred, marker stays.
	if err := os.WriteFile(marker, []byte(time.Now().UTC().Format(time.RFC3339Nano)), 0o600); err != nil {
		t.Fatal(err)
	}
	d.pruneWorktree(barePath)
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("pending marker was consumed inside the deferral bound: %v", err)
	}

	// Past the bound: the maintenance runs and clears the marker.
	past := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(marker, past, past); err != nil {
		t.Fatal(err)
	}
	d.pruneWorktree(barePath)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("overdue pending marker was not cleared by maintenance: stat err = %v", err)
	}
}
