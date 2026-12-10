package execenv

import (
	"os"
	"path/filepath"
	"testing"
)

func TestEnvRootOwnerMarkerPresent(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	present, err := EnvRootOwnerMarkerPresent(dir)
	if err != nil || present {
		t.Fatalf("EnvRootOwnerMarkerPresent without a marker = %v, %v; want false, nil", present, err)
	}
	// An empty marker still answers present: the question is whether a claim
	// happened, not whether the claim carries identity.
	marker := filepath.Join(dir, envRootOwnerFile)
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	present, err = EnvRootOwnerMarkerPresent(dir)
	if err != nil || !present {
		t.Fatalf("EnvRootOwnerMarkerPresent with an empty marker = %v, %v; want true, nil", present, err)
	}
}

func TestEnvRootExecutionLive(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// No lock file: never claimed through the lock protocol. The probe must
	// not create the file it is answering about.
	live, err := EnvRootExecutionLive(dir)
	if err != nil || live {
		t.Fatalf("EnvRootExecutionLive without a lock file = %v, %v; want false, nil", live, err)
	}
	if _, err := os.Stat(filepath.Join(dir, envRootLockFile)); !os.IsNotExist(err) {
		t.Fatalf("the probe created the lock file: stat err = %v", err)
	}

	lockPath := filepath.Join(dir, envRootLockFile)
	lock, err := openLockFile(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	locked, err := lockFileExclusiveNonBlocking(lock)
	if err != nil || !locked {
		t.Fatalf("fixture lock acquisition = %v, %v; want true, nil", locked, err)
	}

	// The holder is alive: the probe must fail to acquire and say so.
	live, err = EnvRootExecutionLive(dir)
	if err != nil || !live {
		t.Fatalf("EnvRootExecutionLive with the lock held = %v, %v; want true, nil", live, err)
	}

	// The holder releases: the directory answers not-live, and the probe must
	// not leave the lock held for a later claimant.
	if err := unlockFile(lock); err != nil {
		t.Fatal(err)
	}
	live, err = EnvRootExecutionLive(dir)
	if err != nil || live {
		t.Fatalf("EnvRootExecutionLive after release = %v, %v; want false, nil", live, err)
	}
	locked, err = lockFileExclusiveNonBlocking(lock)
	if err != nil || !locked {
		t.Fatalf("lock after the probe = %v, %v; want acquirable, nil", locked, err)
	}
}
