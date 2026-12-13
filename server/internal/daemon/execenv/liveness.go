package execenv

import (
	"errors"
	"os"
	"path/filepath"
)

// EnvRootOwnerMarkerPresent reports whether envRoot carries an owner marker
// file, whatever its contents. GC uses it to re-proof immediately before a
// removal that no task claimed the directory between the decision and the
// removal: a marker that appeared is a claim, even one mid-write. An
// unreadable marker answers true alongside the error — a caller gating
// deletion on "no marker" must keep the directory when it cannot read the
// marker.
func EnvRootOwnerMarkerPresent(envRoot string) (bool, error) {
	if _, err := os.Stat(filepath.Join(envRoot, envRootOwnerFile)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return true, err
	}
	return true, nil
}

// EnvRootExecutionLive reports whether some process still holds the env root's
// execution lock. The lock is advisory and the kernel releases it when the
// holder dies, so this is a liveness proof rather than a heartbeat — the same
// question the task-temp sweep asks (see task_temp.go). It never creates the
// lock file: a directory without one was never claimed through the lock
// protocol and answers false. Any error answers true alongside it — fail
// closed; the caller keeps the directory.
func EnvRootExecutionLive(envRoot string) (bool, error) {
	lockPath := filepath.Join(envRoot, envRootLockFile)
	f, err := os.OpenFile(lockPath, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	defer f.Close()
	locked, err := lockFileExclusiveNonBlocking(f)
	if err != nil {
		return true, err
	}
	if !locked {
		return true, nil
	}
	// The probe acquired the lock, so no execution holds it. Drop it again so
	// a concurrent claimant is not locked out by the probe itself.
	if err := unlockFile(f); err != nil {
		return false, err
	}
	return false, nil
}
