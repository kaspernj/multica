//go:build !windows

package processtree

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const processTreeFinishTimeout = 5 * time.Second

type controller struct{}

func newController(cmd *exec.Cmd) (*controller, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	return &controller{}, nil
}

func (*controller) attach(_ *exec.Cmd) error { return nil }

func (*controller) interrupt(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return os.ErrProcessDone
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) || onlyExitingMembers(err) {
			return nil
		}
		return err
	}
	return nil
}

func (*controller) stop(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return os.ErrProcessDone
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
		if errors.Is(err, syscall.ESRCH) || onlyExitingMembers(err) {
			return nil
		}
		return cmd.Process.Kill()
	}
	return nil
}

func (c *controller) finish(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	pid := cmd.Process.Pid
	if err := syscall.Kill(-pid, 0); errors.Is(err, syscall.ESRCH) {
		return nil
	}
	// A normally-exited leader can still leave a descendant holding inherited
	// pipes or repository locks. Kill the remaining group before returning
	// ownership of the repository to another operation.
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) && !onlyExitingMembers(err) {
		return err
	}
	deadline := time.Now().Add(processTreeFinishTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		lastErr = syscall.Kill(-pid, 0)
		if errors.Is(lastErr, syscall.ESRCH) {
			return nil
		}
		// kill(-pid, 0) also succeeds for a zombie member. A killed process
		// whose parent has exited is reparented to the init of its PID
		// namespace, and inside an init-less container nothing ever reaps it:
		// its /proc entry keeps the group alive forever. A zombie holds no
		// pipes, locks or memory, so a group whose remaining members are all
		// zombies has nothing left to finish.
		if groupOnlyZombies(pid) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	if lastErr != nil {
		return fmt.Errorf("process group %d still active after %s: %w", pid, processTreeFinishTimeout, lastErr)
	}
	return fmt.Errorf("process group %d still active after %s", pid, processTreeFinishTimeout)
}

// groupOnlyZombies reports whether every process still carrying process group
// pgid has exited but not been reaped. It answers false whenever it cannot
// prove that — an unreadable /proc, a live member, or no members at all — so
// the caller keeps waiting on the normal deadline.
func groupOnlyZombies(pgid int) bool {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false
	}
	members := 0
	for _, entry := range entries {
		name := entry.Name()
		if _, err := strconv.Atoi(name); err != nil {
			continue // not a process directory
		}
		stat, err := os.ReadFile("/proc/" + name + "/stat")
		if err != nil {
			continue // the member vanished mid-scan; the next kill(-pid, 0) decides
		}
		state, group, ok := statFields(stat)
		if !ok || group != pgid {
			continue
		}
		members++
		if state != 'Z' {
			return false
		}
	}
	return members > 0
}

// statFields parses the state and process group out of a /proc/<pid>/stat
// record. The comm field may contain spaces and parentheses, so parsing
// starts after the last closing parenthesis.
func statFields(stat []byte) (state byte, pgrp int, ok bool) {
	end := bytes.LastIndexByte(stat, ')')
	if end < 0 || end+2 >= len(stat) {
		return 0, 0, false
	}
	fields := strings.Fields(string(stat[end+2:]))
	if len(fields) < 3 || len(fields[0]) == 0 {
		return 0, 0, false
	}
	group, err := strconv.Atoi(fields[2])
	if err != nil {
		return 0, 0, false
	}
	return fields[0][0], group, true
}

// onlyExitingMembers reports whether a kill(-pgid, ...) error means the group
// still exists but none of its members can take a signal any more. Darwin
// skips members that are exiting or zombies and then returns EPERM rather than
// ESRCH while the group lingers; the group disappears once they are reaped.
func onlyExitingMembers(err error) bool {
	return runtime.GOOS == "darwin" && errors.Is(err, syscall.EPERM)
}

func (*controller) close() {}
