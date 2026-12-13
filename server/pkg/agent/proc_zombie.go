package agent

import (
	"bytes"
	"os"
	"strconv"
	"strings"
)

// exitedUnreaped reports whether /proc proves pid has exited but not been
// reaped — a zombie.
//
// A killed process whose parent has exited is reparented to the init of its
// PID namespace, and inside an init-less container nothing ever reaps it:
// signal 0 keeps succeeding against the zombie forever, so a signal-based
// liveness check never sees the process gone. A zombie holds no pipes, locks
// or memory, so it must count as gone for every liveness and cleanup
// confirmation this package performs.
//
// It returns false whenever it cannot prove that — no /proc entry (already
// reaped, or /proc is unavailable, as on darwin and Windows), an unreadable
// entry, or a live process — so callers keep their signal-based verdict.
func exitedUnreaped(pid int) bool {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	state, _, ok := statFields(stat)
	return ok && state == 'Z'
}

// groupOnlyZombies reports whether every process still carrying process
// group pgid has exited but not been reaped. It answers false whenever it
// cannot prove that — an unreadable /proc, a live member, or no members at
// all — so callers keep waiting on their normal deadline.
//
// The daemon's process-tree controller applies the same rule to its own
// group-finish wait; that copy is unexported, and pkg/agent carries no
// dependency on the daemon packages, so the rule is duplicated here rather
// than reached across packages.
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
			continue // the member vanished mid-scan; the next signal check decides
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
