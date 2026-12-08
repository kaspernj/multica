// @vitest-environment node
import type { ReactElement, ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import type { AgentTask } from "@multica/core/types";
import { RunRow, StatusBadge } from "./run-row";

// The mobile vitest lane has no RN renderer (see vitest.config.ts), so this
// exercises the row the way `run-cancel-button.test.ts` does: mock the native
// and app-shell modules, call the component functions directly, and assert on
// the text the badge composes. `@/lib/run-failure-badge` stays real — wiring
// this row to that map is the thing under test.
vi.mock("react-native", () => ({ Pressable: "Pressable", View: "View" }));
vi.mock("@expo/vector-icons", () => ({ Ionicons: "Ionicons" }));
vi.mock("nativewind", () => ({
  useColorScheme: () => ({ colorScheme: "light" }),
}));
vi.mock("expo-router", () => ({ router: { push: vi.fn() } }));
vi.mock("@/components/ui/text", () => ({ Text: "Text" }));
vi.mock("@/components/ui/actor-avatar", () => ({ ActorAvatar: "ActorAvatar" }));
vi.mock("./run-cancel-button", () => ({ RunCancelButton: "RunCancelButton" }));
vi.mock("@/data/use-actor-name", () => ({
  useActorLookup: () => ({ getName: () => "Axel Forge" }),
}));
vi.mock("@/data/workspace-store", () => ({
  useWorkspaceStore: () => "acme",
}));
vi.mock("@/lib/theme", () => ({
  THEME: { light: { mutedForeground: "#888" }, dark: { mutedForeground: "#aaa" } },
}));
vi.mock("@/lib/time-ago", () => ({ timeAgo: () => "2h ago" }));
vi.mock("@/lib/run-transcript", () => ({
  isCancellableRunStatus: () => false,
  runTranscriptRoute: () => "/acme/issue/1/runs/task-1",
}));
// Resolve through the shipped English bundle so the assertions name the string
// an operator actually reads, not a translation key.
vi.mock("@/lib/i18n", async () => {
  const bundle = (await import("../../locales/en/issues.json")).default;
  return {
    useT: () => ({
      t: (key: string) => {
        const node = key
          .split(".")
          .reduce<any>((n, part) => (n == null ? n : n[part]), bundle);
        return typeof node === "string" ? node : key;
      },
    }),
  };
});

function task(overrides: Partial<AgentTask> = {}): AgentTask {
  return {
    id: "task-1",
    agent_id: "agent-1",
    runtime_id: "runtime-1",
    issue_id: "issue-1",
    status: "cancelled",
    priority: 0,
    dispatched_at: null,
    started_at: null,
    completed_at: "2026-12-08T00:00:00Z",
    result: null,
    error: null,
    created_at: "2026-12-08T00:00:00Z",
    kind: "comment",
    trigger_summary: "Reply to the trigger comment",
    ...overrides,
  };
}

// Flatten the element tree to the text a user reads off the row. Function
// components are invoked so a nested <StatusBadge/> contributes its own text;
// every hook it needs is mocked above, so no renderer is required.
function textOf(node: ReactNode): string {
  if (node == null || typeof node === "boolean") return "";
  if (typeof node === "string" || typeof node === "number") return String(node);
  if (Array.isArray(node)) return node.map(textOf).join("");
  const element = node as {
    type?: unknown;
    props?: { children?: ReactNode };
  };
  if (typeof element.type === "function") {
    return textOf(
      (element.type as (props: unknown) => ReactNode)(element.props),
    );
  }
  return element.props?.children === undefined
    ? ""
    : textOf(element.props.children);
}

function badgeElement(node: ReactNode): ReactElement | null {
  if (node == null || typeof node !== "object") return null;
  if (Array.isArray(node)) {
    for (const child of node) {
      const found: ReactElement | null = badgeElement(child);
      if (found) return found;
    }
    return null;
  }
  const element = node as ReactElement;
  if (element.type === StatusBadge) return element;
  const children = (element.props as { children?: ReactNode }).children;
  return children === undefined ? null : badgeElement(children);
}

describe("RunRow status badge for cancelled runs", () => {
  it("renders the issue_closed reason on the cancelled row", () => {
    // STOE-3004 regression: the reason was registered in the badge map but the
    // row only read that map for `failed`, so a run the platform retired when
    // its card closed still showed the bare "Cancelled".
    const cancelled = task({ status: "cancelled", failure_reason: "issue_closed" });
    expect(textOf(StatusBadge({ task: cancelled }))).toBe("Cancelled · Issue closed");
    expect(textOf(RunRow({ task: cancelled, issueId: "issue-1" }))).toContain(
      "Cancelled · Issue closed",
    );
  });

  it("renders the superseded_by_newer_run reason on the cancelled row", () => {
    const cancelled = task({
      status: "cancelled",
      failure_reason: "superseded_by_newer_run",
    });
    expect(textOf(StatusBadge({ task: cancelled }))).toBe("Cancelled · Superseded");
    expect(textOf(RunRow({ task: cancelled, issueId: "issue-1" }))).toContain(
      "Cancelled · Superseded",
    );
  });

  it("passes the task to the badge the row renders", () => {
    const cancelled = task({ failure_reason: "issue_closed" });
    const badge = badgeElement(RunRow({ task: cancelled, issueId: "issue-1" }));
    expect(badge, "the row must render StatusBadge").not.toBeNull();
    expect((badge!.props as { task: AgentTask }).task).toBe(cancelled);
  });
});

describe("RunRow status badge behaviour that must not change", () => {
  it("keeps labelling failed runs from the failure map", () => {
    expect(
      textOf(StatusBadge({
        task: task({ status: "failed", failure_reason: "agent_error.provider_network" }),
      })),
    ).toBe("Run failed · Network error");
    expect(
      textOf(StatusBadge({
        task: task({ status: "failed", failure_reason: "environment_prepare_failed" }),
      })),
    ).toBe("Run failed · Environment setup failed");
  });

  it("leaves an unrecognised cancellation at the bare status word", () => {
    expect(
      textOf(StatusBadge({
        task: task({ status: "cancelled", failure_reason: "some_future_reason" }),
      })),
    ).toBe("Cancelled");
    expect(
      textOf(StatusBadge({ task: task({ status: "cancelled", failure_reason: undefined }) })),
    ).toBe("Cancelled");
  });

  it("does not newly badge the cancellations the allowlist excludes", () => {
    // `manual` and `user_cancelled` stay status-word-only: a badge there would
    // restate "Cancelled" in other words across the whole historical set.
    for (const reason of ["manual", "user_cancelled", "cancelled", "runtime_access_revoked"]) {
      expect(
        textOf(StatusBadge({ task: task({ status: "cancelled", failure_reason: reason }) })),
        reason,
      ).toBe("Cancelled");
    }
    // The failure map still answers those reasons for a failed row.
    expect(
      textOf(StatusBadge({ task: task({ status: "failed", failure_reason: "manual" }) })),
    ).toBe("Run failed · Manual");
  });

  it("never badges a non-terminal or succeeded row", () => {
    for (const status of ["queued", "running", "completed"] as const) {
      expect(
        textOf(StatusBadge({ task: task({ status, failure_reason: "issue_closed" }) })),
        status,
      ).not.toContain("·");
    }
  });
});
