import { describe, expect, it } from "vitest";

import { runCancellationBadgeLabel, runFailureBadgeLabel } from "./run-failure-badge";

describe("runFailureBadgeLabel", () => {
  it("names the reasons the backend classifies today", () => {
    expect(runFailureBadgeLabel("agent_error.provider_network")).toBe(
      "Network error",
    );
    expect(runFailureBadgeLabel("skill_bundle_unavailable")).toBe(
      "Skill download failed",
    );
    // #7913: the run died setting up its environment on the executing
    // machine. The badge has to say so — "Failed" alone is what sent the
    // original report's diagnosis at a model provider.
    expect(runFailureBadgeLabel("environment_prepare_failed")).toBe(
      "Environment setup failed",
    );
    expect(runFailureBadgeLabel("runtime_access_denied")).toBe(
      "No runtime access",
    );
  });

  it("badges the cancellations of runs that never started", () => {
    // STOE-3004: both arrive on a row whose status is already `cancelled`, so
    // the run row reads them through runCancellationBadgeLabel instead — see
    // components/issue/run-row.test.ts for that wiring.
    expect(runFailureBadgeLabel("issue_closed")).toBe("Issue closed");
    expect(runFailureBadgeLabel("superseded_by_newer_run")).toBe("Superseded");
  });

  it("keeps the pre-MUL-1949 coarse values readable", () => {
    expect(runFailureBadgeLabel("agent_error")).toBe("Agent error");
    expect(runFailureBadgeLabel("manual")).toBe("Manual");
  });

  it("degrades to no badge for a reason newer than this build", () => {
    // The row renders a bare status word instead. Unlike web, a compact badge
    // has no room for the raw wire value, so silence is the fallback — but it
    // must be a miss on THIS map, not a value the parser threw away upstream.
    expect(runFailureBadgeLabel("some_future_reason")).toBeUndefined();
    expect(runFailureBadgeLabel(undefined)).toBeUndefined();
    expect(runFailureBadgeLabel("")).toBeUndefined();
  });
});

describe("runCancellationBadgeLabel", () => {
  it("answers only the reasons the cancelled-row allowlist carries", () => {
    expect(runCancellationBadgeLabel("issue_closed")).toBe("Issue closed");
    expect(runCancellationBadgeLabel("superseded_by_newer_run")).toBe("Superseded");
    // Present in the failure map, but a cancelled row keeps its bare status
    // word: badge copy there would only restate "Cancelled" in other words.
    for (const reason of [
      "manual",
      "user_cancelled",
      "cancelled",
      "runtime_access_revoked",
      "some_future_reason",
    ]) {
      expect(runCancellationBadgeLabel(reason), reason).toBeUndefined();
    }
    expect(runCancellationBadgeLabel(null)).toBeUndefined();
    expect(runCancellationBadgeLabel(undefined)).toBeUndefined();
    expect(runCancellationBadgeLabel("")).toBeUndefined();
  });
});
