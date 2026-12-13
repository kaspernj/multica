import { describe, expect, it } from "vitest";

import { i18n } from "./i18n/singleton";
import { runCancellationBadgeKey, runFailureBadgeLabel } from "./run-failure-badge";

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
    // the run row reads them through runCancellationBadgeKey instead — see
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

describe("runCancellationBadgeKey", () => {
  const ALLOWED = {
    issue_closed: "runs.failure_reason.issue_closed",
    superseded_by_newer_run: "runs.failure_reason.superseded_by_newer_run",
  } as const;

  it("names a translation key only for the reasons the cancelled-row allowlist carries", () => {
    expect(runCancellationBadgeKey("issue_closed")).toBe(ALLOWED.issue_closed);
    expect(runCancellationBadgeKey("superseded_by_newer_run")).toBe(
      ALLOWED.superseded_by_newer_run,
    );
    // Present in the failure map, but a cancelled row keeps its bare status
    // word: badge copy there would only restate "Cancelled" in other words.
    for (const reason of [
      "manual",
      "user_cancelled",
      "cancelled",
      "runtime_access_revoked",
      "some_future_reason",
    ]) {
      expect(runCancellationBadgeKey(reason), reason).toBeUndefined();
    }
    expect(runCancellationBadgeKey(null)).toBeUndefined();
    expect(runCancellationBadgeKey(undefined)).toBeUndefined();
    expect(runCancellationBadgeKey("")).toBeUndefined();
  });

  it("resolves to real copy in every shipped mobile locale", () => {
    // The row renders `t(key)` against the app's own i18next instance, so a key
    // registered here without bundle copy would print its own name on the row.
    for (const [reason, key] of Object.entries(ALLOWED)) {
      for (const locale of ["en", "zh-Hans", "zh-Hant"] as const) {
        const text = i18n.t(`issues:${key}`, { lng: locale });
        expect(text, `${locale} ${reason}`).not.toBe(`issues:${key}`);
        expect(text, `${locale} ${reason}`).not.toBe(reason);
        expect(String(text).trim(), `${locale} ${reason}`).not.toBe("");
      }
    }
  });

  it("keeps English row copy identical to the badge map", () => {
    // The English strings the row showed before this copy moved into the
    // bundle must not change, and the two sources must not drift apart.
    for (const reason of Object.keys(ALLOWED)) {
      expect(i18n.t(`issues:${ALLOWED[reason as keyof typeof ALLOWED]}`, { lng: "en" })).toBe(
        runFailureBadgeLabel(reason),
      );
    }
  });
});
