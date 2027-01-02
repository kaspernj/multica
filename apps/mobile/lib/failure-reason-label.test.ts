// @vitest-environment node
import { describe, expect, it } from "vitest";

import chatEn from "../locales/en/chat.json";
import chatZhHans from "../locales/zh-Hans/chat.json";
import chatZhHant from "../locales/zh-Hant/chat.json";
import { failureReasonKey, REASONS } from "./failure-reason-label";
import { i18n } from "./i18n/singleton";
import { getRunDiagnostics } from "./run-transcript";
import { runFailureBadgeLabel } from "./run-failure-badge";

describe("failureReasonKey", () => {
  it("maps known reasons to i18n keys", () => {
    expect(failureReasonKey("runtime_access_denied")).toBe(
      "failure_reason.runtime_access_denied",
    );
    expect(
      failureReasonKey("agent_error.provider_auth_or_access"),
    ).toBe("failure_reason.agent_error_provider_auth_or_access");
  });

  it("explains revoked access with a rebind action", () => {
    expect(failureReasonKey("runtime_access_revoked")).toBe(
      "failure_reason.runtime_access_revoked",
    );
    expect(chatEn.failure_reason.runtime_access_revoked).toBe(
      "Runtime access was revoked. Bind the agent to an accessible runtime before starting another run.",
    );
    expect(runFailureBadgeLabel("runtime_access_revoked")).toBe("Access revoked");
  });

  it.each(["cleanup_unconfirmed", "cleanup_blocked"] as const)(
    "resolves %s for chat and run diagnostics in every locale",
    (reason) => {
      const key = failureReasonKey(reason);
      expect(getRunDiagnostics({
        status: "failed",
        failure_reason: reason,
        error: null,
      })).toEqual({ reasonKey: key, error: null });

      const bundles = { en: chatEn, "zh-Hans": chatZhHans, "zh-Hant": chatZhHant };
      for (const [locale, bundle] of Object.entries(bundles)) {
        const t = i18n.getFixedT(locale, "chat");
        expect(t(key)).toBe(bundle.failure_reason[reason]);
      }
    },
  );

  it("explains a run the platform retired before it started", () => {
    // STOE-3004: the two reasons STOE-3000 added. Unregistered they rendered
    // the generic "Run failed" copy, which tells the person who just sent a
    // message that something broke when nothing did.
    expect(failureReasonKey("issue_closed")).toBe("failure_reason.issue_closed");
    expect(failureReasonKey("superseded_by_newer_run")).toBe(
      "failure_reason.superseded_by_newer_run",
    );
    expect(chatEn.failure_reason.issue_closed).toBe(
      "The issue was closed, so this run never started.",
    );
    expect(chatEn.failure_reason.superseded_by_newer_run).toBe(
      "A newer run on this issue already finished, so this one was skipped.",
    );
    expect(chatZhHans.failure_reason.issue_closed).not.toBe(
      chatEn.failure_reason.issue_closed,
    );
    expect(runFailureBadgeLabel("issue_closed")).toBe("Issue closed");
    expect(runFailureBadgeLabel("superseded_by_newer_run")).toBe("Superseded");
  });

  it("falls back to a user-friendly unknown reason", () => {
    expect(failureReasonKey("not_known_yet")).toBe(
      "failure_reason.default",
    );
    expect(failureReasonKey(null)).toBe("failure_reason.default");
    expect(runFailureBadgeLabel("not_known_yet")).toBeUndefined();
  });

  // The REASONS set and the locale bundles drifted once before: keys existed
  // in the locales but not in the set, so real runs fell through to the
  // generic "Run failed" copy. Pin the two together.
  it("covers exactly the failure_reason keys in the locale bundles", () => {
    const localeKeys = (bundle: { failure_reason: Record<string, string> }) =>
      new Set(
        Object.keys(bundle.failure_reason).map((key) => `failure_reason.${key}`),
      );
    const enKeys = localeKeys(chatEn);
    expect(localeKeys(chatZhHans)).toEqual(enKeys);
    expect(localeKeys(chatZhHant)).toEqual(enKeys);

    const setKeys = new Set([...REASONS].map((reason) => failureReasonKey(reason)));
    const expected = new Set(
      [...enKeys].filter((key) => key !== "failure_reason.default"),
    );
    expect(setKeys).toEqual(expected);
  });
});
