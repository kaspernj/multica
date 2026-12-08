// @vitest-environment node
import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { i18n } from "./i18n";

// `server/pkg/taskfailure/failure.go` is the single source of truth for the
// failure_reason wire values, and the "Failure reason reference" tabs in
// tasks.mdx are the only place an operator can look one up. Both sides drift:
// STOE-3004 shipped two reasons with no doc row, and ten platform reasons had
// none at all (STOE-3035). A translation copy can also lag the English page by
// whole rows, because nothing but this file compares them.
//
// The check is set equality, not containment: a row that names a reason the
// taxonomy does not have is just as unreadable as a missing one.

const taxonomyFile = path.resolve(
  __dirname,
  "../../../server/pkg/taskfailure/failure.go",
);
const tasksFile = (lang: string) =>
  path.resolve(
    __dirname,
    `../content/docs/${lang === "en" ? "tasks" : `tasks.${lang}`}.mdx`,
  );

// Reasons the reference table documents that the canonical taxonomy does not
// carry: daemon-operational values kept in the UI label map
// (packages/views/agents/components/tabs/task-failure.ts). New entries here
// need a reason, not just a passing build.
const NON_TAXONOMY_PLATFORM_ROWS = new Set([
  "cancelled",
  "codex_semantic_inactivity",
]);

type ReasonRow = { reason: string; meaning: string; whatToDo: string };

function parseTaxonomy(): { platform: string[]; agent: string[] } {
  const source = readFileSync(taxonomyFile, "utf8");
  const reasons = [...source.matchAll(/^\tReason\w+\s+Reason = "(.+?)"$/gm)].map(
    (match) => match[1] ?? "",
  );
  expect(reasons.filter(Boolean).length).toBeGreaterThan(0);
  return {
    platform: reasons.filter((reason) => !reason.startsWith("agent_error.")),
    agent: reasons
      .filter((reason) => reason.startsWith("agent_error."))
      .map((reason) => reason.slice("agent_error.".length)),
  };
}

function parseTab(source: string, tabId: string): ReasonRow[] {
  const start = source.indexOf(`id="${tabId}"`);
  expect(start, `missing tab ${tabId}`).toBeGreaterThan(-1);
  const rows: ReasonRow[] = [];
  for (const line of source.slice(start, source.indexOf("</Tab>", start)).split("\n")) {
    // A data row starts with the backticked reason; the header row does not.
    // The trailing pipe is dropped so the last cell is not read as empty.
    const match = /^\|\s*`([^`]+)`\s*\|(.*)\|\s*$/.exec(line);
    if (!match) continue;
    const [, reason = "", rest = ""] = match;
    const [meaning = "", whatToDo = ""] = rest.split("|").map((cell) => cell.trim());
    rows.push({ reason, meaning, whatToDo });
  }
  return rows;
}

describe("tasks.mdx failure reason reference", () => {
  const taxonomy = parseTaxonomy();
  const canonicalPlatform = taxonomy.platform.filter(
    (reason) => !NON_TAXONOMY_PLATFORM_ROWS.has(reason),
  );

  it("reads the canonical taxonomy split 18 platform / 14 agent", () => {
    expect(taxonomy.platform).toHaveLength(18);
    expect(taxonomy.agent).toHaveLength(14);
  });

  for (const lang of i18n.languages) {
    const source = readFileSync(tasksFile(lang), "utf8");
    const platform = parseTab(source, "platform-reasons");
    const agent = parseTab(source, "agent-error-reasons");

    it(`documents every platform reason in ${lang}`, () => {
      const documented = platform
        .map((row) => row.reason)
        .filter((reason) => !NON_TAXONOMY_PLATFORM_ROWS.has(reason))
        .sort();
      expect(documented).toEqual([...canonicalPlatform].sort());
      // A row naming nothing in the taxonomy is an unusable reference.
      expect(
        platform
          .map((row) => row.reason)
          .filter(
            (reason) =>
              !taxonomy.platform.includes(reason) &&
              !NON_TAXONOMY_PLATFORM_ROWS.has(reason),
          ),
      ).toEqual([]);
    });

    it(`documents every agent_error reason in ${lang}`, () => {
      expect(agent.map((row) => row.reason).sort()).toEqual(
        [...taxonomy.agent].sort(),
      );
    });

    it(`fills Meaning and What to do for every ${lang} row`, () => {
      expect(
        [...platform, ...agent].filter(
          (row) => !row.reason || !row.meaning || !row.whatToDo,
        ),
      ).toEqual([]);
    });
  }

  it("keeps every locale on the same platform reason set", () => {
    const perLocale = i18n.languages.map((lang) =>
      parseTab(readFileSync(tasksFile(lang), "utf8"), "platform-reasons")
        .map((row) => row.reason)
        .sort(),
    );
    perLocale.forEach((reasons, index) => {
      expect(reasons, `${i18n.languages[index]} platform reasons`).toEqual(
        perLocale[0],
      );
    });
  });
});
