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
//
// Nothing here pins the size of the taxonomy. Both tables and the split come
// out of `failure.go`, so a change that adds a reason and documents it in all
// six locales passes without editing this test — a fixed count would turn a
// correct docs change into a red build (STOE-3035 review).

const AGENT_ERROR_PREFIX = "agent_error.";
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
  // Constant alignment varies (`ReasonFoo Reason = "x"` vs `ReasonFoo`
  // padded before `Reason`), hence `\s+` between the name and its type.
  const constants = [
    ...source.matchAll(/^\t(Reason\w+)\s+Reason = "(.+?)"$/gm),
  ].map((match) => ({ name: match[1] ?? "", value: match[2] ?? "" }));
  expect(constants.length).toBeGreaterThan(0);
  expect(constants.filter((entry) => !entry.name || !entry.value)).toEqual([]);

  // `allReasons` is the list the server itself treats as canonical (Prometheus
  // label pre-warm, AllReasons()). Comparing the parsed constants against it
  // replaces a hardcoded total: a reason declared but not listed, or listed but
  // not declared, fails here instead of silently shrinking the docs contract.
  const listed = parseCanonicalList(source);
  expect(listed.filter(Boolean).length).toBeGreaterThan(0);
  expect([...listed].sort()).toEqual(constants.map((entry) => entry.name).sort());
  expect(new Set(listed).size).toBe(listed.length);
  expect(new Set(constants.map((entry) => entry.value)).size).toBe(
    constants.length,
  );

  const values = constants.map((entry) => entry.value);
  return {
    platform: values.filter((reason) => !reason.startsWith(AGENT_ERROR_PREFIX)),
    agent: values
      .filter((reason) => reason.startsWith(AGENT_ERROR_PREFIX))
      .map((reason) => reason.slice(AGENT_ERROR_PREFIX.length)),
  };
}

function parseCanonicalList(source: string): string[] {
  const start = source.indexOf("var allReasons = []Reason{");
  expect(start, "missing allReasons in the failure taxonomy").toBeGreaterThan(-1);
  const end = source.indexOf("\n}", start);
  expect(end, "unterminated allReasons in the failure taxonomy").toBeGreaterThan(
    start,
  );
  return [...source.slice(start, end).matchAll(/^\t(Reason\w+),$/gm)].map(
    (match) => match[1] ?? "",
  );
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

  it("splits the taxonomy into the two tables the page carries", () => {
    // Deliberately count-free: the equality checks below compare the tables
    // against these lists, so a new reason only needs documenting.
    expect(taxonomy.platform.length).toBeGreaterThan(0);
    expect(taxonomy.agent.length).toBeGreaterThan(0);
    expect(taxonomy.platform.filter((r) => r.startsWith(AGENT_ERROR_PREFIX))).toEqual([]);
    expect(taxonomy.agent.filter((r) => r.startsWith(AGENT_ERROR_PREFIX))).toEqual([]);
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
