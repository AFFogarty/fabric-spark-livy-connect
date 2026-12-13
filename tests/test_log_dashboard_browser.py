import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "tools" / "log_dashboard.html"
MIB = 1024 * 1024

NODE_HARNESS = r"""
import fs from "node:fs";
import vm from "node:vm";
import { TextEncoder } from "node:util";

const [htmlPath, scenario] = process.argv.slice(2);
const html = fs.readFileSync(htmlPath, "utf8");
const scripts = [...html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)];
const source = scripts.at(-1)[1];
const encoder = new TextEncoder();

class FakeElement {
  constructor(tagName, id = "") {
    this.tagName = tagName.toUpperCase();
    this.id = id;
    this._textContent = "";
    this.value = "";
    this.hidden = false;
    this.disabled = false;
    this.checked = false;
    this.type = "";
    this.className = "";
    this.colSpan = 0;
    this.scope = "";
    this.children = [];
    this.listeners = new Map();
    this.attributes = new Map();
    this.isFragment = tagName === "#fragment";
  }

  get textContent() {
    return this._textContent + this.children.map(child => child.textContent).join("");
  }

  set textContent(value) {
    this._textContent = String(value);
    this.children = [];
  }

  get classList() {
    return {
      toggle: (name, force) => {
        const names = new Set(this.className.split(/\s+/).filter(Boolean));
        if (force) names.add(name);
        else names.delete(name);
        this.className = [...names].join(" ");
      },
    };
  }

  addEventListener(type, listener) {
    const listeners = this.listeners.get(type) ?? [];
    listeners.push(listener);
    this.listeners.set(type, listeners);
  }

  dispatchEvent(event) {
    event.target ??= this;
    for (const listener of this.listeners.get(event.type) ?? []) listener(event);
  }

  click() {
    this.dispatchEvent({ type: "click", target: this });
  }

  setAttribute(name, value) {
    this.attributes.set(name, String(value));
  }

  append(...nodes) {
    this.children.push(...flatten(nodes));
  }

  replaceChildren(...nodes) {
    this._textContent = "";
    this.children = flatten(nodes);
  }
}

function flatten(nodes) {
  return nodes.flatMap(node => node?.isFragment ? node.children : [node]);
}

class FakeOption extends FakeElement {
  constructor(text, value) {
    super("option");
    this.textContent = text;
    this.value = value;
  }
}

function makeDocument() {
  const elements = new Map();
  const defaults = new Map([
    ["group-by", "process_id"],
    ["time-order", "asc"],
    ["file-select", ""],
    ["file-filter", ""],
    ["group-filter", ""],
    ["event-filter", ""],
    ["search", ""],
  ]);
  return {
    getElementById(id) {
      if (!elements.has(id)) {
        const element = new FakeElement("div", id);
        element.value = defaults.get(id) ?? "";
        if (id === "issues" || id === "comparison") element.hidden = true;
        elements.set(id, element);
      }
      return elements.get(id);
    },
    createElement(tagName) {
      return new FakeElement(tagName);
    },
    createDocumentFragment() {
      return new FakeElement("#fragment");
    },
    querySelector() {
      return null;
    },
  };
}

const document = makeDocument();
vm.runInNewContext(source, {
  document,
  Option: FakeOption,
  TextEncoder,
  setTimeout,
  clearTimeout,
  Date,
  console,
}, { filename: "log_dashboard.html" });

const element = id => document.getElementById(id);
const jsonLine = value => `${JSON.stringify(value)}\n`;

function fakeFile(name, content, options = {}) {
  return {
    name,
    size: options.size ?? encoder.encode(content).byteLength,
    lastModified: options.lastModified ?? 1_700_000_000_000,
    webkitRelativePath: options.webkitRelativePath ?? "",
    text: async () => {
      if (options.error) throw new Error(options.error);
      return content;
    },
  };
}

function paddedRecord(index, targetBytes) {
  const base = {
    timestamp: `2026-09-20T00:00:0${index}Z`,
    event: "large",
    process_id: index,
    payload: "",
  };
  const empty = jsonLine(base);
  base.payload = "x".repeat(targetBytes - encoder.encode(empty).byteLength);
  return jsonLine(base);
}

async function waitForLoaded() {
  for (let attempts = 0; attempts < 400; attempts++) {
    const status = element("status").textContent;
    if (status.startsWith("Loaded ") || status.startsWith("No matching ")) return;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  throw new Error(`Timed out waiting for load; status=${element("status").textContent}`);
}

async function chooseFiles(files) {
  element("files-input").dispatchEvent({
    type: "change",
    target: { files, value: "" },
  });
  await waitForLoaded();
}

async function selectFiles(value) {
  element("file-select").value = value;
  element("file-select").dispatchEvent({ type: "change", target: element("file-select") });
  await waitForLoaded();
}

async function inputValue(id, value) {
  element(id).value = value;
  element(id).dispatchEvent({ type: "input", target: element(id) });
  await new Promise(resolve => setTimeout(resolve, 180));
}

function changeValue(id, value) {
  element(id).value = value;
  element(id).dispatchEvent({ type: "change", target: element(id) });
}

function textOf(node) {
  return node?.textContent ?? "";
}

function rows() {
  return element("rows").children.map(row => ({
    className: row.className,
    text: textOf(row),
    checked: row.children[0]?.children[0]?.checked ?? false,
  }));
}

function entryRows() {
  return element("rows").children.filter(row => row.className.includes("entry"));
}

function toggleEntry(index) {
  const checkbox = entryRows()[index].children[0].children[0];
  checkbox.checked = true;
  checkbox.dispatchEvent({ type: "change", target: checkbox });
}

function comparisonRows() {
  return element("comparison-rows").children.map(row => ({
    field: row.children[0].textContent,
    className: row.className,
    left: row.children[1].textContent,
    right: row.children[2].textContent,
  }));
}

function snapshot(extra = {}) {
  return {
    status: element("status").textContent,
    issuesHidden: element("issues").hidden,
    issueSummary: element("issue-summary").textContent,
    issues: element("issue-list").children.map(textOf),
    entryCount: element("entry-count").textContent,
    fileCount: element("file-count").textContent,
    rows: rows(),
    pageInfo: element("page-info").textContent,
    previousDisabled: element("previous").disabled,
    nextDisabled: element("next").disabled,
    notice: element("notice").textContent,
    compareSummary: element("compare-summary").textContent,
    comparisonHidden: element("comparison").hidden,
    comparisonRows: comparisonRows(),
    fileOptions: element("file-select").children.map(option => ({
      text: option.textContent.split(" | ")[0],
      value: option.value,
    })),
    groupOptions: element("group-filter").children.map(option => option.textContent),
    eventOptions: element("event-filter").children.map(option => option.textContent),
    ...extra,
  };
}

async function selectionLimitScenario() {
  const files = [4, 3, 2, 1].map(day => fakeFile(
    `adapter-2026-09-0${day}.jsonl`,
    paddedRecord(day, 18 * 1024 * 1024),
    { lastModified: day },
  ));
  await chooseFiles(files);
  await selectFiles("all");
  return snapshot();
}

async function declaredBoundaryScenario() {
  await chooseFiles([
    fakeFile("adapter-2026-09-02.jsonl", jsonLine({ event: "boundary" }), {
      size: 20 * 1024 * 1024,
      lastModified: 2,
    }),
    fakeFile("adapter-2026-09-01.jsonl", jsonLine({ event: "too-big" }), {
      size: 20 * 1024 * 1024 + 1,
      lastModified: 1,
    }),
  ]);
  await selectFiles("all");
  return snapshot();
}

async function actualOversizedScenario() {
  await chooseFiles([
    fakeFile("adapter-2026-09-01.jsonl", paddedRecord(1, 20 * 1024 * 1024 + 1), {
      size: 128,
    }),
  ]);
  return snapshot();
}

async function readFailureScenario() {
  await chooseFiles([
    fakeFile("adapter-2026-09-02.jsonl", "", { error: "locked by another process" }),
    fakeFile("adapter-2026-09-01.jsonl", jsonLine({ event: "ok", process_id: "p1" })),
  ]);
  await selectFiles("all");
  return snapshot();
}

async function malformedScenario() {
  const content = [
    "\uFEFF" + JSON.stringify({ event: "bom", timestamp: "2026-09-20T00:00:00Z" }),
    "",
    "[]",
    "42",
    "null",
    "\"text\"",
    "not json",
    JSON.stringify({ event: "valid", timestamp: "2026-09-20T00:00:01Z" }),
    "{\"event\":\"partial\"",
  ].join("\r\n");
  await chooseFiles([fakeFile("mixed.jsonl", content)]);
  return snapshot();
}

function bulkContent(count) {
  let content = "";
  for (let index = 0; index < count; index++) {
    content += jsonLine({ event: "bulk", process_id: index });
  }
  return content;
}

async function entryLimitScenario() {
  await chooseFiles([fakeFile("limit.jsonl", bulkContent(50_000))]);
  const exact = snapshot();
  await chooseFiles([fakeFile("limit.jsonl", bulkContent(50_001))]);
  const overflow = snapshot();
  return { exact, overflow };
}

async function extensionOrderingScenario() {
  await chooseFiles([
    fakeFile("ignored.txt", jsonLine({ event: "ignored" }), { lastModified: 9_999 }),
    fakeFile("plain.ndjson", jsonLine({ event: "plain" }), { lastModified: 2_000 }),
    fakeFile("adapter-2026-09-99.jsonl", jsonLine({ event: "invalid-date" }), {
      lastModified: 3_000,
    }),
    fakeFile("ADAPTER-2026-09-20.LOG", jsonLine({ event: "old-date" }), {
      lastModified: 1,
    }),
    fakeFile("adapter-2026-09-21.JSONL", jsonLine({ event: "new-date" }), {
      lastModified: 1,
    }),
  ]);
  const initial = snapshot();
  await selectFiles("all");
  return { initial, all: snapshot() };
}

function interactionContent() {
  const records = [
    {
      timestamp: "2026-09-20T00:00:01Z",
      event: "alpha",
      process_id: "p1",
      operation_id: "op1",
      mixed: "MiXeDCase",
      plan: { command: { sql_command: { input: { sql: { query: "SELECT 1" } } } } },
      same_object: { a: 1, b: 2 },
    },
    {
      timestamp: "2026-09-20T00:00:02Z",
      event: "beta",
      process_id: "p1",
      plan: { root: { show_string: { input: { sql: { query: "SELECT 2" } } } } },
      same_object: { b: 2, a: 1 },
    },
    {
      timestamp: "bad timestamp",
      event: "gamma",
      process_id: "p2",
      operation_id: "op2",
      payload: "<script>alert(1)</script><b>x</b>",
    },
  ];
  for (let index = 3; index < 105; index++) {
    records.push({
      timestamp: new Date(Date.UTC(2026, 8, 20, 0, 0, index)).toISOString(),
      event: "filler",
      process_id: "p3",
      operation_id: `op${index}`,
    });
  }
  return records.map(jsonLine).join("");
}

async function interactionsScenario() {
  await chooseFiles([fakeFile("interactions.jsonl", interactionContent())]);
  changeValue("group-by", "");
  const initial = snapshot({
    firstRow: textOf(entryRows()[0]),
  });
  await inputValue("search", "mixedcase");
  const search = snapshot();
  await inputValue("search", "");
  changeValue("event-filter", "beta");
  const eventFilter = snapshot();
  changeValue("group-by", "operation_id");
  const groupedMissing = snapshot();
  changeValue("event-filter", "");
  changeValue("group-by", "");
  changeValue("time-order", "desc");
  const desc = snapshot();
  element("next").click();
  const descPageTwo = snapshot({ lastRow: rows().at(-1).text });
  changeValue("time-order", "asc");
  element("next").click();
  const pageTwo = snapshot();
  element("previous").click();
  await inputValue("search", "<script>");
  const xss = snapshot();
  await inputValue("search", "");
  toggleEntry(0);
  toggleEntry(1);
  toggleEntry(2);
  const compare = snapshot({
    differentFields: comparisonRows()
      .filter(row => row.className === "different")
      .map(row => row.field),
    sameObjectClass: comparisonRows()
      .find(row => row.field === "same_object")
      .className,
  });
  element("clear").click();
  await waitForLoaded();
  const cleared = snapshot();
  return {
    initial,
    search,
    eventFilter,
    groupedMissing,
    desc,
    descPageTwo,
    pageTwo,
    xss,
    compare,
    cleared,
  };
}

async function issueTruncationScenario() {
  const content = Array.from({ length: 101 }, () => "not json").join("\n");
  await chooseFiles([fakeFile("bad.jsonl", content)]);
  return snapshot();
}

const scenarios = {
  selectionLimit: selectionLimitScenario,
  declaredBoundary: declaredBoundaryScenario,
  actualOversized: actualOversizedScenario,
  readFailure: readFailureScenario,
  malformed: malformedScenario,
  entryLimit: entryLimitScenario,
  extensionOrdering: extensionOrderingScenario,
  interactions: interactionsScenario,
  issueTruncation: issueTruncationScenario,
};

const result = await scenarios[scenario]();
process.stdout.write(JSON.stringify(result));
"""


def run_browser_scenario(name: str) -> dict[str, Any]:
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required for log dashboard browser-script tests.")
    completed = subprocess.run(
        [node, "--input-type=module", "-", str(DASHBOARD), name],
        input=NODE_HARNESS,
        text=True,
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return json.loads(completed.stdout)


def test_selection_limit_uses_successful_read_sizes() -> None:
    result = run_browser_scenario("selectionLimit")
    assert result["status"] == (
        "Loaded 3 valid entries from 4 selected file(s). Review the input warnings. "
        "Re-select files to read updates."
    )
    assert result["entryCount"] == "3 / 3 entries"
    assert result["issues"] == [
        "adapter-2026-09-01.jsonl: exceeds the 60 MiB selection limit; "
        "file skipped. Select fewer files.",
    ]


def test_declared_per_file_size_boundary_is_enforced() -> None:
    result = run_browser_scenario("declaredBoundary")
    assert result["status"] == (
        "Loaded 1 valid entries from 2 selected file(s). Review the input warnings. "
        "Re-select files to read updates."
    )
    assert result["entryCount"] == "1 / 1 entries"
    assert result["issues"] == [
        "adapter-2026-09-01.jsonl: exceeds the 20 MiB per-file limit; file skipped.",
    ]


def test_actual_content_larger_than_declared_size_is_rejected_after_read() -> None:
    result = run_browser_scenario("actualOversized")
    assert result["status"] == (
        "Loaded 0 valid entries from 1 selected file(s). Review the input warnings. "
        "Re-select files to read updates."
    )
    assert result["entryCount"] == "0 / 0 entries"
    assert result["issues"] == [
        "adapter-2026-09-01.jsonl: contents exceed the file/selection size limit; "
        "file skipped.",
    ]


def test_read_failure_reports_error_and_keeps_other_files() -> None:
    result = run_browser_scenario("readFailure")
    assert result["status"] == (
        "Loaded 1 valid entries from 2 selected file(s). Review the input warnings. "
        "Re-select files to read updates."
    )
    assert result["entryCount"] == "1 / 1 entries"
    assert result["issues"] == [
        "adapter-2026-09-02.jsonl: could not read file (locked by another process). "
        "Re-select the folder/files.",
    ]


def test_malformed_lines_non_objects_bom_crlf_and_partial_records_warn() -> None:
    result = run_browser_scenario("malformed")
    assert result["entryCount"] == "2 / 2 entries"
    assert result["issueSummary"] == "6 input warning(s) - some data could not be loaded"
    assert result["issues"][:4] == [
        "mixed.jsonl:3: Each JSON line must be an object. "
        "(line skipped; it may be partially written).",
        "mixed.jsonl:4: Each JSON line must be an object. "
        "(line skipped; it may be partially written).",
        "mixed.jsonl:5: Each JSON line must be an object. "
        "(line skipped; it may be partially written).",
        "mixed.jsonl:6: Each JSON line must be an object. "
        "(line skipped; it may be partially written).",
    ]
    assert result["issues"][4].startswith("mixed.jsonl:7: ")
    assert result["issues"][4].endswith("(line skipped; it may be partially written).")
    assert result["issues"][5].startswith("mixed.jsonl:9: ")
    assert result["issues"][5].endswith("(line skipped; it may be partially written).")


def test_entry_limit_boundary_and_overflow_warning() -> None:
    result = run_browser_scenario("entryLimit")
    assert result["exact"]["entryCount"] == "50000 / 50000 entries"
    assert result["exact"]["issues"] == []
    assert result["exact"]["pageInfo"] == "Page 1 of 500"
    assert result["overflow"]["entryCount"] == "50000 / 50000 entries"
    assert result["overflow"]["issues"] == [
        "50,000-entry limit reached; remaining entries/files were not loaded. "
        "Select fewer files.",
    ]


def test_extension_filtering_ordering_and_all_selection() -> None:
    result = run_browser_scenario("extensionOrdering")
    assert [option["text"] for option in result["initial"]["fileOptions"]] == [
        "All matching log files",
        "adapter-2026-09-21.JSONL",
        "ADAPTER-2026-09-20.LOG",
        "adapter-2026-09-99.jsonl",
        "plain.ndjson",
    ]
    assert result["initial"]["fileCount"] == "4 / 4 log files"
    assert result["initial"]["entryCount"] == "1 / 1 entries"
    assert result["all"]["entryCount"] == "4 / 4 entries"
    assert result["all"]["status"].startswith("Loaded 4 valid entries from 4 selected file(s).")


def test_filters_grouping_order_pagination_comparison_xss_and_clear() -> None:
    result = run_browser_scenario("interactions")
    assert result["initial"]["entryCount"] == "105 / 105 entries"
    assert result["initial"]["pageInfo"] == "Page 1 of 2"
    assert result["initial"]["previousDisabled"] is True
    assert result["initial"]["nextDisabled"] is False
    assert "2026-09-20T00:00:01Zinteractions.jsonl:1" in result["initial"]["firstRow"]

    assert result["search"]["entryCount"] == "1 / 105 entries"
    assert "MiXeDCase" in result["search"]["rows"][0]["text"]

    assert result["eventFilter"]["entryCount"] == "1 / 105 entries"
    assert "beta" in result["eventFilter"]["rows"][0]["text"]

    assert result["groupedMissing"]["groupOptions"] == [
        "All groups",
        "Operation op1",
        "Operation op2",
        *[f"Operation op{index}" for index in range(3, 105)],
        "Unassigned Operation ID",
    ]
    assert result["groupedMissing"]["rows"][0]["text"] == (
        "Unassigned Operation ID - 1 matching entries"
    )

    assert result["desc"]["rows"][0]["text"].startswith(
        "2026-09-20T00:01:44.000Zinteractions.jsonl:105",
    )
    assert "Missing/invalid timestamp; sorted last." in result["descPageTwo"]["lastRow"]

    assert result["pageTwo"]["pageInfo"] == "Page 2 of 2"
    assert result["pageTwo"]["previousDisabled"] is False
    assert result["pageTwo"]["nextDisabled"] is True

    assert result["xss"]["entryCount"] == "1 / 105 entries"
    assert "<script>alert(1)</script><b>x</b>" in result["xss"]["rows"][0]["text"]

    assert result["compare"]["notice"] == (
        "Select at most two entries. Uncheck a selected row or clear the comparison first."
    )
    assert result["compare"]["compareSummary"] == (
        "Comparing two entries. Highlighted fields differ; selection remains visible even "
        "if a row is filtered out."
    )
    assert result["compare"]["differentFields"] == [
        "Plan type (derived)",
        "SQL (derived)",
        "timestamp",
        "event",
        "operation_id",
        "mixed",
        "plan",
    ]
    assert result["compare"]["sameObjectClass"] == ""

    assert result["cleared"]["status"] == (
        "No matching log files. Choose a folder/files or change the filename filter."
    )
    assert result["cleared"]["entryCount"] == "0 / 0 entries"
    assert result["cleared"]["fileCount"] == "0 / 0 log files"
    assert result["cleared"]["issuesHidden"] is True
    assert result["cleared"]["notice"] == ""


def test_issue_list_truncates_after_100_warnings() -> None:
    result = run_browser_scenario("issueTruncation")
    assert result["issueSummary"] == "101 input warning(s) - some data could not be loaded"
    assert len(result["issues"]) == 101
    assert result["issues"][-1] == "1 additional warnings omitted from this list."


def test_dashboard_script_uses_text_safe_dom_apis() -> None:
    script = re.findall(r"<script\b[^>]*>([\s\S]*?)</script>", DASHBOARD.read_text())[-1]
    forbidden = [
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
        "new Function",
    ]
    assert [token for token in forbidden if token in script] == []
