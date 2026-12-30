"""Verification suite for Milestone M7 interactive onboarding HTML guide (site/)."""
from __future__ import annotations

import json
import re
import shutil
import subprocess
import tomllib
from html.parser import HTMLParser
from pathlib import Path

import jsonschema
import pytest
import yaml

from lineage.ci import validate_config

ROOT = Path(__file__).resolve().parent.parent
SITE_DIR = ROOT / "site"
GUIDE_HTML = SITE_DIR / "lineage-onboarding-guide.html"
INDEX_HTML = SITE_DIR / "index.html"
FIVE_PARTS_HTML = SITE_DIR / "lineage-in-five-parts.html"
ATLAS_JS = SITE_DIR / "assets" / "atlas.js"
ATLAS_DATA_JS = SITE_DIR / "assets" / "atlas-data.js"
CORE_JS = SITE_DIR / "assets" / "onboarding-core.js"
APP_JS = SITE_DIR / "assets" / "onboarding-app.js"
ONBOARDING_CSS = SITE_DIR / "assets" / "onboarding.css"
SCHEMA_PATH = ROOT / "factory/specs/build-collection/interfaces/lineage-repo.schema.json"
PYPROJECT_PATH = ROOT / "pyproject.toml"
PARAMS_PATH = ROOT / "factory/parameters.yaml"
VALID_FIXTURES = [
    ROOT / "fixtures/otel-demo-3.1.0/onboarding/opentelemetry-demo.lineage.yaml",
    ROOT / "fixtures/otel-demo-3.1.0/onboarding/otel-orders-dbt.lineage.yaml",
]
INVALID_DIR = ROOT / "fixtures/otel-demo-3.1.0/onboarding/invalid"

NODE_BIN = shutil.which("node") or "/opt/homebrew/bin/node"


class _HtmlAuditParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.tags: list[tuple[str, dict[str, str | None]]] = []
        self.ids: set[str] = set()
        self.headings: list[int] = []
        self.links: list[str] = []
        self.inline_handlers: list[tuple[str, str]] = []
        self.labels_for: set[str] = set()
        self.labels_for_list: list[str] = []
        self.controls: list[tuple[str, str | None, bool]] = []
        self.tabs: list[dict[str, str | None]] = []
        self.tabpanels: list[dict[str, str | None]] = []
        self.copy_buttons: list[dict[str, str | None]] = []
        self._label_depth = 0
        self._in_button = False
        self._button_has_status_child = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        self.tags.append((tag, attr_map))
        if "id" in attr_map and attr_map["id"]:
            self.ids.add(attr_map["id"])
        for k in attr_map:
            if k.lower().startswith("on"):
                self.inline_handlers.append((tag, k))
        if re.fullmatch(r"h[1-6]", tag):
            self.headings.append(int(tag[1]))
        if tag == "a" and attr_map.get("href"):
            self.links.append(attr_map["href"] or "")
        if tag == "label":
            self._label_depth += 1
            if attr_map.get("for"):
                self.labels_for.add(attr_map["for"] or "")
                self.labels_for_list.append(attr_map["for"] or "")
        if tag in {"input", "select", "textarea"} and attr_map.get("type") != "hidden":
            self.controls.append((tag, attr_map.get("id"), self._label_depth > 0))
        if attr_map.get("role") == "tab":
            self.tabs.append(attr_map)
        if attr_map.get("role") == "tabpanel":
            self.tabpanels.append(attr_map)
        if tag == "button":
            self._in_button = True
            if attr_map.get("command") == "--copy":
                self.copy_buttons.append(attr_map)
        if self._in_button and attr_map.get("role") == "status":
            self._button_has_status_child = True

    def handle_endtag(self, tag: str) -> None:
        if tag == "label" and self._label_depth > 0:
            self._label_depth -= 1
        if tag == "button":
            self._in_button = False


def _parse_html(path: Path) -> _HtmlAuditParser:
    parser = _HtmlAuditParser()
    parser.feed(path.read_text(encoding="utf-8"))
    parser.close()
    return parser


def _run_node(script: str) -> dict:
    proc = subprocess.run(
        [NODE_BIN, "-e", script],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Node failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    return json.loads(proc.stdout)


def test_required_assets_exist() -> None:
    for path in (GUIDE_HTML, INDEX_HTML, ONBOARDING_CSS, CORE_JS, APP_JS):
        assert path.is_file(), f"Missing M7 deliverable: {path}"


@pytest.mark.parametrize("html_path", [GUIDE_HTML, INDEX_HTML, FIVE_PARTS_HTML])
def test_html5_structure_landmarks_headings_and_accessibility(html_path: Path) -> None:
    raw = html_path.read_text(encoding="utf-8")
    assert raw.lstrip().startswith("<!DOCTYPE html>"), f"{html_path.name} must start with <!DOCTYPE html>"

    parsed = _parse_html(html_path)
    tag_names = [t for t, _ in parsed.tags]

    # Required document tags & meta tags
    html_tags = [a for t, a in parsed.tags if t == "html"]
    assert html_tags and html_tags[0].get("lang") == "en"
    metas = [a for t, a in parsed.tags if t == "meta"]
    assert any(m.get("charset", "").lower() == "utf-8" for m in metas)
    assert any(m.get("name") == "viewport" for m in metas)
    assert any(m.get("name") == "color-scheme" and m.get("content") == "light dark" for m in metas)

    # Landmarks
    for landmark in ("header", "nav", "main", "footer"):
        assert landmark in tag_names, f"{html_path.name} missing <{landmark}> landmark"

    # Skip link -> #main-content
    assert "main-content" in parsed.ids
    assert "#main-content" in parsed.links

    # Single h1 & sequential heading hierarchy (no skipped levels)
    assert parsed.headings.count(1) == 1, f"{html_path.name} must have exactly one <h1>"
    for prev, curr in zip(parsed.headings, parsed.headings[1:]):
        assert curr <= prev + 1, f"{html_path.name} skipped heading level: h{prev} -> h{curr}"

    # Form control labeling (and zero duplicate <label for="..."> associations)
    for ctrl_tag, ctrl_id, inside_label in parsed.controls:
        assert inside_label or (ctrl_id and ctrl_id in parsed.labels_for), (
            f"{html_path.name}: <{ctrl_tag} id={ctrl_id!r}> missing associated <label for>"
        )
    dups = [fid for fid in parsed.labels_for_list if parsed.labels_for_list.count(fid) > 1]
    assert not dups, f"{html_path.name}: duplicate <label for> associations: {sorted(set(dups))}"

    # Zero inline event handlers
    assert parsed.inline_handlers == [], f"{html_path.name} has inline handlers: {parsed.inline_handlers}"


def test_guide_tabs_and_copy_buttons_follow_modern_web_guidance() -> None:
    parsed = _parse_html(GUIDE_HTML)
    assert len(parsed.tabs) == 7
    assert parsed.tabs[0].get("aria-selected") == "true"
    assert all("aria-controls" not in t for t in parsed.tabs), "Tabs must avoid aria-controls per guidance"

    assert len(parsed.tabpanels) == 7
    assert "hidden" not in parsed.tabpanels[0]
    for panel in parsed.tabpanels[1:]:
        assert panel.get("hidden") == "until-found"

    assert len(parsed.copy_buttons) >= 5
    for btn in parsed.copy_buttons:
        target = btn.get("commandfor")
        assert target and target in parsed.ids, f"copy button references missing target {target!r}"
    assert not parsed._button_has_status_child, "Live status region must sit outside <button>"


def test_site_cross_links_and_fragments_resolve() -> None:
    expected_pages = {
        "lineage-onboarding-guide.html",
        "lineage-starter-kit.html",
        "lineage-components.html",
        "lineage-plan-walkthrough.html",
        "lineage-readiness-brief.html",
        "element-lineage-blueprint.html",
    }

    parsed_cache: dict[Path, _HtmlAuditParser] = {}
    for page in (INDEX_HTML, GUIDE_HTML):
        parsed = _parse_html(page)
        linked_files = {href.split("#", 1)[0] for href in parsed.links if not href.startswith("#")}
        assert expected_pages.issubset(linked_files), f"{page.name} missing sibling links: {expected_pages - linked_files}"

        for href in parsed.links:
            if href.startswith(("http://", "https://", "mailto:")):
                continue
            target_part, _, frag = href.partition("#")
            target_file = page if not target_part else (SITE_DIR / target_part)
            assert target_file.is_file(), f"Broken link {href!r} in {page.name}"
            if frag:
                target_parsed = parsed_cache.setdefault(target_file, _parse_html(target_file))
                prefix = ROUTED_FRAGMENTS.get(target_file.name)
                assert frag in target_parsed.ids or (prefix and prefix + frag in target_parsed.ids), (
                    f"Broken fragment #{frag} on {target_file.name} from {page.name}"
                )


def test_zero_dangerous_dom_sinks() -> None:
    sink_pattern = re.compile(r"\b(?:innerHTML|outerHTML|document\.write|eval\s*\()")
    for path in (CORE_JS, APP_JS, GUIDE_HTML, INDEX_HTML, FIVE_PARTS_HTML, ATLAS_JS, ATLAS_DATA_JS):
        content = path.read_text(encoding="utf-8")
        matches = sink_pattern.findall(content)
        assert not matches, f"Forbidden DOM sink(s) {matches} found in {path}"


def test_node_syntax_check() -> None:
    for js_file in (CORE_JS, APP_JS, ATLAS_JS, ATLAS_DATA_JS):
        proc = subprocess.run([NODE_BIN, "--check", str(js_file)], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"node --check failed for {js_file}: {proc.stderr}"


def test_onboarding_core_schema_extractor_and_fixture_parity() -> None:
    repo_schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    pyproject = tomllib.loads(PYPROJECT_PATH.read_text(encoding="utf-8"))
    params = yaml.safe_load(PARAMS_PATH.read_text(encoding="utf-8"))

    valid_payloads = {p.name: yaml.safe_load(p.read_text(encoding="utf-8")) for p in VALID_FIXTURES}
    invalid_payloads = {
        p.name: {
            "data": yaml.safe_load(p.read_text(encoding="utf-8")),
            "ci_errors": validate_config(yaml.safe_load(p.read_text(encoding="utf-8"))),
        }
        for p in sorted(INVALID_DIR.glob("*.lineage.yaml"))
    }

    node_script = f"""
const core = require({json.dumps(str(CORE_JS))});
const validInputs = {json.dumps(valid_payloads)};
const invalidInputs = {json.dumps(invalid_payloads)};

const validResults = {{}};
for (const [name, cfg] of Object.entries(validInputs)) {{
  validResults[name] = core.validateLineageConfig(cfg);
}}
const invalidResults = {{}};
for (const [name, entry] of Object.entries(invalidInputs)) {{
  invalidResults[name] = core.validateLineageConfig(entry.data);
}}

const generatedYamls = {{}};
for (const key of ["opentelemetry-demo", "otel-orders-dbt", "payments-minimal"]) {{
  generatedYamls[key] = core.generateLineageYaml(core.PRESETS[key].config);
}}

const simProposedBlock = core.simulatePipeline({{
  stage: "proposed", health: "healthy", gateMode: "block", changeCase: "c1_retype_confirmed"
}});
const simProposedWarn = core.simulatePipeline({{
  stage: "proposed", health: "healthy", gateMode: "warn", changeCase: "c1_retype_confirmed"
}});
const simCandidateOnly = core.simulatePipeline({{
  stage: "proposed", health: "healthy", gateMode: "block", changeCase: "c1_retype_candidate"
}});
const simUnavailable = core.simulatePipeline({{
  stage: "proposed", health: "unavailable", gateMode: "block", changeCase: "c1_retype_confirmed"
}});
const simDisputed = core.simulatePipeline({{
  stage: "proposed", health: "healthy", gateMode: "warn", changeCase: "c1_retype_confirmed", disputed: true
}});
const simMerged = core.simulatePipeline({{
  stage: "merged", health: "healthy", gateMode: "block", changeCase: "safe_additive"
}});
const recTest = core.recommendExtractors({{
  languages: ["go", "rust"], schemas: ["protobuf", "avro"], projects: ["dbt"], includeModelAssisted: false
}});

process.stdout.write(JSON.stringify({{
  schemaConstraints: core.SCHEMA_CONSTRAINTS,
  extractorCatalog: core.EXTRACTOR_CATALOG,
  excludedExtractors: core.EXCLUDED_EXTRACTORS,
  validResults,
  invalidResults,
  generatedYamls,
  simProposedBlock,
  simProposedWarn,
  simCandidateOnly,
  simUnavailable,
  simDisputed,
  simMerged,
  recTest,
}}));
"""
    out = _run_node(node_script)

    # 1. Exact schema parity
    sc = out["schemaConstraints"]
    assert sc["extractorNames"] == repo_schema["$defs"]["extractorName"]["enum"]
    assert sc["languages"] == repo_schema["properties"]["services"]["items"]["properties"]["language"]["enum"]
    assert sc["schemaKinds"] == repo_schema["properties"]["schemas"]["items"]["properties"]["kind"]["enum"]
    assert sc["projectKinds"] == repo_schema["properties"]["projects"]["items"]["properties"]["kind"]["enum"]

    # 2. Exact registered extractor parity (10 registered + avro reserved + stub CLI-only)
    reg_eps = set(pyproject["project"]["entry-points"]["lineage_ci.extractors"].keys())
    conf_eps = set(pyproject["project"]["entry-points"]["lineage_ci.conformance"].keys())
    assert reg_eps == conf_eps
    assert len(reg_eps) == 10

    js_registered = {e["name"]: e for e in out["extractorCatalog"] if e["status"] == "registered"}
    assert set(js_registered.keys()) == reg_eps

    for name, entry in js_registered.items():
        if name in {"protobuf", "ef-core-orm"}:
            assert entry["floorPrecision"] == params["baseline_accuracy"]["deterministic_hops"]["precision"]
            assert entry["floorRecall"] == params["baseline_accuracy"]["deterministic_hops"]["recall"]
        elif name == "model-assisted":
            assert entry["floorPrecision"] == 0.8
            assert entry["floorRecall"] == 0.0
        else:
            assert entry["floorPrecision"] == params["baseline_accuracy"]["per_hop_default"]["precision"]
            assert entry["floorRecall"] == params["baseline_accuracy"]["per_hop_default"]["recall"]

    reserved = [e for e in out["extractorCatalog"] if e["status"] == "schema-reserved"]
    assert [e["name"] for e in reserved] == ["avro"]
    assert any(e["name"] == "js-service-fields" for e in out["excludedExtractors"])

    # 3. Valid fixtures pass
    for name, res in out["validResults"].items():
        assert res["valid"] is True, f"Expected {name} to validate cleanly, got {res}"
        assert res["errors"] == []

    # 4. Invalid fixtures fail with exact ci.py diagnostic message
    assert len(out["invalidResults"]) == 5
    for name, res in out["invalidResults"].items():
        assert res["valid"] is False, f"Expected {name} to fail"
        ci_msgs = invalid_payloads[name]["ci_errors"]
        assert ci_msgs, f"ci.py reported no error for {name}"
        assert set(ci_msgs).issubset(set(res["messages"])), (
            f"{name}: JS messages {res['messages']} missing ci.py diagnostics {ci_msgs}"
        )

    # 5. Generated YAML round-trips cleanly through PyYAML + Draft202012Validator + ci.validate_config
    validator = jsonschema.Draft202012Validator(repo_schema)
    for preset_key, yaml_text in out["generatedYamls"].items():
        loaded = yaml.safe_load(yaml_text)
        schema_errors = list(validator.iter_errors(loaded))
        assert schema_errors == [], f"{preset_key} failed JSON schema: {schema_errors}"
        ci_errors = validate_config(loaded)
        assert ci_errors == [], f"{preset_key} failed ci.validate_config: {ci_errors}"

    # 6. Simulator invariants
    assert out["simProposedBlock"]["exitCode"] == 1
    assert out["simProposedBlock"]["mergeBlocked"] is True
    assert out["simProposedBlock"]["gateResult"]["qualityAssertions"][0]["type"] == "QUALITY_ASSERTION"
    assert out["simProposedWarn"]["exitCode"] == 0
    assert out["simProposedWarn"]["mergeBlocked"] is False
    assert out["simCandidateOnly"]["exitCode"] == 0
    assert out["simUnavailable"]["exitCode"] == 0
    assert out["simUnavailable"]["outcome"] == "unavailable"
    assert "lineage check unavailable" in out["simUnavailable"]["commentJson"]["message"]
    assert out["simDisputed"]["disputeResult"]["state"] == "disputed"
    assert out["simDisputed"]["disputeResult"]["confidence"] == 0.5
    assert out["simMerged"]["mergedStateMutated"] is True
    assert out["recTest"]["reserved"][0]["name"] == "avro"
    assert any(g["technology"] == "rust" for g in out["recTest"]["statedGaps"])


def test_onboarding_app_executes_in_node_vm_dom_harness() -> None:
    """Mount the real guide IDs/controls inside a lightweight Node DOM VM and exercise onboarding-app.js."""
    harness_script = f"""
const fs = require("fs");
const vm = require("vm");
const core = require({json.dumps(str(CORE_JS))});
const appCode = fs.readFileSync({json.dumps(str(APP_JS))}, "utf8");

class FakeClassList {{
  constructor(el) {{ this.el = el; this._set = new Set(); }}
  add(c) {{ this._set.add(c); }}
  remove(c) {{ this._set.delete(c); }}
  contains(c) {{ return this._set.has(c); }}
}}

class FakeElement {{
  constructor(tag, id = "") {{
    this.tagName = tag.toUpperCase();
    this.attrs = {{}};
    if (id) this.attrs.id = id;
    this.children = [];
    this.parentElement = null;
    this.listeners = {{}};
    this.classList = new FakeClassList(this);
    this._text = "";
    this.value = "";
    this.checked = false;
  }}
  set id(v) {{ this.attrs.id = v; }}
  get id() {{ return this.attrs.id || ""; }}
  set className(v) {{
    this.attrs.class = v;
    this.classList._set = new Set(String(v).split(/\\s+/).filter(Boolean));
  }}
  get className() {{ return this.attrs.class || ""; }}
  set textContent(v) {{
    this._text = String(v);
    this.children = [];
  }}
  get textContent() {{
    if (this.children.length === 0) return this._text;
    return this._text + this.children.map(c => c.textContent).join("");
  }}
  setAttribute(k, v) {{
    this.attrs[k] = String(v);
    if (k === "class") this.className = v;
  }}
  getAttribute(k) {{ return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }}
  removeAttribute(k) {{ delete this.attrs[k]; }}
  hasAttribute(k) {{ return Object.prototype.hasOwnProperty.call(this.attrs, k); }}
  appendChild(child) {{
    child.parentElement = this;
    this.children.push(child);
    return child;
  }}
  replaceChildren(...nodes) {{
    this._text = "";
    this.children = [];
    nodes.forEach(n => {{
      if (typeof n === "string") {{
        this.appendChild(new FakeText(n));
      }} else if (n) {{
        this.appendChild(n);
      }}
    }});
  }}
  addEventListener(type, fn) {{
    (this.listeners[type] = this.listeners[type] || []).push(fn);
  }}
  dispatchEvent(ev) {{
    ev.target = ev.target || this;
    ev.preventDefault = ev.preventDefault || (() => {{}});
    let cur = this;
    let reachedDoc = false;
    while (cur) {{
      if (cur === doc) reachedDoc = true;
      (cur.listeners[ev.type] || []).forEach(fn => fn(ev));
      cur = cur.parentElement;
    }}
    if (!reachedDoc) {{
      (docListeners[ev.type] || []).forEach(fn => fn(ev));
    }}
  }}
  closest(sel) {{
    let cur = this;
    while (cur) {{
      if (matchesSelector(cur, sel)) return cur;
      cur = cur.parentElement;
    }}
    return null;
  }}
  querySelector(sel) {{
    return this.querySelectorAll(sel)[0] || null;
  }}
  querySelectorAll(sel) {{
    const out = [];
    const walk = (node) => {{
      for (const ch of node.children) {{
        if (matchesSelector(ch, sel)) out.push(ch);
        walk(ch);
      }}
    }};
    walk(this);
    return out;
  }}
  focus() {{ this._focused = true; }}
}}

class FakeText {{
  constructor(text) {{ this.textContent = String(text); this.children = []; }}
}}

function matchesSelector(el, sel) {{
  if (!el || !el.attrs) return false;
  if (sel === '[role="tab"]') return el.getAttribute("role") === "tab";
  if (sel === '[role="status"]') return el.getAttribute("role") === "status";
  if (sel === 'button[data-wave-filter]') return el.tagName === "BUTTON" && el.hasAttribute("data-wave-filter");
  if (sel === 'button[data-preset]') return el.tagName === "BUTTON" && el.hasAttribute("data-preset");
  if (sel === 'button[data-ext-filter]') return el.tagName === "BUTTON" && el.hasAttribute("data-ext-filter");
  if (sel === 'button[data-sq]') return el.tagName === "BUTTON" && el.hasAttribute("data-sq");
  if (sel === 'button[command="--copy"]') return el.tagName === "BUTTON" && el.getAttribute("command") === "--copy";
  if (sel === "input[type='checkbox']:checked") return el.tagName === "INPUT" && el.getAttribute("type") === "checkbox" && el.checked;
  return false;
}}

const byId = new Map();
function make(tag, id, attrs = {{}}) {{
  const e = new FakeElement(tag, id);
  Object.entries(attrs).forEach(([k, v]) => e.setAttribute(k, v));
  if (id) byId.set(id, e);
  return e;
}}

const body = make("body");
const docEl = make("html");
const docListeners = {{}};
const doc = {{
  documentElement: docEl,
  body: body,
  readyState: "complete",
  createElement: (t) => new FakeElement(t),
  createTextNode: (t) => new FakeText(t),
  getElementById: (id) => byId.get(id) || null,
  addEventListener: (t, fn) => {{ (docListeners[t] = docListeners[t] || []).push(fn); }},
  dispatchEvent: (ev) => {{ (docListeners[ev.type] || []).forEach(fn => fn(ev)); }},
}};

// Mount essential interactive nodes mirroring lineage-onboarding-guide.html
const themeBtn = make("button", "btn-theme-toggle");
const waveBar = make("div", "wave-filter-bar");
["all", "w0-1", "w2", "w3", "w5"].forEach(w => waveBar.appendChild(make("button", "", {{ "data-wave-filter": w }})));
const waveGrid = make("div", "wave-ledger-grid");

const tablist = make("div", "steps-tablist", {{ role: "tablist" }});
const panels = [];
for (let i = 0; i < 7; i++) {{
  tablist.appendChild(make("button", "step-tab-" + i, {{ role: "tab", "aria-selected": i === 0 ? "true" : "false" }}));
  const p = make("div", "step-panel-" + i, {{ role: "tabpanel" }});
  if (i > 0) p.setAttribute("hidden", "until-found");
  panels.push(p);
}}
const tierCovered = make("button", "tier-covered");
const tierCertified = make("button", "tier-certified");
const levelNote = make("p", "level-note");

const chkList = make("ul", "checklist-items");
const chkProg = make("progress", "checklist-progress");
const chkStatus = make("span", "checklist-status");
const chkReset = make("button", "btn-checklist-reset");

const sqQs = make("div", "selfcheck-questions");
const sqRes = make("div", "selfcheck-result");
const sqClear = make("button", "btn-selfcheck-clear");
const sqEx = make("button", "btn-selfcheck-example");

const presetBar = make("div", "preset-bar");
const presetInvalidBtn = make("button", "", {{ "data-preset": "invalid-missing-owner" }});
const presetOtelBtn = make("button", "", {{ "data-preset": "opentelemetry-demo" }});
presetBar.appendChild(presetInvalidBtn);
presetBar.appendChild(presetOtelBtn);

const cfgRepo = make("input", "cfg-repository", {{ "data-hint-id": "hint-cfg-repository" }});
const cfgEnv = make("input", "cfg-environment", {{ "data-hint-id": "hint-cfg-environment" }});
const cfgOwner = make("input", "cfg-owner", {{ "data-hint-id": "hint-cfg-owner" }});
const cfgMax = make("input", "cfg-max-minutes", {{ "data-hint-id": "hint-cfg-max-minutes" }});
const cfgReuse = make("input", "cfg-reuse-artifacts", {{ type: "checkbox" }});
const cfgExclude = make("input", "cfg-exclude");
make("span", "err-cfg-owner", {{ hidden: "" }});
make("span", "err-cfg-repository", {{ hidden: "" }});
make("span", "err-cfg-environment", {{ hidden: "" }});
make("span", "err-cfg-max-minutes", {{ hidden: "" }});
make("div", "services-list");
make("div", "schemas-list");
make("div", "projects-list");
const yamlCode = make("code", "generated-yaml-code");
const valPanel = make("div", "validation-panel");
make("div", "builder-live-announcer");
make("tbody", "extractor-table-body");
make("div", "extractor-filter-bar");
make("div", "rec-signals");
make("div", "rec-summary");

const copyWrap = make("div", "copy-wrap");
const copyBtn = make("button", "btn-copy-yaml", {{ command: "--copy", commandfor: "generated-yaml-code" }});
const copyTip = make("span", "copy-tip", {{ role: "status" }});
copyWrap.appendChild(copyBtn);
copyWrap.appendChild(copyTip);
body.appendChild(copyWrap);

const simStage = make("select", "sim-stage"); simStage.value = "proposed";
const simHealth = make("select", "sim-health"); simHealth.value = "healthy";
const simGate = make("select", "sim-gate-mode"); simGate.value = "block";
const simCase = make("select", "sim-change-case"); simCase.value = "c1_retype_confirmed";
const simVer = make("input", "sim-version-bumped"); simVer.checked = false;
const simSign = make("input", "sim-sign-offs"); simSign.checked = false;
const simDisp = make("input", "sim-disputed"); simDisp.checked = false;
const simManifest = make("pre", "sim-manifest-out");
const simGateOut = make("pre", "sim-gate-out");
const simCommentOut = make("pre", "sim-comment-out");
const simAlertsOut = make("pre", "sim-alerts-out");
const simDisputeOut = make("pre", "sim-dispute-out");

let clipboardWritten = "";
const storage = new Map();
const sandbox = {{
  document: doc,
  LineageOnboardingCore: core,
  localStorage: {{
    getItem: (k) => storage.has(k) ? storage.get(k) : null,
    setItem: (k, v) => storage.set(k, String(v)),
    removeItem: (k) => storage.delete(k),
  }},
  navigator: {{
    clipboard: {{
      writeText: (txt) => {{ clipboardWritten = txt; return Promise.resolve(); }}
    }}
  }},
  setTimeout,
  clearTimeout,
  Promise,
}};
sandbox.globalThis = sandbox;
sandbox.window = sandbox;

vm.runInNewContext(appCode, sandbox);

// Exercise interactions
// 1. Tab keyboard navigation: ArrowRight -> Step 1, End -> Step 6
tablist.dispatchEvent({{ type: "keydown", key: "ArrowRight" }});
const step1Selected = byId.get("step-tab-1").getAttribute("aria-selected");
const step0HiddenAfterArrow = byId.get("step-panel-0").getAttribute("hidden");
const step1HiddenAfterArrow = byId.get("step-panel-1").getAttribute("hidden");

// 2. Preset switch to invalid-missing-owner -> validation panel reports owner error
presetBar.dispatchEvent({{ type: "click", target: presetInvalidBtn }});
const invalidPanelText = valPanel.textContent;
const ownerAriaInvalid = cfgOwner.getAttribute("aria-invalid");

// 3. Preset switch to opentelemetry-demo -> YAML updates & valid
presetBar.dispatchEvent({{ type: "click", target: presetOtelBtn }});
const otelValidText = valPanel.textContent;
const otelYaml = yamlCode.textContent;

// 4. Simulator switch to unavailable -> exitCode 0
simHealth.value = "unavailable";
simHealth.dispatchEvent({{ type: "change" }});
const simUnavailableText = simGateOut.textContent;

// 5. Copy button click fallback -> updates role="status" tip twice with dedup nbsp
copyBtn.dispatchEvent({{ type: "click", target: copyBtn }});
Promise.resolve().then(() => {{
  const tip1 = copyTip.textContent;
  copyBtn.dispatchEvent({{ type: "click", target: copyBtn }});
  Promise.resolve().then(() => {{
    const tip2 = copyTip.textContent;
    process.stdout.write(JSON.stringify({{
      waveCardsCount: waveGrid.children.length,
      waveExampleCount: waveGrid.children.filter((card) =>
        card.children.some((c) => c.tagName === "DETAILS" && c.children[0] && c.children[0].tagName === "SUMMARY")
      ).length,
      checklistCount: chkList.children.length,
      checklistExplainCount: chkList.children.filter((li) =>
        li.children.length === 2 && li.children[0].tagName === "LABEL" && li.children[1].tagName === "DETAILS"
      ).length,
      chk10Text: chkList.children[9] ? chkList.children[9].textContent : "",
      step1Selected,
      step0HiddenAfterArrow,
      step1HiddenAfterArrow,
      invalidPanelText,
      ownerAriaInvalid,
      otelValidText,
      hasOtelRepoInYaml: otelYaml.includes("repository: opentelemetry-demo"),
      simUnavailableExitZero: simUnavailableText.includes('"exitCode": 0'),
      clipboardUpdated: clipboardWritten.includes("repository: opentelemetry-demo"),
      tip1,
      tip2,
      copyBtnNotDisabled: !copyBtn.hasAttribute("disabled"),
    }}));
  }});
}});
"""
    out = _run_node(harness_script)
    assert out["waveCardsCount"] == 4
    assert out["waveExampleCount"] == 4
    assert out["checklistCount"] == 10
    assert out["checklistExplainCount"] == 10
    assert "Why: " in out["chk10Text"] and "Example: " in out["chk10Text"]
    assert ">= 90% precision and recall" in out["chk10Text"]
    assert out["step1Selected"] == "true"
    assert out["step0HiddenAfterArrow"] == "until-found"
    assert out["step1HiddenAfterArrow"] is None
    assert "owner: add this required field" in out["invalidPanelText"]
    assert out["ownerAriaInvalid"] == "true"
    assert "configuration valid" in out["otelValidText"]
    assert out["hasOtelRepoInYaml"] is True
    assert out["simUnavailableExitZero"] is True
    assert out["clipboardUpdated"] is True
    assert out["tip1"] == "Copied"
    assert out["tip2"] == "Copied\u00A0"
    assert out["copyBtnNotDisabled"] is True


def test_yaml_scalar_round_trips_and_empty_sections() -> None:
    """YAML 1.1 scalars and explicit empty section arrays round-trip cleanly through yaml.safe_load + validate_config."""
    scalars = [
        "+123",
        "+1.5",
        "-1.5",
        ".inf",
        "+.inf",
        "-.inf",
        ".Inf",
        ".INF",
        ".nan",
        ".NaN",
        ".NAN",
        "0x10",
        "0o10",
        "0b101",
        "1_000",
        "123e4",
        "y",
        "Y",
        "n",
        "N",
        "yes",
        "no",
        "on",
        "off",
        "true",
        "false",
        "null",
        "~",
        "2026-11-29",
        "a:b",
        "a#b",
        "*glob",
        "{a,b}/*.py",
    ]
    cfg_scalars = {
        "version": 1,
        "repository": "my-repo",
        "environment": "prod",
        "owner": "team-core",
        "services": [{"name": "checkout", "path": "src/checkout"}],
        "exclude": scalars,
    }
    cfg_empty_services = {
        "version": 1,
        "repository": "my-repo",
        "environment": "prod",
        "owner": "team-core",
        "services": [],
    }
    node_script = f"""
const core = require({json.dumps(str(CORE_JS))});
process.stdout.write(JSON.stringify({{
  yamlScalars: core.generateLineageYaml({json.dumps(cfg_scalars)}),
  yamlEmptyServices: core.generateLineageYaml({json.dumps(cfg_empty_services)}),
  parsedGlobs: core.parseExcludeGlobs("{{a,b}}/*.py, test/**"),
}}));
"""
    out = _run_node(node_script)
    assert out["parsedGlobs"] == ["{a,b}/*.py", "test/**"]

    loaded_scalars = yaml.safe_load(out["yamlScalars"])
    assert loaded_scalars["exclude"] == scalars
    for item in loaded_scalars["exclude"]:
        assert isinstance(item, str), f"Expected str, got {type(item)}: {item!r}"
    assert validate_config(loaded_scalars) == []

    loaded_empty = yaml.safe_load(out["yamlEmptyServices"])
    assert loaded_empty["services"] == []
    assert validate_config(loaded_empty) == []


def test_validator_parity_with_lineage_ci_adversarial_cases() -> None:
    """JS validateLineageConfig matches Python lineage.ci.validate_config on all adversarial edge cases."""
    base = {
        "version": 1,
        "repository": "my-repo",
        "environment": "prod",
        "owner": "team-core",
        "services": [{"name": "checkout", "path": "src/checkout"}],
    }
    cases = {
        "empty_services_array": {**base, "services": []},
        "empty_all_sections": {**base, "services": [], "schemas": [], "projects": []},
        "missing_all_sections": {"version": 1, "repository": "my-repo", "environment": "prod", "owner": "team-core"},
        "schema_artifact_empty": {**base, "schemas": [{"kind": "protobuf", "path": "pb/a.proto", "artifact": ""}]},
        "project_artifact_empty": {**base, "projects": [{"kind": "dbt", "path": "dbt", "artifact": ""}]},
        "max_minutes_string_3": {**base, "build": {"max_minutes": "3"}},
        "max_minutes_array": {**base, "build": {"max_minutes": []}},
        "svc_lang_empty": {**base, "services": [{"name": "checkout", "path": "src/checkout", "language": ""}]},
        "svc_owner_empty": {**base, "services": [{"name": "checkout", "path": "src/checkout", "owner": ""}]},
        "svc_path_empty": {**base, "services": [{"name": "checkout", "path": ""}]},
        "version_empty": {**base, "version": ""},
        "path_backslash": {**base, "services": [{"name": "checkout", "path": "src\\checkout"}]},
        "path_traversal": {**base, "services": [{"name": "checkout", "path": "../etc/passwd"}]},
        "path_absolute": {**base, "services": [{"name": "checkout", "path": "/etc/passwd"}]},
        "path_nul": {**base, "services": [{"name": "checkout", "path": "a\x00b"}]},
        "dup_extractors": {**base, "services": [{"name": "checkout", "path": "src/checkout", "extractors": ["protobuf", "protobuf"]}]},
    }
    node_script = f"""
const core = require({json.dumps(str(CORE_JS))});
const cases = {json.dumps(cases)};
const results = {{}};
for (const [k, cfg] of Object.entries(cases)) {{
  results[k] = core.validateLineageConfig(cfg);
}}
process.stdout.write(JSON.stringify(results));
"""
    js_results = _run_node(node_script)
    for name, cfg in cases.items():
        py_msgs = validate_config(cfg)
        js_msgs = js_results[name]["messages"]
        assert js_msgs == py_msgs, f"Parity mismatch on {name}: JS={js_msgs!r} vs PY={py_msgs!r}"
        assert js_results[name]["valid"] is (len(py_msgs) == 0), f"Valid flag mismatch on {name}"


def test_simulator_merged_must_not_flow_block() -> None:
    """An active must_not_flow violation blocks in every gate mode (D41, G1 amendment 4); fail-open still wins."""
    node_script = f"""
const core = require({json.dumps(str(CORE_JS))});
process.stdout.write(JSON.stringify({{
  mergedBlockMnf: core.simulatePipeline({{
    stage: "merged", health: "healthy", gateMode: "block", changeCase: "must_not_flow"
  }}),
  mergedWarnMnf: core.simulatePipeline({{
    stage: "merged", health: "healthy", gateMode: "warn", changeCase: "must_not_flow"
  }}),
  mergedObserveMnf: core.simulatePipeline({{
    stage: "merged", health: "healthy", gateMode: "observe", changeCase: "must_not_flow"
  }}),
  mergedUnavailBlockMnf: core.simulatePipeline({{
    stage: "merged", health: "unavailable", gateMode: "block", changeCase: "must_not_flow"
  }}),
}}));
"""
    out = _run_node(node_script)
    assert out["mergedBlockMnf"]["gateResult"]["result"] == "fail"
    assert out["mergedBlockMnf"]["exitCode"] == 1
    assert out["mergedBlockMnf"]["mergeBlocked"] is True
    assert out["mergedBlockMnf"]["conclusion"] == "failure"
    for key in ("mergedWarnMnf", "mergedObserveMnf"):
        assert out[key]["exitCode"] == 1
        assert out[key]["mergeBlocked"] is True
        assert out[key]["gateResult"]["hard_block"] is True
    assert out["mergedUnavailBlockMnf"]["exitCode"] == 0
    assert out["mergedUnavailBlockMnf"]["mergeBlocked"] is False


def test_native_command_event_and_builder_dom_fixes_in_node_vm() -> None:
    """Verify native non-bubbling CommandEvent on target, unknown extractor removal, row aria-invalid, for=, and brace globs."""
    harness_script = f"""
const fs = require("fs");
const vm = require("vm");
const core = require({json.dumps(str(CORE_JS))});
const appCode = fs.readFileSync({json.dumps(str(APP_JS))}, "utf8");

class FakeClassList {{
  constructor(el) {{ this.el = el; this._set = new Set(); }}
  add(c) {{ this._set.add(c); }}
  remove(c) {{ this._set.delete(c); }}
  contains(c) {{ return this._set.has(c); }}
}}

class FakeElement {{
  constructor(tag, id = "") {{
    this.tagName = tag.toUpperCase();
    this.attrs = {{}};
    if (id) this.attrs.id = id;
    this.children = [];
    this.parentElement = null;
    this.listeners = {{ capture: {{}}, bubble: {{}} }};
    this.classList = new FakeClassList(this);
    this._text = "";
    this.value = "";
    this.checked = false;
  }}
  set id(v) {{ this.attrs.id = v; }}
  get id() {{ return this.attrs.id || ""; }}
  set className(v) {{
    this.attrs.class = v;
    this.classList._set = new Set(String(v).split(/\\s+/).filter(Boolean));
  }}
  get className() {{ return this.attrs.class || ""; }}
  set textContent(v) {{
    this._text = String(v);
    this.children = [];
  }}
  get textContent() {{
    if (this.children.length === 0) return this._text;
    return this._text + this.children.map(c => c.textContent).join("");
  }}
  setAttribute(k, v) {{
    this.attrs[k] = String(v);
    if (k === "class") this.className = v;
  }}
  getAttribute(k) {{ return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }}
  removeAttribute(k) {{ delete this.attrs[k]; }}
  hasAttribute(k) {{ return Object.prototype.hasOwnProperty.call(this.attrs, k); }}
  appendChild(child) {{
    child.parentElement = this;
    this.children.push(child);
    return child;
  }}
  replaceChildren(...nodes) {{
    this._text = "";
    this.children = [];
    nodes.forEach(n => {{
      if (typeof n === "string") this.appendChild(new FakeText(n));
      else if (n) this.appendChild(n);
    }});
  }}
  addEventListener(type, fn, capture = false) {{
    const bucket = capture ? this.listeners.capture : this.listeners.bubble;
    (bucket[type] = bucket[type] || []).push(fn);
  }}
  dispatchEvent(ev) {{
    ev.target = ev.target || this;
    ev.preventDefault = ev.preventDefault || (() => {{}});
    // Model DOM capture -> target -> bubble (respecting bubbles === false!)
    const path = [];
    let cur = this;
    while (cur) {{
      path.unshift(cur);
      cur = cur.parentElement;
    }}
    // Capture phase on document + ancestors
    (docListeners.capture[ev.type] || []).forEach(fn => fn(ev));
    for (let i = 0; i < path.length - 1; i++) {{
      (path[i].listeners.capture[ev.type] || []).forEach(fn => fn(ev));
    }}
    // Target phase
    (this.listeners.capture[ev.type] || []).forEach(fn => fn(ev));
    (this.listeners.bubble[ev.type] || []).forEach(fn => fn(ev));
    // Bubble phase only if bubbles !== false
    if (ev.bubbles !== false) {{
      for (let i = path.length - 2; i >= 0; i--) {{
        (path[i].listeners.bubble[ev.type] || []).forEach(fn => fn(ev));
      }}
      (docListeners.bubble[ev.type] || []).forEach(fn => fn(ev));
    }}
  }}
  closest(sel) {{
    let cur = this;
    while (cur) {{
      if (matchesSelector(cur, sel)) return cur;
      cur = cur.parentElement;
    }}
    return null;
  }}
  querySelector(sel) {{ return this.querySelectorAll(sel)[0] || null; }}
  querySelectorAll(sel) {{
    const out = [];
    const walk = (node) => {{
      for (const ch of node.children) {{
        if (matchesSelector(ch, sel)) out.push(ch);
        walk(ch);
      }}
    }};
    walk(this);
    return out;
  }}
  focus() {{ this._focused = true; }}
}}

class FakeText {{
  constructor(text) {{ this.textContent = String(text); this.children = []; }}
}}

function matchesSelector(el, sel) {{
  if (!el || !el.attrs) return false;
  if (sel === '[role="tab"]') return el.getAttribute("role") === "tab";
  if (sel === '[role="status"]') return el.getAttribute("role") === "status";
  if (sel === 'button[data-wave-filter]') return el.tagName === "BUTTON" && el.hasAttribute("data-wave-filter");
  if (sel === 'button[data-preset]') return el.tagName === "BUTTON" && el.hasAttribute("data-preset");
  if (sel === 'button[data-ext-filter]') return el.tagName === "BUTTON" && el.hasAttribute("data-ext-filter");
  if (sel === 'button[data-sq]') return el.tagName === "BUTTON" && el.hasAttribute("data-sq");
  if (sel === 'button[command="--copy"]') return el.tagName === "BUTTON" && el.getAttribute("command") === "--copy";
  if (sel === 'input[data-unknown-extractor]') return el.tagName === "INPUT" && el.hasAttribute("data-unknown-extractor");
  if (sel === "label") return el.tagName === "LABEL";
  return false;
}}

const byId = new Map();
function make(tag, id, attrs = {{}}) {{
  const e = new FakeElement(tag, id);
  Object.entries(attrs).forEach(([k, v]) => e.setAttribute(k, v));
  if (id) byId.set(id, e);
  return e;
}}

function findById(node, id) {{
  if (!node) return null;
  if (node.id === id) return node;
  if (Array.isArray(node.children)) {{
    for (const ch of node.children) {{
      const found = findById(ch, id);
      if (found) return found;
    }}
  }}
  return null;
}}

const body = make("body");
const docEl = make("html");
const docListeners = {{ capture: {{}}, bubble: {{}} }};
const doc = {{
  documentElement: docEl,
  body: body,
  readyState: "complete",
  createElement: (t) => new FakeElement(t),
  createTextNode: (t) => new FakeText(t),
  getElementById: (id) => byId.get(id) || findById(body, id),
  querySelectorAll: (sel) => body.querySelectorAll(sel),
  addEventListener: (t, fn, capture = false) => {{
    const bucket = capture ? docListeners.capture : docListeners.bubble;
    (bucket[t] = bucket[t] || []).push(fn);
  }},
  dispatchEvent: (ev) => {{
    (docListeners.capture[ev.type] || []).forEach(fn => fn(ev));
    (docListeners.bubble[ev.type] || []).forEach(fn => fn(ev));
  }},
}};

const presetBar = make("div", "preset-bar");
const presetUnknownBtn = make("button", "", {{ "data-preset": "invalid-unknown-extractor" }});
const presetDbtBtn = make("button", "", {{ "data-preset": "otel-orders-dbt" }});
presetBar.appendChild(presetUnknownBtn);
presetBar.appendChild(presetDbtBtn);

const cfgRepo = make("input", "cfg-repository", {{ "data-hint-id": "hint-cfg-repository" }});
const cfgEnv = make("input", "cfg-environment", {{ "data-hint-id": "hint-cfg-environment" }});
const cfgOwner = make("input", "cfg-owner", {{ "data-hint-id": "hint-cfg-owner" }});
const cfgMax = make("input", "cfg-max-minutes", {{ "data-hint-id": "hint-cfg-max-minutes" }});
const cfgReuse = make("input", "cfg-reuse-artifacts", {{ type: "checkbox" }});
const cfgExclude = make("input", "cfg-exclude");
make("span", "err-cfg-owner", {{ hidden: "" }});
make("span", "err-cfg-repository", {{ hidden: "" }});
make("span", "err-cfg-environment", {{ hidden: "" }});
make("span", "err-cfg-max-minutes", {{ hidden: "" }});
const servicesList = make("div", "services-list");
const schemasList = make("div", "schemas-list");
const projectsList = make("div", "projects-list");
body.appendChild(servicesList);
body.appendChild(schemasList);
body.appendChild(projectsList);
const yamlCode = make("code", "generated-yaml-code");
body.appendChild(yamlCode);
const valPanel = make("div", "validation-panel");
make("div", "builder-live-announcer");

const copyWrap = make("div", "copy-wrap");
const copyBtn = make("button", "btn-copy-yaml", {{ command: "--copy", commandfor: "generated-yaml-code" }});
const copyTip = make("span", "copy-tip", {{ role: "status" }});
copyWrap.appendChild(copyBtn);
copyWrap.appendChild(copyTip);
body.appendChild(copyWrap);

class FakeCommandEvent {{
  constructor(type, init = {{}}) {{
    this.type = type;
    this.command = init.command || "";
    this.source = init.source || null;
    this.bubbles = Boolean(init.bubbles);
  }}
}}

const clipboardWrites = [];
const sandbox = {{
  document: doc,
  LineageOnboardingCore: core,
  CommandEvent: FakeCommandEvent,
  navigator: {{
    clipboard: {{
      writeText: (txt) => {{ clipboardWrites.push(txt); return Promise.resolve(); }}
    }}
  }},
  setTimeout,
  clearTimeout,
  Promise,
}};
sandbox.globalThis = sandbox;
sandbox.window = sandbox;

vm.runInNewContext(appCode, sandbox);

// 1. Native CommandEvent with bubbles: false dispatched on target (#generated-yaml-code)
// Clicking copyBtn without native invoker CommandEvent should NOT trigger click fallback
copyBtn.dispatchEvent({{ type: "click", target: copyBtn }});
const writesAfterRawClick = clipboardWrites.length;

yamlCode.dispatchEvent(new FakeCommandEvent("command", {{
  command: "--copy",
  source: copyBtn,
  bubbles: false,
}}));

// 2. Sticky unknown extractor removal
presetBar.dispatchEvent({{ type: "click", target: presetUnknownBtn }});
const unknownCb = servicesList.querySelector('input[data-unknown-extractor]');
const unknownValue = unknownCb ? unknownCb.getAttribute("data-unknown-extractor") : null;
if (unknownCb) {{
  unknownCb.checked = false;
  unknownCb.dispatchEvent({{ type: "change" }});
}}
const yamlAfterUncheck = yamlCode.textContent;
const panelAfterUncheck = valPanel.textContent;

// 3. Dynamic row <label for=...> (no htmlfor), optional fields (svc-owner-0, pr-target-0, pr-artifact-0), per-row aria-invalid
const labels = servicesList.querySelectorAll("label");
const hasForAttr = labels.some(l => l.hasAttribute("for"));
const hasHtmlForAttr = labels.some(l => l.hasAttribute("htmlFor") || l.hasAttribute("htmlfor"));

const svcName0 = findById(servicesList, "svc-name-0");
svcName0.value = "INVALID_NAME";
svcName0.dispatchEvent({{ type: "input" }});
const svcNameInvalid = svcName0.getAttribute("aria-invalid");
const svcNameDescInvalid = svcName0.getAttribute("aria-describedby");
svcName0.value = "checkout";
svcName0.dispatchEvent({{ type: "input" }});
const svcNameRecovered = svcName0.getAttribute("aria-invalid");

const svcOwner0 = findById(servicesList, "svc-owner-0");
svcOwner0.value = "team-checkout";
svcOwner0.dispatchEvent({{ type: "input" }});
const yamlWithSvcOwner = yamlCode.textContent;

// 4. Brace-preserving exclude parsing
cfgExclude.value = "{{a,b}}/*.py, test/**";
cfgExclude.dispatchEvent({{ type: "input" }});
const yamlWithBraces = yamlCode.textContent;

// 5. Projects preset exposes target & artifact
presetBar.dispatchEvent({{ type: "click", target: presetDbtBtn }});
const prTarget0 = findById(projectsList, "pr-target-0");
const prArtifact0 = findById(projectsList, "pr-artifact-0");

Promise.resolve().then(() => {{
  process.stdout.write(JSON.stringify({{
    writesAfterRawClick,
    writesAfterCommandEvent: clipboardWrites.length,
    copyTipAfterCommand: copyTip.textContent,
    unknownValue,
    stillHasGoMagic: yamlAfterUncheck.includes("go-magic"),
    validAfterUncheck: panelAfterUncheck.includes("configuration valid"),
    hasForAttr,
    hasHtmlForAttr,
    svcNameInvalid,
    svcNameDescInvalid,
    svcNameRecovered,
    hasSvcOwnerInYaml: yamlWithSvcOwner.includes("owner: team-checkout"),
    hasBraceGlobInYaml: yamlWithBraces.includes('"{{a,b}}/*.py"'),
    prTargetVal: prTarget0 ? prTarget0.value : null,
    prArtifactVal: prArtifact0 ? prArtifact0.value : null,
  }}));
}});
"""
    out = _run_node(harness_script)
    assert out["writesAfterRawClick"] == 0
    assert out["writesAfterCommandEvent"] == 1
    assert out["copyTipAfterCommand"] == "Copied"
    assert out["unknownValue"] == "go-magic"
    assert out["stillHasGoMagic"] is False
    assert out["validAfterUncheck"] is True
    assert out["hasForAttr"] is True
    assert out["hasHtmlForAttr"] is False
    assert out["svcNameInvalid"] == "true"
    assert out["svcNameDescInvalid"] == "err-svc-name-0"
    assert out["svcNameRecovered"] == "false"
    assert out["hasSvcOwnerInYaml"] is True
    assert out["hasBraceGlobInYaml"] is True
    assert out["prTargetVal"] == "twin"
    assert out["prArtifactVal"] == "fixtures/otel-demo-3.1.0/dbt/target/manifest.json"


def test_simulator_matches_gate_labels_oracle_readers_and_dispute_owner() -> None:
    """Contract breaks follow the mode like services/gate; C1 lists the oracle's 4 readers; disputes go to the topic owner."""
    node_script = f"""
const core = require({json.dumps(str(CORE_JS))});
const run = (mode, extra) => core.simulatePipeline(Object.assign({{
  stage: "proposed", health: "healthy", gateMode: mode, changeCase: "c1_retype_confirmed"
}}, extra || {{}}));
process.stdout.write(JSON.stringify({{ observe: run("observe"), warn: run("warn"), block: run("block"),
  disputed: run("warn", {{ disputed: true }}) }}));
"""
    out = _run_node(node_script)
    assert [out[m]["gateResult"]["result"] for m in ("observe", "warn", "block")] == ["pass", "warn", "fail"]
    assert [out[m]["mergeBlocked"] for m in ("observe", "warn", "block")] == [False, False, True]
    assert out["observe"]["gateResult"]["qualityAssertions"], "observe mode still records the failure"
    message = out["warn"]["commentJson"]["message"]
    for reader in ("accounting.shipping#zip_code", "svc://otel-demo/shipping", "svc://otel-demo/frontend",
                   "svc://otel-demo/load-generator"):
        assert reader in message
    assert "team-accounting" not in message and "team-finance-data" in message
    assert "kafka://otel-demo/orders#shipping_address.zip_code" in message
    assert out["disputed"]["disputeResult"]["routedOwner"] == "team-payments"
    assert "not github.com" in out["warn"]["commentJson"]["provider"]


def test_certification_and_block_mode_thresholds_are_stated_separately() -> None:
    """Certified = G3 + corpora + >= 90% weekly report; block mode needs >= 95% warn precision (IA-5)."""
    script = f"""
const core = require({json.dumps(str(CORE_JS))});
process.stdout.write(JSON.stringify({{
  ledger: core.WAVE_LEDGER.map((w) => ({{ id: w.id, intro: w.example && w.example.intro, steps: w.example ? w.example.steps.length : 0 }})),
  checklist: core.CHECKLIST_ITEMS.map((c) => ({{ id: c.id, text: c.text, why: c.why, example: c.example }})),
  step5: core.ONBOARDING_STEPS[5],
}}));
"""
    out = _run_node(script)
    for wave in out["ledger"]:
        assert wave["intro"], wave["id"]
        assert 4 <= wave["steps"] <= 6, wave["id"]
    assert len(out["checklist"]) == 10
    for item in out["checklist"]:
        assert item["why"] and item["example"], item["id"]
    chk10 = out["checklist"][9]
    assert chk10["id"] == "chk-10"
    assert "G3" in chk10["text"] and "corpora" in chk10["text"] and ">= 90%" in chk10["text"]
    assert "95%" not in chk10["text"]
    assert ">= 95%" in chk10["why"] and "IA-5" in chk10["why"]
    done = out["step5"]["done"]
    assert "corpora" in done and ">= 90% precision and recall" in done
    assert "separate step" in done and ">= 95%" in done

    html = GUIDE_HTML.read_text(encoding="utf-8")
    assert "the first weekly report shows &gt;= 90% precision and recall" in html
    assert "before enabling block mode" not in html
    for detail_id in ("builder-why-fields", "sim-how-to-read", "sim-quick-try"):
        assert f'<details class="explain" id="{detail_id}">' in html

    app = APP_JS.read_text(encoding="utf-8")
    assert "Switching the tier-1 ODCS PR gate to block is separate" in app


# The map is the front door, the five-part page introduces it, and no page is a dead end.

FIVE_PARTS = ("part-map", "part-trace", "part-fields", "part-incremental", "part-impact")
# The blueprint shows one view at a time; its #market, #fit, #build, #factory and
# #decide links are routes that its script maps to the section with id "v-<route>".
ROUTED_FRAGMENTS = {"element-lineage-blueprint.html": "v-"}


def _site_pages() -> list[Path]:
    return sorted(SITE_DIR.glob("*.html"))


def test_five_parts_page_explains_each_part() -> None:
    parsed = _parse_html(FIVE_PARTS_HTML)
    raw = FIVE_PARTS_HTML.read_text(encoding="utf-8")
    for part_id in FIVE_PARTS:
        assert part_id in parsed.ids, f"{FIVE_PARTS_HTML.name} is missing the section #{part_id}"
        assert f'href="#{part_id}"' in raw, f"{FIVE_PARTS_HTML.name} does not link to #{part_id} from the top"
        article = raw.split(f'id="{part_id}"', 1)[1].split("</article>", 1)[0]
        for label in ("How", "Example", "Go deeper"):
            assert f"<dt>{label}</dt>" in article, f"#{part_id} is missing its {label!r} row"
        deeper = article.split("<dt>Go deeper</dt>", 1)[1]
        assert deeper.count("<a href=") >= 2, f"#{part_id} needs at least two go-deeper links"


def test_every_page_links_back_to_the_map() -> None:
    for page in _site_pages():
        if page == INDEX_HTML:
            continue
        parsed = _parse_html(page)
        assert "index.html" in parsed.links, f"{page.name} has no link back to index.html"


def test_links_and_fragments_resolve_on_every_page() -> None:
    parsed = {page.name: _parse_html(page) for page in _site_pages()}
    for name, page in parsed.items():
        for href in page.links:
            if href.startswith(("http://", "https://", "mailto:")):
                continue
            target_part, _, frag = href.partition("#")
            target = target_part or name
            assert (SITE_DIR / target).is_file(), f"Broken link {href!r} in {name}"
            if not frag:
                continue
            ids = parsed[target].ids
            prefix = ROUTED_FRAGMENTS.get(target)
            assert frag in ids or (prefix and prefix + frag in ids), (
                f"Broken fragment #{frag} on {target} from {name}"
            )
