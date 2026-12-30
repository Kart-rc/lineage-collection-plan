"""The lineage map on site/index.html: its facts must match the fixtures they are drawn from."""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "fixtures" / "otel-demo-3.1.0"
DATA_JS = ROOT / "site" / "assets" / "atlas-data.js"
NODE_BIN = shutil.which("node") or "/opt/homebrew/bin/node"


def _tail(urn: str) -> str:
    return urn.rsplit("/", 1)[-1]


def _line(evidence: dict) -> str:
    return f"{_tail(evidence['path'])} line {evidence['line']}"


def _how(edge: dict) -> str:
    return "copied" if edge["subtype"] == "IDENTITY" else "converted"


@pytest.fixture(scope="module")
def atlas() -> dict:
    script = f"process.stdout.write(JSON.stringify(require({json.dumps(str(DATA_JS))})))"
    proc = subprocess.run([NODE_BIN, "-e", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


@pytest.fixture(scope="module")
def golden() -> dict:
    return json.loads((FIXTURES / "golden-graph.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def observed() -> dict:
    return json.loads((FIXTURES / "capture-2026-11-27" / "observed-edges.json").read_text(encoding="utf-8"))


def test_connections_and_trust_match_the_golden_graph_and_the_run(atlas: dict, golden: dict, observed: dict) -> None:
    calls = {(_tail(e["from"]), _tail(e["to"])) for e in golden["service_edges"] if e["type"] == "CALLS"}
    assert {(a, b) for a, b, _ in atlas["CALLS"]} == calls
    assert len(atlas["CALLS"]) == len(calls)

    missed = {(_tail(a), _tail(b)) for a, b in observed["data_flow"]["missed"]}
    assert {(a, b) for a, b, seen in atlas["CALLS"] if not seen} == missed

    topic = {(_tail(e["from"]), _tail(e["to"])) for e in golden["service_edges"] if e["type"] in {"PRODUCES", "CONSUMES"}}
    seen = {(_tail(a), _tail(b)) for a, b in observed["data_flow"]["observed"]}
    drawn = {(atlas["TOPIC"]["writer"], "orders")} | {("orders", r) for r in atlas["TOPIC"]["readers"]}
    assert drawn == topic
    assert drawn <= seen, "the map draws both topic hops as seen running"
    assert len(calls) + len(topic) == observed["data_flow"]["golden"] == 20


def test_stores_match_the_golden_graph_and_the_run(atlas: dict, golden: dict, observed: dict) -> None:
    db = [e for e in golden["service_edges"] if e["type"] in {"READS", "WRITES", "READS_WRITES"}]
    assert {s for s, *_ in atlas["STORES"]} == {_tail(e["from"]) for e in db}
    seen = {(_tail(e["from"]), e["to"].split("astronomy_db.")[1].replace('"', "")) for e in observed["database"]}
    assert {(s, store) for s, _, store, ok in atlas["STORES"] if ok} == seen


def test_fields_and_code_lines_match_the_golden_graph(atlas: dict, golden: dict) -> None:
    sources, columns, cards = set(), set(), set()
    for edge in golden["field_edges"]:
        src, dst = edge["from"], edge["to"]
        line = _line(edge["evidence"])
        if dst.startswith("kafka://"):
            service, message = src.removeprefix("api://otel-demo/").split("#")[0].split("/", 1)
            head, kind = message.rsplit("/", 1)
            sources.add((dst.split("#")[1], service, f"{head} {kind}", src.split("#")[1], _how(edge), line))
        elif dst.startswith("postgres://"):
            table, column = dst.split("astronomy_db.")[1].replace('"', "").split("#")
            columns.add((src.split("#")[1], table, column, line))
        elif "/payment/Charge/request" in dst:
            cards.add((dst.split("#")[1], src.split("#")[1], _how(edge), line))

    made = {(f["field"], *src) for f in atlas["TOPIC_FIELDS"] for src in f["from"] if src[3] != "created"}
    assert made == sources
    created = [(f["field"], f["from"][0][4]) for f in atlas["TOPIC_FIELDS"] if f["from"][0][3] == "created"]
    origin = golden["generated_without_source"]
    assert created == [(o["element"].split("#")[1], _line(o["evidence"])) for o in origin]
    assert {(f["field"], *c) for f in atlas["TOPIC_FIELDS"] for c in f["to"]} == columns
    assert {tuple(c) for c in atlas["CARD_FIELDS"]} == cards


def test_change_answers_match_the_replay_set(atlas: dict) -> None:
    replay = {c["id"]: c for c in json.loads((FIXTURES / "change-replay.json").read_text(encoding="utf-8"))["changes"]}
    count = {"Three": 3, "Eight": 8, "One": 1, "Nothing": 0}
    for change in atlas["CHANGES"]:
        expected = replay[change["id"]]
        assert change["gate"] == expected["expected_gate"], change["id"]
        assert count[change["head"].split()[0]] == len(expected["expected_readers"]), change["id"]


def test_every_place_on_the_map_is_reachable(atlas: dict) -> None:
    services = [s for d in atlas["DOMAINS"] for a in d["apps"] for s in a["svcs"]]
    assert len(services) == len(set(services)) == 14
    assert set(atlas["LANG"]) == set(services)
    drawn = {s for a, b, _ in atlas["CALLS"] for s in (a, b)} | set(atlas["TOPIC"]["readers"])
    assert drawn - {"load-generator"} == set(services)
    for trace in [t for t in atlas["TRACES"] if "path" in t] + atlas["CHANGES"]:
        assert set(trace["path"]) <= set(services)
    assert len(atlas["STAGES"]) == 9
    assert all(len(rows) == 9 for rows in atlas["SAMPLE"].values())
