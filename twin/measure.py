#!/usr/bin/env python3
"""Bounded, metadata-only HTTP producer and runtime visibility measurements.

This exercises a small Python HTTP producer using the real EvidenceEmitter and
KafkaEvidenceSink, and the configured twin worker (or an isolated receiver). It does not
instrument the demo's language producers or measure Git merge/extractor delay.
Run only against an invocation-owned twin. This program never controls Docker.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.metadata
import json
import math
import multiprocessing
import os
from pathlib import Path
import re
import signal
import socket
import sqlite3
import subprocess
import sys
from threading import Event, Lock
import threading
import time
from urllib.parse import urlsplit
import urllib.request
import uuid

LOAD_PROBE_TIMEOUT = 10.0
LOAD_STOP_GRACE = 12.0
LOAD_SAMPLE_INTERVAL = 1.0
LOAD_MAX_SAMPLES = 1000


class MeasurementDeadline(BaseException):
    """A deadline must not be swallowed by best-effort transport error handling."""


def utc():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def positive_integer(value, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("Invalid bounded count")
    return value


def seconds(value, minimum, maximum):
    if type(value) not in (int, float) or not math.isfinite(value) or not minimum <= value <= maximum:
        raise ValueError("Invalid bounded duration")
    return value


@dataclass(frozen=True)
class Settings:
    request_samples: int = 2000  # Per arm, not the combined population.
    visibility_samples: int = 100
    clients: int = 5
    warmup_requests: int = 20  # Per arm, explicitly excluded and counted.
    request_timeout: float = 2.0
    visibility_timeout: float = 120.0
    overall_timeout: float = 420.0
    send_timeout: float = 0.2
    visibility_send_timeout: float = 5.0
    queue_size: int = 1024

    def validate(self):
        positive_integer(self.request_samples, 100, 2000)
        positive_integer(self.visibility_samples, 20, 500)
        positive_integer(self.clients, 1, 32)
        positive_integer(self.warmup_requests, 0, 100)
        positive_integer(self.queue_size, 1, 4096)
        seconds(self.request_timeout, 0.05, 10)
        seconds(self.visibility_timeout, 1, 900)
        seconds(self.overall_timeout, 30, 1200)
        seconds(self.send_timeout, 0.05, 5)
        seconds(self.visibility_send_timeout, 0.05, 5)
        if self.visibility_timeout + 20 >= self.overall_timeout:
            raise ValueError("Overall limit must leave setup and cleanup headroom")
        return self


def elapsed_ns(start, end):
    if type(start) is not int or type(end) is not int or not 0 <= start <= end:
        raise ValueError("Invalid monotonic clock")
    return end - start


def distribution(rows, *, expected, percentile):
    """Nearest rank with every failed, timed-out or absent sample at +infinity.

Infinity is serialized as null plus percentile_censored, never as a fabricated
latency. Any failure prevents a scoped pass even if it is outside the rank.
"""
    positive_integer(expected, 1, 10000)
    positive_integer(percentile, 1, 100)
    seen, values, invalid_success = set(), [], 0
    for row in rows:
        index = positive_integer(row["sequence"], 0, expected - 1)
        if index in seen:
            raise ValueError("Duplicate sample identity")
        seen.add(index)
        duration = row.get("duration_ns")
        if duration is not None:
            elapsed_ns(0, duration)
        if row["status"] == "ok":
            if duration is None or duration == 0:
                invalid_success += 1
            else:
                values.append(duration)
    completed = len(values)
    values.extend([math.inf] * (expected - completed))
    value = sorted(values)[math.ceil(expected * percentile / 100) - 1]
    return {"method": "nearest_rank_failures_and_missing_at_positive_infinity",
            "percentile": percentile, "denominator": expected, "completed": completed,
            "invalid_success_durations": invalid_success,
            "censored_or_failed": expected - completed, "all_successful": completed == expected,
            "percentile_ms": None if math.isinf(value) else value / 1_000_000,
            "percentile_censored": math.isinf(value)}


def scope_claims():
    return {"request_boundary": "twin_python_http_producer",
            "visibility_boundary": "http_request_to_runtime_archive_and_neo4j_edge",
            "demo_language_producers_measured": False, "git_merge_to_edge_measured": False,
            "wp11_complete": False, "wp13_complete": False, "full_in10_acceptance": False,
            "g4_approved": False, "stopped_broker_verified": False}


def owned_names(run_id):
    if not isinstance(run_id, str) or not re.fullmatch("[0-9a-f]{32}", run_id):
        raise ValueError("Invalid invocation identity")
    return {"namespace": "lineage-measure-" + run_id,
            "evidence_topic": "lineage.measure." + run_id + ".evidence",
            "changes_topic": "lineage.measure." + run_id + ".changes",
            "consumer_group": "lineage-measure-" + run_id}


def make_event(run_id, sequence, event_time, profile="isolated_receiver"):
    from lineage.evidence import prepare_event
    owned_names(run_id)
    positive_integer(sequence, 0, 100000)
    if profile not in {"isolated_receiver", "actual_reference_worker"}:
        raise ValueError("Invalid event profile")
    edge = {"type": "CALLS", "from": {"namespace": "svc://measurement", "name": run_id + "/" + str(sequence)},
            "to": {"namespace": "svc://measurement", "name": run_id + "/target"}}
    if profile == "actual_reference_worker":
        edge = {"type": "CALLS", "from": {"namespace": "svc://otel-demo", "name": "frontend"},
                "to": {"namespace": "svc://otel-demo", "name": "checkout"}}
    return prepare_event({"schemaVersion": "2", "eventType": "EVIDENCE", "eventTime": event_time,
        "producer": "twin-measure/http@1.0.0",
        "edge": edge,
        "evidence": {"source": "otel_span", "runtime": True, "observedAt": event_time,
                     "rawRef": "archive://measurement/" + run_id + "/" + str(sequence), "replaces": "none"}})


def expected_projection(event):
    from lineage.graph import timestamp
    from lineage.urn import normalize
    edge = {"type": event["edge"]["type"], **{side: normalize(event["edge"][side]["namespace"] + "/" + event["edge"][side]["name"])
                                                for side in ("from", "to")}}
    evidence = event["evidence"]
    return {"edge": edge, "edgeKey": edge["from"] + " | " + edge["type"] + " | " + edge["to"],
            "evidenceRefs": [evidence["rawRef"]],
            "evidence": [{"rawRef": evidence["rawRef"], "producer": event["producer"], "source": evidence["source"],
                          "observedAt": timestamp(evidence["observedAt"])}]}


def correlate(event, archived, projected):
    expected = expected_projection(event)
    if digest(archived) != digest(event) or any(projected.get(key) != expected[key] for key in expected):
        raise ValueError("Archive/projected event identity mismatch")
    if projected.get("validTo") is not None:
        raise ValueError("Expected live edge is closed")
    return True


def write_json(path, value):
    path = Path(path)
    temporary = path.with_name("." + path.name + "." + uuid.uuid4().hex)
    with temporary.open("x") as stream:
        json.dump(value, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
        stream.write("\n")
    os.replace(temporary, path)


def acquire_state(path, run_id):
    owned_names(run_id)
    Path(path).mkdir(mode=0o700, parents=False, exist_ok=False)
    write_json(Path(path) / "ownership.json", {"run_id": run_id, "names": owned_names(run_id)})


def stop_child(process):
    if process is None or process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=3)
    except ProcessLookupError:
        pass


def request_once(port, path, sequence, mode, timeout):
    started = time.perf_counter_ns()
    row = {"sequence": sequence, "mode": mode, "started_ns": started, "status": "client_error", "duration_ns": None}
    connection = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request("POST", path, body=b"", headers={"Content-Length": "0"})
        response = connection.getresponse()
        body = response.read(4097)
        if response.status != 200 or len(body) > 4096:
            row["status"] = "http_error"
        else:
            value = json.loads(body)
            if value.get("ok") is not True:
                row["status"] = "http_error"
            elif mode == "visible" and value.get("accepted") is not True:
                row["status"] = "emission_dropped"
            else:
                row["status"] = "ok"
    except Exception:
        pass  # Never retain URLs, error messages or response bodies.
    finally:
        connection.close()
        try:
            row["duration_ns"] = elapsed_ns(started, time.perf_counter_ns())
        except ValueError:
            row["duration_ns"] = None
        if row["status"] == "ok" and not row["duration_ns"]:
            row["status"] = "invalid_duration"
    return row


def get_stats(port):
    connection = HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET", "/stats")
        response = connection.getresponse()
        body = response.read(4097)
        if response.status != 200 or len(body) > 4096:
            raise ValueError("Producer status unavailable")
        value = json.loads(body)
        result = {key: positive_integer(value[key], 0, 1000000) for key in ("handler_errors", "handled_requests")}
        for key in ("fault_emitter_created", "visibility_emitter_created"):
            if type(value[key]) is not bool:
                raise ValueError("Invalid producer role")
            result[key] = value[key]
        for name in ("fault_emitter", "visibility_emitter"):
            result[name] = {key: positive_integer(value[name][key], 0, 1000000)
                            for key in ("accepted", "sent", "dropped", "invalid", "failed", "pending")}
        return result
    finally:
        connection.close()


class ProducerProcess:
    """HTTP producer runs in a separate process from the request/load driver."""
    def __init__(self, state, config):
        self.state, self.config, self.process = Path(state), config, None

    def __enter__(self):
        config_path = self.state / "producer-config.json"
        write_json(config_path, self.config)
        self.process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "_server", str(config_path)],
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if self.process.poll() is not None:
                    raise ValueError("Producer startup failed")
                ready = self.state / "producer-ready.json"
                if ready.is_file():
                    self.port = positive_integer(json.loads(ready.read_text())["port"], 1, 65535)
                    return self
                time.sleep(0.05)
            raise ValueError("Producer startup timed out")
        except BaseException:
            stop_child(self.process)
            raise

    def stats(self):
        return get_stats(self.port)

    def __exit__(self, *exc):
        stop_child(self.process)


def serve(config_path):
    from lineage.collector import KafkaEvidenceSink
    from lineage.evidence import EvidenceEmitter
    config = json.loads(Path(config_path).read_text())
    names = owned_names(config["run_id"])
    # Templates are synthetic allow-listed metadata; no request values enter an event.
    events = [make_event(config["run_id"], i, config["event_time"], config.get("event_profile", "isolated_receiver"))
              for i in range(config["visibility_samples"])]
    fault_event = make_event(config["run_id"], 100000, config["event_time"])

    def emitter(broker, timeout, topic):
        sink = KafkaEvidenceSink(broker, topic, send_timeout=timeout)
        def send(event):
            if not sink.send(digest(event), event, timeout):
                raise ConnectionError("Evidence transport unavailable")
        return EvidenceEmitter(send, max_queue=config["queue_size"])

    fault = emitter(config["unavailable_broker"], config["send_timeout"], names["evidence_topic"]) if config.get("fault_enabled", True) else None
    visible = emitter(config["broker"], config.get("visibility_send_timeout", 5.0), config.get("visibility_topic", names["evidence_topic"])) if config["broker"] else None
    counters = {"handled_requests": 0, "handler_errors": 0}
    lock = Lock()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *args):
            pass

        def respond(self, status, value):
            body = canonical(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            try:
                if self.headers.get("Content-Length") != "0":
                    self.respond(400, {"ok": False})
                    return
                # Identical bounded application work in both experiment arms.
                sum(range(32))
                result = {"ok": True}
                if self.path == "/work/on":
                    if fault is None:
                        raise ValueError("Emitter disabled in this process")
                    fault.emit(fault_event)
                elif self.path == "/work/off":
                    pass
                elif self.path.startswith("/visible/") and visible is not None:
                    sequence = int(self.path.removeprefix("/visible/"))
                    positive_integer(sequence, 0, len(events) - 1)
                    result["accepted"] = visible.emit(events[sequence])
                else:
                    self.respond(404, {"ok": False})
                    return
                with lock:
                    counters["handled_requests"] += 1
                self.respond(200, result)
            except Exception:
                with lock:
                    counters["handler_errors"] += 1
                try:
                    self.respond(503, {"ok": False})
                except Exception:
                    pass

        def do_GET(self):
            if self.path != "/stats":
                self.respond(404, {"ok": False})
                return
            def counts(item):
                return {name: getattr(item, name, 0) for name in ("accepted", "sent", "dropped", "invalid", "failed", "pending")}
            self.respond(200, {**counters, "fault_emitter": counts(fault), "visibility_emitter": counts(visible),
                               "fault_emitter_created": fault is not None, "visibility_emitter_created": visible is not None})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    write_json(Path(config_path).parent / "producer-ready.json", {"port": server.server_port})
    try:
        server.serve_forever(poll_interval=0.1)
    finally:
        server.server_close()
        if fault:
            fault.close(0.1)
        if visible:
            visible.close(0.1)


def combine_stats(items):
    if not items or any(item is None for item in items):
        return None
    result = {key: sum(item[key] for item in items) for key in ("handler_errors", "handled_requests")}
    result.update({key: any(item[key] for item in items) for key in ("fault_emitter_created", "visibility_emitter_created")})
    for name in ("fault_emitter", "visibility_emitter"):
        result[name] = {key: sum(item[name][key] for item in items)
                        for key in ("accepted", "sent", "dropped", "invalid", "failed", "pending")}
    return result


def measure_requests(state, config, settings):
    """ABBA blocks with a fresh server and no emitter at all in the off arms."""
    settings.validate()
    warmup, samples, blocks, before_stats = [], [], [], []
    failure, additional_probes = None, 0
    offsets = {"off": 0, "on": 0}
    try:
        for block_index, mode in enumerate(("off", "on", "on", "off")):
            first = offsets[mode] == 0
            count = settings.request_samples // 2 if first else settings.request_samples - offsets[mode]
            warmup_count = settings.warmup_requests // 2 if first else settings.warmup_requests - settings.warmup_requests // 2
            block = {"block": block_index, "mode": mode, "process_role": "emitter_" + ("disabled" if mode == "off" else "enabled") + "_http_producer",
                     "process_identity_sha256": None, "samples_planned": count, "samples_attempted": 0,
                     "warmup_planned": warmup_count, "fault_observed_before_samples": False, "final": None}
            blocks.append(block)
            phase_state = Path(state) / ("request-block-" + str(block_index))
            phase_state.mkdir(mode=0o700)
            phase_config = {**config, "broker": None, "fault_enabled": mode == "on"}
            with ProducerProcess(phase_state, phase_config) as producer:
                block["process_identity_sha256"] = digest({"run_id": config["run_id"], "pid": producer.process.pid, "block": block_index})
                for sequence in range(warmup_count):
                    warmup.append(request_once(producer.port, "/work/" + mode, sequence, mode, settings.request_timeout))
                if mode == "on":
                    if not warmup_count:
                        additional_probes += 1
                        warmup.append(request_once(producer.port, "/work/on", 0, "on", settings.request_timeout))
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline and producer.stats()["fault_emitter"]["failed"] == 0:
                        time.sleep(0.05)
                before = producer.stats()
                if before["fault_emitter_created"] != (mode == "on") or before["visibility_emitter_created"]:
                    raise ValueError("Producer role does not match experiment arm")
                if mode == "on":
                    block["fault_observed_before_samples"] = before["fault_emitter"]["failed"] > 0 and before["fault_emitter"]["sent"] == 0
                    before_stats.append(before)
                stop, pool = Event(), ThreadPoolExecutor(max_workers=settings.clients)
                def client(client_index):
                    for local in range(client_index, count, settings.clients):
                        if stop.is_set():
                            return
                        samples.append(request_once(producer.port, "/work/" + mode, offsets[mode] + local, mode, settings.request_timeout))
                initial_count = len(samples)
                try:
                    list(pool.map(client, range(settings.clients)))
                finally:
                    stop.set()
                    pool.shutdown(wait=True, cancel_futures=True)
                    block["samples_attempted"] = len(samples) - initial_count
                    try:
                        block["final"] = producer.stats()
                    except Exception:
                        pass
            offsets[mode] += count
    except MeasurementDeadline:
        failure = "overall_deadline"
    except Exception:
        failure = "request_measurement_unavailable"
    seen = {(row["sequence"], row["mode"]) for row in samples}
    samples.extend({"sequence": i, "mode": mode, "status": "not_attempted", "duration_ns": None}
                   for i in range(settings.request_samples) for mode in ("off", "on") if (i, mode) not in seen)
    summaries = {mode: distribution([row for row in samples if row["mode"] == mode], expected=settings.request_samples, percentile=99)
                 for mode in ("off", "on")}
    delta = (summaries["on"]["percentile_ms"] - summaries["off"]["percentile_ms"]
             if all(summaries[mode]["percentile_ms"] is not None for mode in summaries) else None)
    report = {**summaries, "samples": sorted(samples, key=lambda row: (row["sequence"], row["mode"])),
            "p99_delta_ms": delta, "bar_ms_exclusive": 1, "warmup_planned_per_arm": settings.warmup_requests,
            "warmup_attempted": len(warmup), "failure_category": failure,
            "additional_fault_probe_planned": additional_probes,
            "warmup_errors": sum(row["status"] != "ok" for row in warmup),
            "counterbalance": "separate_process_off_on_on_off", "blocks": blocks, "before": combine_stats(before_stats),
            "actual_fault_observed_before_samples": len(blocks) == 4 and all(block["fault_observed_before_samples"] for block in blocks if block["mode"] == "on")}
    return report, combine_stats([block["final"] for block in blocks]) if len(blocks) == 4 else None


def sanitize_load(document):
    rows = document["stats"]
    if not isinstance(rows, list) or len(rows) > 501:
        raise ValueError("Invalid load summary")
    aggregate = [row for row in rows if isinstance(row, dict) and row.get("name") == "Aggregated" and row.get("method") in (None, "")]
    if len(aggregate) != 1 or document["state"] not in {"running", "spawning", "ready", "stopped", "stopping", "cleanup"}:
        raise ValueError("Invalid load summary")
    return {"available": True, "state": document["state"],
            "user_count": positive_integer(document["user_count"], 0, 1000000),
            "num_requests": positive_integer(aggregate[0]["num_requests"], 0, 2 ** 63 - 1)}


def read_load(url):
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args):
            return None
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        with opener.open(url, timeout=2) as response:
            body = response.read(1024 * 1024 + 1)
            if response.status != 200 or len(body) > 1024 * 1024:
                raise ValueError()
            return sanitize_load(json.loads(body))
    except Exception:
        return {"available": False}


def visibility_overlap(samples, rows):
    """A counter increase must be wholly inside connected measured intervals.

Counter reads have uncertain instants within their start/end brackets. Using
the first start and second finish prevents borrowing traffic across boundaries.
"""
    intervals = []
    pending_failures = {"timed_out", "overall_deadline", "ingestion_worker_exited",
                        "identity_or_clock_invalid", "visibility_observation_unavailable"}
    for row in rows:
        if row["status"] == "ok":
            duration = row.get("duration_ns")
        elif row["status"] in pending_failures:
            duration = row.get("lower_bound_ns")
        else:
            continue
        if type(duration) is not int or duration <= 0 or "started_ns" not in row:
            continue
        start = row["started_ns"]
        elapsed_ns(0, start)
        intervals.append((start, start + duration))
    coverage = []
    for start, end in sorted(intervals):
        if coverage and start <= coverage[-1]["end_ns"]:
            coverage[-1]["end_ns"] = max(coverage[-1]["end_ns"], end)
        else:
            coverage.append({"start_ns": start, "end_ns": end})
    result = {"status": "overlap_unproven", "coverage": coverage, "proof_sample_indices": [],
              "request_count_delta": None, "reason": "no_visibility_interval" if not coverage else "insufficient_probe_resolution"}
    if not coverage:
        return result
    for index, (left, right) in enumerate(zip(samples, samples[1:])):
        elapsed_ns(left["probe_started_ns"], left["probe_finished_ns"])
        elapsed_ns(left["probe_finished_ns"], right["probe_started_ns"])
        elapsed_ns(right["probe_started_ns"], right["probe_finished_ns"])
        if not any(interval["start_ns"] <= left["probe_started_ns"] and right["probe_finished_ns"] <= interval["end_ns"]
                   for interval in coverage):
            continue
        result["reason"] = "no_contained_progress"
        if all(row.get("available") is True and row["state"] in {"running", "spawning"} and row["user_count"] >= 5
               for row in (left, right)) and right["num_requests"] > left["num_requests"]:
            result.update(status="observed", reason="contained_progress", proof_sample_indices=[index, index + 1],
                          request_count_delta=right["num_requests"] - left["num_requests"])
            break
    return result


def validate_load_sample(row):
    fields = {"at", "monotonic_ns", "probe_started_ns", "probe_finished_ns", "probe_status", "available"}
    if row.get("available") is True:
        fields |= {"state", "user_count", "num_requests"}
        if row.get("probe_status") != "complete":
            raise ValueError("Invalid load sample status")
        sanitize_load({"state": row["state"], "user_count": row["user_count"],
                       "stats": [{"name": "Aggregated", "method": None, "num_requests": row["num_requests"]}]})
    elif row.get("available") is not False or row.get("probe_status") not in {"unavailable", "timed_out"}:
        raise ValueError("Invalid load sample status")
    if set(row) != fields or row["monotonic_ns"] != row["probe_finished_ns"]:
        raise ValueError("Invalid load sample fields")
    elapsed_ns(row["probe_started_ns"], row["probe_finished_ns"])
    datetime.fromisoformat(row["at"].replace("Z", "+00:00"))


def _load_sampler_worker(probe, connection, parent_connection):
    """Linux fork boundary: only the dedicated read-only callback runs here."""
    parent_connection.close()
    os.setsid()
    descriptor = os.open(os.devnull, os.O_WRONLY)
    os.dup2(descriptor, 1)
    os.dup2(descriptor, 2)
    os.close(descriptor)
    signal.setitimer(signal.ITIMER_REAL, 0)
    stopping = timed_out = False
    def stop(signum, frame):
        nonlocal stopping
        stopping = True
        raise KeyboardInterrupt()
    def timeout(signum, frame):
        nonlocal timed_out
        timed_out = True
        # Commands catches KeyboardInterrupt and reaps its own subprocess group.
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGALRM, timeout)
    def send(value):
        connection.send_bytes(canonical(value).encode())
    count = 0
    def sample(request_id):
        nonlocal count, timed_out
        if count >= LOAD_MAX_SAMPLES:
            send({"kind": "error", "category": "load_sampler_limit"})
            return False
        started = time.perf_counter_ns()
        timed_out = False
        status, summary = "unavailable", {"available": False}
        signal.setitimer(signal.ITIMER_REAL, LOAD_PROBE_TIMEOUT)
        try:
            value = probe()
            if value.get("available") is True:
                summary = sanitize_load({"state": value["state"], "user_count": value["user_count"],
                    "stats": [{"name": "Aggregated", "method": None, "num_requests": value["num_requests"]}]})
                status = "complete"
        except KeyboardInterrupt:
            if stopping or not timed_out:
                raise
            status = "timed_out"
        except Exception:
            pass
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
        finished = time.perf_counter_ns()
        row = {"at": utc(), "monotonic_ns": finished, "probe_started_ns": started,
               "probe_finished_ns": finished, "probe_status": status, **summary}
        validate_load_sample(row)
        send({"kind": "sample", "sequence": count, "request_id": request_id, "sample": row})
        count += 1
        return True
    try:
        send({"kind": "ready", "pid": os.getpid(), "session": os.getsid(0)})
        active, burst, next_at = False, 0, 0.0
        while True:
            wait = max(0, next_at - time.monotonic()) if active else None
            if connection.poll(wait):
                command = json.loads(connection.recv_bytes(128))
                operation = command["op"]
                if operation == "stop":
                    break
                if operation == "once":
                    if not sample(command["id"]):
                        active = False
                elif operation == "begin":
                    active, burst, next_at = True, 2, 0.0
                elif operation == "pause":
                    active = False
                    send({"kind": "paused", "request_id": command["id"]})
                else:
                    raise ValueError("Invalid sampler control")
            elif active:
                active = sample(None)
                burst = max(0, burst - 1)
                next_at = time.monotonic() + (0 if burst else LOAD_SAMPLE_INTERVAL)
    except (KeyboardInterrupt, EOFError, BrokenPipeError):
        pass
    except BaseException:
        try:
            send({"kind": "error", "category": "load_sampler_unavailable"})
        except Exception:
            pass
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        connection.close()


class LoadSampler:
    """Owned, bounded process; create before runtime clients or request threads.

    Supported only from a quiescent Linux main thread. Both Python enumeration
    and /proc/self/task must show one thread. This is a startup check, not a
    universal safety guarantee for arbitrary embedded/native-library state.
The callback must own its recorder and child cleanup, and never run in parent.
"""
    def __init__(self, probe, run_id):
        owned_names(run_id)
        self.probe, self.run_id = probe, run_id
        self.process = self.connection = None
        self.samples, self.completed = [], set()
        self.ready = self.eof = self.forced = False
        self.failure = None
        self.request_id = self.python_threads = self.os_threads = 0

    def start(self):
        self.python_threads = threading.active_count()
        try:
            self.os_threads = len(list(Path("/proc/self/task").iterdir()))
        except OSError:
            self.failure = "unsafe_fork_context"
            raise ValueError("Sampler requires observable Linux thread ownership") from None
        if threading.current_thread() is not threading.main_thread() or self.python_threads != 1 or self.os_threads != 1:
            self.failure = "unsafe_fork_context"
            raise ValueError("Sampler requires a quiescent main thread")
        context = multiprocessing.get_context("fork")
        self.connection, child_connection = context.Pipe(duplex=True)
        self.process = context.Process(target=_load_sampler_worker,
            args=(self.probe, child_connection, self.connection), daemon=True)
        self.process.start()
        child_connection.close()
        self._wait(lambda: self.ready, 3)

    def drain(self):
        while self.connection is not None and not self.eof and self.connection.poll():
            try:
                value = json.loads(self.connection.recv_bytes(8192))
            except EOFError:
                self.eof = True
                break
            if value.get("kind") == "ready":
                if value != {"kind": "ready", "pid": self.process.pid, "session": self.process.pid}:
                    raise ValueError("Invalid sampler ownership")
                self.ready = True
            elif value.get("kind") == "sample":
                if value["sequence"] != len(self.samples) or len(self.samples) >= LOAD_MAX_SAMPLES:
                    raise ValueError("Invalid sampler population")
                validate_load_sample(value["sample"])
                if self.samples:
                    elapsed_ns(self.samples[-1]["probe_finished_ns"], value["sample"]["probe_started_ns"])
                self.samples.append(value["sample"])
                if value["request_id"] is not None:
                    self.completed.add(value["request_id"])
            elif value.get("kind") == "paused":
                self.completed.add(value["request_id"])
            elif value.get("kind") == "error" and value.get("category") in {"load_sampler_limit", "load_sampler_unavailable"}:
                self.failure = value["category"]
            else:
                raise ValueError("Invalid sampler protocol")

    def _wait(self, predicate, timeout):
        deadline = time.monotonic() + timeout
        while not predicate():
            self.drain()
            if predicate():
                return
            if self.failure or self.eof or self.process.exitcode is not None or time.monotonic() >= deadline:
                self.failure = self.failure or "load_sampler_unavailable"
                raise ValueError("Load sampler unavailable")
            self.connection.poll(min(0.05, max(0, deadline - time.monotonic())))

    def _command(self, operation):
        self.request_id += 1
        self.connection.send_bytes(canonical({"op": operation, "id": self.request_id}).encode())
        return self.request_id

    def sample_once(self):
        self.pause(wait=True)
        request = self._command("once")
        self._wait(lambda: request in self.completed, LOAD_PROBE_TIMEOUT + 2)

    def begin(self):
        self._command("begin")

    def pause(self, *, wait=False):
        request = self._command("pause")
        if wait:
            self._wait(lambda: request in self.completed, LOAD_PROBE_TIMEOUT + 2)

    def close(self):
        if self.process is None or self.connection is None:
            return
        try:
            if self.process.is_alive():
                self._command("stop")
            deadline = time.monotonic() + LOAD_STOP_GRACE
            while self.process.is_alive() and time.monotonic() < deadline:
                self.drain()
                self.process.join(timeout=min(0.05, max(0, deadline - time.monotonic())))
            if self.process.is_alive():
                self.forced = True
                self.failure = "load_sampler_forced_stop"
                self.process.terminate()  # Callback gets KeyboardInterrupt to clean its own groups.
                self.process.join(timeout=2)
            if self.process.is_alive():
                if self.ready:
                    os.killpg(self.process.pid, signal.SIGKILL)
                else:
                    self.process.kill()
                self.process.join(timeout=2)
            self.drain()
            if self.process.is_alive() or self.process.exitcode != 0:
                self.failure = self.failure or "load_sampler_shutdown_unavailable"
        except Exception:
            self.failure = self.failure or "load_sampler_shutdown_unavailable"
            if self.process.is_alive():
                self.forced = True
                self.process.terminate()
                self.process.join(timeout=2)
                if self.process.is_alive():
                    if self.ready:
                        os.killpg(self.process.pid, signal.SIGKILL)
                    else:
                        self.process.kill()
                    self.process.join(timeout=2)
        finally:
            self.connection.close()
            self.connection = None

    def metadata(self):
        return {"mode": "owned_fork_process", "clock": "shared_host_perf_counter_ns",
            "startup_order": "before_runtime_clients_and_request_threads", "python_threads_at_start": self.python_threads,
            "os_threads_at_start": self.os_threads,
            "started": self.ready, "joined": self.process is not None and self.process.exitcode is not None,
            "forced_termination": self.forced, "failure_category": self.failure,
            "process_identity_sha256": digest({"run_id": self.run_id, "pid": self.process.pid, "role": "load_sampler"}) if self.process else None,
            "max_samples": LOAD_MAX_SAMPLES, "probe_timeout_seconds": LOAD_PROBE_TIMEOUT,
            "stop_grace_seconds": LOAD_STOP_GRACE, "interval_seconds": LOAD_SAMPLE_INTERVAL}


def load_summary(samples, visibility_rows=(), sampler=None):
    available = bool(len(samples) >= 2 and all(row.get("available") is True for row in samples))
    active = available and all(row["state"] in {"running", "spawning"} and row["user_count"] >= 5 for row in samples)
    monotonic = available and all(a["num_requests"] <= b["num_requests"] for a, b in zip(samples, samples[1:]))
    delta = samples[-1]["num_requests"] - samples[0]["num_requests"] if available else None
    overlap = visibility_overlap(samples, visibility_rows)
    lifecycle = bool(sampler and sampler["started"] and sampler["joined"] and not sampler["forced_termination"]
                     and sampler["failure_category"] is None)
    if not lifecycle:
        overlap.update(status="overlap_unproven", reason="sampler_lifecycle_unproven", proof_sample_indices=[], request_count_delta=None)
    return {"samples": samples, "all_available": available, "all_active_at_least_five_users": bool(active),
            "counter_monotonic": bool(monotonic), "request_count_delta": delta,
            "visibility_overlap": overlap, "sampler": sampler,
            "holds": bool(active and monotonic and overlap["status"] == "observed" and lifecycle)}


def scoped_checks(report):
    request, visibility = report["request"], report["visibility"]
    final = report.get("producer_final", {})
    clean_blocks = bool(request and len(request["blocks"]) == 4 and all(
        block["final"] is not None and block["final"]["fault_emitter_created"] == (block["mode"] == "on")
        and not block["final"]["visibility_emitter_created"] for block in request["blocks"]))
    request_holds = bool(request and clean_blocks and request["off"]["all_successful"] and request["on"]["all_successful"]
        and request["off"]["percentile_ms"] is not None and request["off"]["percentile_ms"] > 0
        and request["on"]["percentile_ms"] is not None and request["on"]["percentile_ms"] > 0
        and request["p99_delta_ms"] < 1 and request["actual_fault_observed_before_samples"]
        and request["failure_category"] is None and not request["warmup_errors"] and final.get("handler_errors") == 0
        and final.get("fault_emitter", {}).get("sent") == 0)
    visibility_holds = bool(visibility and visibility["all_successful"] and visibility["percentile_ms"] <= 900000
                            and visibility["failure_category"] is None)
    return {"python_request_p99_delta_under_1ms_with_real_transport_failure": request_holds,
        "runtime_http_to_visible_p95_at_most_15_minutes": visibility_holds,
        "concurrent_five_user_reference_load_observed": report["load"]["holds"]}


class RuntimeResources:
    """Remote cleanup is restricted to successfully created UUID topic names and namespace."""
    def __init__(self, state, run_id, broker, bolt_url):
        self.state, self.names, self.broker, self.bolt_url = Path(state), owned_names(run_id), broker, bolt_url
        self.worker = self.driver = self.admin = None
        self.created_topics, self.namespace_acquired, self.uncertain_topic_creations = [], False, 0

    def start(self):
        from confluent_kafka.admin import AdminClient, NewTopic
        from neo4j import GraphDatabase, Query
        self.admin = AdminClient({"bootstrap.servers": self.broker, "socket.timeout.ms": 5000, "log_level": 0})
        self.driver = GraphDatabase.driver(self.bolt_url,
            auth=(os.environ.get("LINEAGE_DB_USER", "neo4j"), os.environ.get("LINEAGE_DB_PASSWORD", "lineage-local-only")),
            connection_timeout=5, connection_acquisition_timeout=5, max_transaction_retry_time=0, max_connection_pool_size=1)
        with self.driver.session() as session:
            row = session.run(Query("MATCH (n {namespace: $namespace}) RETURN count(n) AS count", timeout=5), namespace=self.names["namespace"]).single()
            if row["count"] != 0:
                raise ValueError("Namespace already exists")
        self.namespace_acquired = True
        for name in (self.names["evidence_topic"], self.names["changes_topic"]):
            futures = self.admin.create_topics([NewTopic(name, 1, 1)], request_timeout=5, operation_timeout=5)
            try:
                futures[name].result(timeout=6)
            except BaseException:
                # A request may have reached Kafka without an acknowledgement.
                # Never adopt/delete a topic whose ownership was not established.
                self.uncertain_topic_creations += 1
                raise
            self.created_topics.append(name)
        self.worker = subprocess.Popen([sys.executable, "-m", "lineage.pipeline", "--archive", str(self.state / "archive"),
            "--broker", self.broker, "--bolt-url", self.bolt_url, "--namespace", self.names["namespace"],
            "--evidence-topic", self.names["evidence_topic"], "--changes-topic", self.names["changes_topic"],
            "--consumer-group", self.names["consumer_group"]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)

    def observations(self, events):
        """Read accepted Parquet receipts and actual projected relationships."""
        import pyarrow.parquet as parquet
        from neo4j import Query
        expected = {digest(event): (sequence, event) for sequence, event in enumerate(events)}
        accepted = {}
        index = self.state / "archive" / "index.sqlite3"
        if not index.is_file():
            return {}
        with sqlite3.connect("file:" + str(index) + "?mode=ro", uri=True, timeout=1) as db:
            for event_digest, raw_ref in db.execute("SELECT digest,raw_ref FROM receipts WHERE accepted=1"):
                if event_digest not in expected:
                    raise ValueError("Unexpected archived identity")
                sequence, event = expected[event_digest]
                rows = parquet.read_table(self.state / "archive" / (event_digest + ".parquet")).to_pylist()
                if len(rows) != 1 or rows[0]["sha256"] != event_digest or raw_ref != event["evidence"]["rawRef"]:
                    raise ValueError("Invalid archived identity")
                archived = json.loads(rows[0]["event_json"])
                if digest(archived) != event_digest:
                    raise ValueError("Corrupt archive receipt")
                accepted[sequence] = archived
        with self.driver.session() as session:
            rows = list(session.run(Query("MATCH (s:LineageNode {namespace: $namespace})-[r:LINEAGE_VERSION]->(t:LineageNode {namespace: $namespace}) "
                "RETURN s.urn AS source,t.urn AS target,r.edgeKey AS edge_key,r.body AS body LIMIT $limit", timeout=5),
                namespace=self.names["namespace"], limit=len(events) + 1))
        if len(rows) > len(events):
            raise ValueError("Unexpected graph cardinality")
        by_ref = {event["evidence"]["rawRef"]: sequence for sequence, event in enumerate(events)}
        observed = {}
        for row in rows:
            projection = json.loads(row["body"])
            refs = projection.get("evidenceRefs")
            if not isinstance(refs, list) or len(refs) != 1 or refs[0] not in by_ref:
                raise ValueError("Unexpected projected identity")
            sequence = by_ref[refs[0]]
            expected_row = expected_projection(events[sequence])
            if row["source"] != expected_row["edge"]["from"] or row["target"] != expected_row["edge"]["to"] or row["edge_key"] != expected_row["edgeKey"]:
                raise ValueError("Graph endpoints do not match evidence")
            if sequence in observed:
                raise ValueError("Duplicate projected identity")
            if sequence in accepted:
                correlate(events[sequence], accepted[sequence], projection)
                observed[sequence] = True
        return observed

    def close(self):
        from neo4j import Query
        result = {"owned_worker_stopped": False, "namespace_removed": not self.namespace_acquired,
                  "topics_created": len(self.created_topics), "topics_removed": 0, "consumer_group_removed": False,
                  "uncertain_topic_creations": self.uncertain_topic_creations,
                  "failure_categories": []}
        if self.uncertain_topic_creations:
            result["failure_categories"].append("topic_creation_ownership_uncertain")
        try:
            stop_child(self.worker)
            result["owned_worker_stopped"] = True
        except Exception:
            result["failure_categories"].append("worker_cleanup_unavailable")
        if self.namespace_acquired:
            try:
                with self.driver.session() as session:
                    session.run(Query("MATCH (n {namespace: $namespace}) DETACH DELETE n", timeout=5), namespace=self.names["namespace"]).consume()
                result["namespace_removed"] = True
            except Exception:
                result["failure_categories"].append("namespace_cleanup_unavailable")
        if self.driver:
            self.driver.close()
        if self.admin:
            if self.worker is not None:
                try:
                    self.admin.delete_consumer_groups([self.names["consumer_group"]], request_timeout=5)[self.names["consumer_group"]].result(timeout=6)
                    result["consumer_group_removed"] = True
                except Exception:
                    result["failure_categories"].append("consumer_group_cleanup_unavailable")
            for name in self.created_topics:
                try:
                    self.admin.delete_topics([name], request_timeout=5, operation_timeout=5)[name].result(timeout=6)
                    result["topics_removed"] += 1
                except Exception:
                    result["failure_categories"].append("topic_cleanup_unavailable")
        return result


def projected_membership(event, projected):
    """A preexisting shared edge is insufficient: require this unique provenance."""
    expected = expected_projection(event)
    if projected.get("edge") != expected["edge"] or projected.get("edgeKey") != expected["edgeKey"] or projected.get("validTo") is not None:
        raise ValueError("Unexpected live graph edge")
    reference = event["evidence"]["rawRef"]
    if reference not in projected.get("evidenceRefs", []):
        return False
    matches = [row for row in projected.get("evidence", []) if row.get("rawRef") == reference]
    if matches != expected["evidence"]:
        raise ValueError("Projected provenance does not match emitted identity")
    return True


class ExistingRuntimeResources(RuntimeResources):
    """Read-only observer of the configured worker; never owns shared resources."""
    def __init__(self, *args, receipt_probe):
        super().__init__(*args)
        self.receipt_probe = receipt_probe

    def start(self):
        from neo4j import GraphDatabase
        self.driver = GraphDatabase.driver(self.bolt_url,
            auth=(os.environ.get("LINEAGE_DB_USER", "neo4j"), os.environ.get("LINEAGE_DB_PASSWORD", "lineage-local-only")),
            connection_timeout=5, connection_acquisition_timeout=5, max_transaction_retry_time=0, max_connection_pool_size=1)
        self.driver.verify_connectivity()

    def observations(self, events):
        from neo4j import Query
        hashes = [digest(event) for event in events]
        accepted = self.receipt_probe(hashes)
        if type(accepted) is not dict or set(accepted) != set(hashes) or any(type(item) is not bool for item in accepted.values()):
            raise ValueError("Invalid actual-worker archive proof")
        expected = expected_projection(events[0])
        with self.driver.session() as session:
            rows = list(session.run(Query(
                "MATCH (s:LineageNode {namespace: $namespace, urn: $source})-[r:LINEAGE_VERSION]->(t:LineageNode {namespace: $namespace, urn: $target}) "
                "WHERE r.edgeKey=$edge_key AND r.validTo IS NULL RETURN s.urn AS source,t.urn AS target,r.edgeKey AS edge_key,r.body AS body "
                "ORDER BY r.recordedAt DESC LIMIT 1", timeout=5), namespace="lineage-runtime", source=expected["edge"]["from"],
                target=expected["edge"]["to"], edge_key=expected["edgeKey"]))
        if not rows:
            return {}
        row = rows[0]
        if row["source"] != expected["edge"]["from"] or row["target"] != expected["edge"]["to"] or row["edge_key"] != expected["edgeKey"]:
            raise ValueError("Actual graph relationship disagrees with evidence")
        projection = json.loads(row["body"])
        return {sequence: True for sequence, event in enumerate(events)
                if accepted[hashes[sequence]] and projected_membership(event, projection)}


def measure_visibility(port, settings, resources, events, load_sampler=None):
    records = [{"sequence": i, "event_sha256": digest(event), "status": "not_attempted", "duration_ns": None}
               for i, event in enumerate(events)]
    started = time.perf_counter_ns()
    deadline = time.monotonic() + settings.visibility_timeout
    stop = Event()
    def client(client_index):
        for sequence in range(client_index, len(events), settings.clients):
            if stop.is_set() or time.monotonic() >= deadline:
                return
            reply = request_once(port, "/visible/" + str(sequence), sequence, "visible", settings.request_timeout)
            records[sequence].update(started_ns=reply["started_ns"], http_duration_ns=reply["duration_ns"],
                status="pending" if reply["status"] == "ok" else reply["status"])
    pool = ThreadPoolExecutor(max_workers=settings.clients)
    failure = None
    try:
        list(pool.map(client, range(settings.clients)))
        # Activate only after real evidence requests were submitted. Activation
        # is non-blocking: never wait for a counter increase before observing.
        if load_sampler is not None:
            try:
                load_sampler.begin()
            except Exception:
                load_sampler.failure = "load_sampler_unavailable"
        while time.monotonic() < deadline and any(row["status"] == "pending" for row in records):
            if resources.worker is not None and resources.worker.poll() is not None:
                failure = "ingestion_worker_exited"
                break
            observed = resources.observations(events)
            now = time.perf_counter_ns()
            for sequence in observed:
                row = records[sequence]
                if row["status"] == "pending":
                    duration = elapsed_ns(row["started_ns"], now)
                    row.update(status="ok" if duration > 0 else "invalid_duration", duration_ns=duration)
            if load_sampler is not None:
                try:
                    load_sampler.drain()
                except Exception:
                    load_sampler.failure = "load_sampler_unavailable"
            if not any(row["status"] == "pending" for row in records):
                break
            time.sleep(0.1)
    except MeasurementDeadline:
        failure = "overall_deadline"
    except ValueError:
        failure = "identity_or_clock_invalid"
    except Exception:
        failure = "visibility_observation_unavailable"
    finally:
        stop.set()
        pool.shutdown(wait=True, cancel_futures=True)
        if load_sampler is not None:
            try:
                load_sampler.pause()
            except Exception:
                load_sampler.failure = "load_sampler_unavailable"
    now = time.perf_counter_ns()
    for row in records:
        if row["status"] == "pending":
            row.update(status=failure or "timed_out", lower_bound_ns=elapsed_ns(row["started_ns"], now))
    return {"samples": records, **distribution(records, expected=len(events), percentile=95),
            "bar_ms_inclusive": 900000, "poll_interval_seconds": 0.1,
            "elapsed_ns": elapsed_ns(started, now), "failure_category": failure,
            "observation": "accepted_receipt_parquet_hash_plus_exact_graph_relationship_and_evidence_identity"}


def source_binding():
    import lineage
    from lineage.config import repository_root
    root = repository_root()
    files = {"lineage/" + path.name: hashlib.sha256(path.read_bytes()).hexdigest()
             for path in sorted(Path(lineage.__file__).parent.glob("*.py"))}
    files["twin/measure.py"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    for relative in ("factory/parameters.yaml", "factory/specs/evidence/interfaces/envelope-v2.schema.json",
                     "factory/specs/changes/interfaces/lineage-changes.schema.json"):
        files[relative] = hashlib.sha256((root / relative).read_bytes()).hexdigest()
    return {"runtime_files": files, "runtime_files_sha256": digest(files), "python_version": sys.version.split()[0],
            "dependencies": {name: importlib.metadata.version(name) for name in ("confluent-kafka", "neo4j", "pyarrow", "jsonschema")}}


def validate_addresses(broker, unavailable_broker, bolt_url, load_url):
    for address in (broker, unavailable_broker):
        if address is not None and (not isinstance(address, str) or not re.fullmatch(r"[a-zA-Z0-9._-]+:[0-9]{1,5}", address)
                                    or not 1 <= int(address.rsplit(":", 1)[1]) <= 65535):
            raise ValueError("Invalid twin broker endpoint")
    bolt, load = urlsplit(bolt_url), urlsplit(load_url) if load_url else None
    if (bolt.scheme != "bolt" or not bolt.hostname or bolt.username or bolt.password or bolt.path not in ("", "/") or bolt.query or bolt.fragment
            or (load is not None and (load.scheme != "http" or not load.hostname or load.username or load.password or load.path != "/stats/requests" or load.query or load.fragment))):
        raise ValueError("Invalid twin service endpoint")


def run_measurement(args, settings, *, load_probe=None, receipt_probe=None):
    """Host-driver API; optional probe returns only aggregate load counts/state.

The caller must run this on its main thread. A signal deadline bounds work;
owned subprocesses and remote resources then receive bounded cleanup attempts.
An existing earlier alarm is respected and restored with elapsed time removed.
Deadlines escaping setup are converted to TimeoutError for caller cleanup.
"""
    settings.validate()
    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.setitimer(signal.ITIMER_REAL, 0)
    started = time.monotonic()
    def expired(signum, frame):
        raise MeasurementDeadline()
    budget = min(settings.overall_timeout, previous_timer[0]) if previous_timer[0] else settings.overall_timeout
    try:
        signal.signal(signal.SIGALRM, expired)
        signal.setitimer(signal.ITIMER_REAL, budget)
        report = _run_measurement(args, settings, load_probe=load_probe, receipt_probe=receipt_probe)
        validate_metadata_report(report)
        return report
    except MeasurementDeadline:
        # The pilot catches Exception, so setup deadlines must not skip its
        # ordered shutdown. Do not manufacture a report before source binding.
        raise TimeoutError("Measurement deadline exceeded") from None
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        if previous_timer[0]:
            signal.setitimer(signal.ITIMER_REAL, max(0.001, previous_timer[0] - (time.monotonic() - started)), previous_timer[1])


def _run_measurement(args, settings, *, load_probe=None, receipt_probe=None):
    settings.validate()
    if (load_probe is not None and not callable(load_probe)) or (receipt_probe is not None and not callable(receipt_probe)):
        raise ValueError("Invalid observation callback")
    validate_addresses(args.broker, args.unavailable_broker, args.bolt_url, args.load_url)
    if not args.load_url and load_probe is None:
        raise ValueError("A live load probe is required")
    for value in (args.source_sha256, args.config_sha256):
        if not re.fullmatch("[0-9a-f]{64}", value):
            raise ValueError("Invalid source/config binding")
    run_id = uuid.uuid4().hex
    acquire_state(args.state_dir, run_id)
    binding = source_binding()
    names = owned_names(run_id)
    event_profile = "actual_reference_worker" if receipt_probe is not None else "isolated_receiver"
    report = {"schema_version": 2, "run_id": run_id, "status": "failed", "claims": scope_claims(),
              "started_at": utc(), "started_monotonic_ns": time.perf_counter_ns(),
              "clock": "perf_counter_ns_client_and_observer_same_process",
              "event_profile": event_profile,
              "configuration": asdict(settings), "owned_resources": names,
              "source_binding": binding, "source_manifest_sha256": args.source_sha256,
              "source_hash_kind": "explicit_checkout_file_manifest",
              "orchestrator_config_sha256": args.config_sha256, "supplied_hashes_verified_by": "orchestrator",
              "failure_categories": [], "request": None, "visibility": None,
              "fault": {"model": "caller_supplied_unavailable_endpoint" if args.unavailable_broker else "reserved_non_listening_loopback_port",
                        "broker_endpoint_sha256": None, "broker_process_history_verified": False}}
    resources = (ExistingRuntimeResources(args.state_dir, run_id, args.broker, args.bolt_url, receipt_probe=receipt_probe)
                 if receipt_probe is not None else RuntimeResources(args.state_dir, run_id, args.broker, args.bolt_url))
    sampler = LoadSampler(load_probe if load_probe is not None else lambda: read_load(args.load_url), run_id)
    reserved = None
    try:
        # Fork while runtime clients and all measurement request threads are absent.
        # The dedicated callback/recorder is child-owned for its entire lifetime.
        sampler.start()
        reserved = socket.socket()
        if not args.unavailable_broker:
            # Reserve without listen: real ECONNREFUSED and no port takeover race.
            reserved.bind(("127.0.0.1", 0))
        unavailable = args.unavailable_broker or "127.0.0.1:" + str(reserved.getsockname()[1])
        report["fault"]["broker_endpoint_sha256"] = hashlib.sha256(unavailable.encode()).hexdigest()
        resources.start()
        event_time = utc()
        report["synthetic_event_time"] = event_time
        config = {"run_id": run_id, "event_time": event_time, "broker": args.broker, "unavailable_broker": unavailable,
                  "visibility_samples": settings.visibility_samples, "queue_size": settings.queue_size, "send_timeout": settings.send_timeout,
                  "visibility_send_timeout": settings.visibility_send_timeout, "event_profile": event_profile,
                  "visibility_topic": "lineage.evidence" if receipt_probe is not None else names["evidence_topic"]}
        sampler.sample_once()
        report["request"], request_stats = measure_requests(args.state_dir, config, settings)
        if report["request"]["failure_category"] == "overall_deadline":
            raise MeasurementDeadline()
        sampler.sample_once()
        visibility_state = args.state_dir / "visibility-producer"
        visibility_state.mkdir(mode=0o700)
        with ProducerProcess(visibility_state, {**config, "fault_enabled": False}) as producer:
            events = [make_event(run_id, i, event_time, event_profile) for i in range(settings.visibility_samples)]
            report["visibility"] = measure_visibility(producer.port, settings, resources, events, sampler)
            if report["visibility"]["failure_category"] == "overall_deadline":
                raise MeasurementDeadline()
            sampler.sample_once()
            combined = combine_stats([request_stats, producer.stats()])
            if combined is not None:
                report["producer_final"] = combined
    except MeasurementDeadline:
        report["failure_categories"].append("overall_deadline")
    except Exception:
        report["failure_categories"].append("measurement_execution_unavailable")
    finally:
        # Cleanup receives a separate fixed budget after the measurement deadline.
        signal.setitimer(signal.ITIMER_REAL, 0)
        if reserved is not None:
            reserved.close()
        sampler.close()
        report["cleanup"] = resources.close()
        report["failure_categories"].extend(report["cleanup"]["failure_categories"])
    report["finished_at"] = utc()
    report["finished_monotonic_ns"] = time.perf_counter_ns()
    report["load"] = load_summary(sampler.samples, report["visibility"]["samples"] if report["visibility"] else (), sampler.metadata())
    if sampler.failure:
        report["failure_categories"].append("load_sampling_unavailable")
    if report["request"] is None:
        report["request_unavailable_population"] = {"planned_per_arm": settings.request_samples,
                                                   "attempted": None, "censored_or_failed": 2 * settings.request_samples}
    if report["visibility"] is None:
        report["visibility_unavailable_population"] = {"planned": settings.visibility_samples,
                                                       "attempted": None, "censored_or_failed": settings.visibility_samples}
    try:
        unchanged = source_binding() == binding
    except Exception:
        unchanged = False
    if not unchanged:
        report["failure_categories"].append("runtime_source_changed")
    report["scoped_checks"] = scoped_checks(report)
    if all(report["scoped_checks"].values()) and not report["failure_categories"]:
        report["status"] = "measured_scoped_checks_passed"
    return report


def validate_metadata_report(value):
    """Reject unknown fields, source values, claims and reports over one MiB.

This is also the host controller's artifact boundary. No validation error
includes an offending instance, endpoint, exception text or payload value.
"""
    from jsonschema import Draft202012Validator, FormatChecker
    def obj(properties, required=None):
        return {"type": "object", "properties": properties, "required": list(properties) if required is None else required,
                "additionalProperties": False}
    def array(items, maximum=10000):
        return {"type": "array", "items": items, "maxItems": maximum}
    integer = {"type": "integer", "minimum": 0, "maximum": 2 ** 63 - 1}
    number = {"type": "number", "minimum": 0, "maximum": 2 ** 63 - 1}
    nullable_int = {"anyOf": [integer, {"type": "null"}]}
    nullable_number = {"anyOf": [number, {"type": "null"}]}
    boolean = {"type": "boolean"}
    sha = {"type": "string", "pattern": "^[0-9a-f]{64}$"}
    at = {"type": "string", "format": "date-time", "maxLength": 40}
    identifier = {"type": "string", "pattern": "^[0-9a-f]{32}$"}
    statuses = {"enum": ["ok", "client_error", "http_error", "emission_dropped", "not_attempted", "timed_out", "invalid_duration",
                         "overall_deadline", "ingestion_worker_exited", "identity_or_clock_invalid", "visibility_observation_unavailable"]}
    failures = {"enum": ["overall_deadline", "measurement_execution_unavailable", "runtime_source_changed",
                         "worker_cleanup_unavailable", "namespace_cleanup_unavailable", "consumer_group_cleanup_unavailable", "topic_cleanup_unavailable",
                         "topic_creation_ownership_uncertain", "load_sampling_unavailable"]}
    stats = obj({**{key: integer for key in ("handler_errors", "handled_requests")},
                 **{key: boolean for key in ("fault_emitter_created", "visibility_emitter_created")},
                 **{name: obj({key: integer for key in ("accepted", "sent", "dropped", "invalid", "failed", "pending")})
                    for name in ("fault_emitter", "visibility_emitter")}})
    summary_properties = {"method": {"const": "nearest_rank_failures_and_missing_at_positive_infinity"},
        "percentile": {"enum": [95, 99]}, "denominator": integer, "completed": integer, "censored_or_failed": integer,
        "invalid_success_durations": integer,
        "all_successful": boolean, "percentile_ms": nullable_number, "percentile_censored": boolean}
    request_row = obj({"sequence": integer, "mode": {"enum": ["on", "off"]}, "started_ns": integer,
                       "status": statuses, "duration_ns": nullable_int}, ["sequence", "mode", "status", "duration_ns"])
    request = obj({"off": obj(summary_properties), "on": obj(summary_properties), "samples": array(request_row, 4000),
        "p99_delta_ms": {"anyOf": [{"type": "number", "minimum": -100000, "maximum": 100000}, {"type": "null"}]},
        "bar_ms_exclusive": {"const": 1}, "warmup_planned_per_arm": integer, "warmup_attempted": integer,
        "additional_fault_probe_planned": {"enum": [0, 1, 2]},
        "warmup_errors": integer, "counterbalance": {"const": "separate_process_off_on_on_off"},
        "blocks": array(obj({"block": integer, "mode": {"enum": ["off", "on"]},
            "process_role": {"enum": ["emitter_disabled_http_producer", "emitter_enabled_http_producer"]},
            "process_identity_sha256": {"anyOf": [sha, {"type": "null"}]}, "samples_planned": integer,
            "samples_attempted": integer, "warmup_planned": integer, "fault_observed_before_samples": boolean,
            "final": {"anyOf": [stats, {"type": "null"}]}}), 4),
        "before": {"anyOf": [stats, {"type": "null"}]}, "actual_fault_observed_before_samples": boolean,
        "failure_category": {"enum": [None, "overall_deadline", "request_measurement_unavailable"]}})
    visibility_row = obj({"sequence": integer, "event_sha256": sha, "status": statuses, "duration_ns": nullable_int,
                          "started_ns": integer, "http_duration_ns": integer, "lower_bound_ns": integer},
                         ["sequence", "event_sha256", "status", "duration_ns"])
    visibility = obj({**summary_properties, "samples": array(visibility_row, 500), "bar_ms_inclusive": {"const": 900000},
        "poll_interval_seconds": {"const": 0.1}, "elapsed_ns": integer,
        "failure_category": {"enum": [None, "overall_deadline", "ingestion_worker_exited", "identity_or_clock_invalid", "visibility_observation_unavailable"]},
        "observation": {"const": "accepted_receipt_parquet_hash_plus_exact_graph_relationship_and_evidence_identity"}})
    load_row = obj({"at": at, "monotonic_ns": integer, "probe_started_ns": integer, "probe_finished_ns": integer,
                    "probe_status": {"enum": ["complete", "unavailable", "timed_out"]}, "available": boolean,
                    "state": {"enum": ["running", "spawning", "ready", "stopped", "stopping", "cleanup"]},
                    "user_count": integer, "num_requests": integer},
                   ["at", "monotonic_ns", "probe_started_ns", "probe_finished_ns", "probe_status", "available"])
    sampler = obj({"mode": {"const": "owned_fork_process"}, "clock": {"const": "shared_host_perf_counter_ns"},
        "startup_order": {"const": "before_runtime_clients_and_request_threads"}, "python_threads_at_start": integer,
        "os_threads_at_start": integer,
        "started": boolean, "joined": boolean, "forced_termination": boolean,
        "failure_category": {"enum": [None, "unsafe_fork_context", "load_sampler_limit", "load_sampler_unavailable",
                                       "load_sampler_forced_stop", "load_sampler_shutdown_unavailable"]},
        "process_identity_sha256": {"anyOf": [sha, {"type": "null"}]},
        "max_samples": {"const": LOAD_MAX_SAMPLES}, "probe_timeout_seconds": {"const": LOAD_PROBE_TIMEOUT},
        "stop_grace_seconds": {"const": LOAD_STOP_GRACE}, "interval_seconds": {"const": LOAD_SAMPLE_INTERVAL}})
    overlap = obj({"status": {"enum": ["observed", "overlap_unproven"]},
        "reason": {"enum": ["no_visibility_interval", "insufficient_probe_resolution", "no_contained_progress", "contained_progress", "sampler_lifecycle_unproven"]},
        "coverage": array(obj({"start_ns": integer, "end_ns": integer}), 500),
        "proof_sample_indices": array(integer, 2), "request_count_delta": nullable_int})
    file_hashes = {"type": "object", "minProperties": 3, "maxProperties": 100,
                  "patternProperties": {r"^(lineage/[a-z_]+\.py|twin/measure\.py|factory/parameters\.yaml|factory/specs/evidence/interfaces/envelope-v2\.schema\.json|factory/specs/changes/interfaces/lineage-changes\.schema\.json)$": sha},
                  "additionalProperties": False}
    version = {"type": "string", "pattern": r"^[0-9]+(\.[0-9]+){1,3}([a-zA-Z0-9.+-]*)$", "maxLength": 50}
    properties = {"schema_version": {"const": 2}, "run_id": identifier,
        "status": {"enum": ["failed", "measured_scoped_checks_passed"]}, "claims": {"const": scope_claims()},
        "started_at": at, "finished_at": at, "synthetic_event_time": at,
        "started_monotonic_ns": integer, "finished_monotonic_ns": integer,
        "clock": {"const": "perf_counter_ns_client_and_observer_same_process"},
        "event_profile": {"enum": ["isolated_receiver", "actual_reference_worker"]},
        "configuration": obj({name: integer if type(default) is int else number for name, default in asdict(Settings()).items()}),
        "owned_resources": obj({"namespace": {"type": "string", "pattern": "^lineage-measure-[0-9a-f]{32}$"},
                                "consumer_group": {"type": "string", "pattern": "^lineage-measure-[0-9a-f]{32}$"},
                                **{name: {"type": "string", "pattern": r"^lineage\.measure\.[0-9a-f]{32}\." + suffix + "$"}
                                   for name, suffix in (("evidence_topic", "evidence"), ("changes_topic", "changes"))}}),
        "source_binding": obj({"runtime_files": file_hashes, "runtime_files_sha256": sha, "python_version": version,
                               "dependencies": obj({name: version for name in ("confluent-kafka", "neo4j", "pyarrow", "jsonschema")})}),
        "source_manifest_sha256": sha, "source_hash_kind": {"const": "explicit_checkout_file_manifest"},
        "orchestrator_config_sha256": sha,
        "supplied_hashes_verified_by": {"const": "orchestrator"}, "failure_categories": array(failures, 20),
        "request": {"anyOf": [request, {"type": "null"}]}, "visibility": {"anyOf": [visibility, {"type": "null"}]},
        "producer_final": stats,
        "request_unavailable_population": obj({"planned_per_arm": integer, "attempted": {"type": "null"}, "censored_or_failed": integer}),
        "visibility_unavailable_population": obj({"planned": integer, "attempted": {"type": "null"}, "censored_or_failed": integer}),
        "fault": obj({"model": {"enum": ["caller_supplied_unavailable_endpoint", "reserved_non_listening_loopback_port"]},
                      "broker_endpoint_sha256": {"anyOf": [sha, {"type": "null"}]}, "broker_process_history_verified": {"const": False}}),
        "cleanup": obj({"owned_worker_stopped": boolean, "namespace_removed": boolean, "topics_created": integer,
                        "topics_removed": integer, "uncertain_topic_creations": integer,
                        "consumer_group_removed": boolean, "failure_categories": array(failures, 20)}),
        "load": obj({"samples": array(load_row, LOAD_MAX_SAMPLES), "all_available": boolean, "all_active_at_least_five_users": boolean,
                     "counter_monotonic": boolean,
                     "request_count_delta": {"anyOf": [{"type": "integer", "minimum": -(2 ** 63 - 1), "maximum": 2 ** 63 - 1}, {"type": "null"}]},
                     "visibility_overlap": overlap, "sampler": sampler, "holds": boolean}),
        "scoped_checks": obj({name: boolean for name in ("python_request_p99_delta_under_1ms_with_real_transport_failure",
            "runtime_http_to_visible_p95_at_most_15_minutes", "concurrent_five_user_reference_load_observed")})}
    required = [name for name in properties if name not in {"producer_final", "synthetic_event_time", "request_unavailable_population", "visibility_unavailable_population"}]
    try:
        if len(canonical(value).encode()) > 1024 * 1024:
            raise ValueError()
        validator = Draft202012Validator(obj(properties, required), format_checker=FormatChecker())
        if next(validator.iter_errors(value), None) is not None:
            raise ValueError()
        Settings(**value["configuration"]).validate()
        if value["owned_resources"] != owned_names(value["run_id"]):
            raise ValueError()
        if digest(value["source_binding"]["runtime_files"]) != value["source_binding"]["runtime_files_sha256"]:
            raise ValueError()
        elapsed_ns(value["started_monotonic_ns"], value["finished_monotonic_ns"])
        for arm in ("off", "on"):
            if value["request"]:
                expected = distribution([row for row in value["request"]["samples"] if row["mode"] == arm],
                                        expected=value["configuration"]["request_samples"], percentile=99)
                if value["request"][arm] != expected:
                    raise ValueError()
        if value["request"]:
            request = value["request"]
            if len(request["samples"]) != value["configuration"]["request_samples"] * 2:
                raise ValueError()
            expected_delta = (request["on"]["percentile_ms"] - request["off"]["percentile_ms"]
                              if all(request[arm]["percentile_ms"] is not None for arm in ("off", "on")) else None)
            if request["p99_delta_ms"] != expected_delta:
                raise ValueError()
            offsets = {"off": 0, "on": 0}
            identities = set()
            for index, block in enumerate(request["blocks"]):
                mode = ("off", "on", "on", "off")[index]
                first = offsets[mode] == 0
                planned = value["configuration"]["request_samples"] // 2 if first else value["configuration"]["request_samples"] - offsets[mode]
                attempted = sum(row["mode"] == mode and offsets[mode] <= row["sequence"] < offsets[mode] + planned
                                and row["status"] != "not_attempted" for row in request["samples"])
                if (block["block"] != index or block["mode"] != mode or block["samples_planned"] != planned
                        or block["samples_attempted"] != attempted
                        or block["process_role"] != "emitter_" + ("disabled" if mode == "off" else "enabled") + "_http_producer"):
                    raise ValueError()
                identity = block["process_identity_sha256"]
                if identity is not None:
                    if identity in identities:
                        raise ValueError()
                    identities.add(identity)
                elif attempted:
                    raise ValueError()
                if block["final"] is not None:
                    final = block["final"]
                    if final["fault_emitter_created"] != (mode == "on") or final["visibility_emitter_created"]:
                        raise ValueError()
                    if mode == "off" and any(final["fault_emitter"].values()):
                        raise ValueError()
                offsets[mode] += planned
            fault_before = len(request["blocks"]) == 4 and all(block["fault_observed_before_samples"] for block in request["blocks"] if block["mode"] == "on")
            if request["actual_fault_observed_before_samples"] != fault_before:
                raise ValueError()
        if value["visibility"]:
            expected = distribution(value["visibility"]["samples"], expected=value["configuration"]["visibility_samples"], percentile=95)
            if any(value["visibility"][key] != item for key, item in expected.items()):
                raise ValueError()
            if "synthetic_event_time" not in value:
                raise ValueError()
            if len(value["visibility"]["samples"]) != value["configuration"]["visibility_samples"]:
                raise ValueError()
            for row in value["visibility"]["samples"]:
                if row["event_sha256"] != digest(make_event(value["run_id"], row["sequence"], value["synthetic_event_time"], value["event_profile"])):
                    raise ValueError()
        for section in ("request", "visibility"):
            for row in value[section]["samples"] if value[section] else []:
                if row["status"] == "ok" and (row.get("duration_ns") is None or row["duration_ns"] <= 0):
                    raise ValueError()
                if "started_ns" in row:
                    elapsed_ns(value["started_monotonic_ns"], row["started_ns"])
                    elapsed_ns(row["started_ns"] + (row.get("duration_ns") or row.get("lower_bound_ns") or row.get("http_duration_ns") or 0),
                               value["finished_monotonic_ns"])
        previous_sample_ns = value["started_monotonic_ns"]
        for row in value["load"]["samples"]:
            validate_load_sample(row)
            elapsed_ns(previous_sample_ns, row["probe_started_ns"])
            elapsed_ns(row["probe_finished_ns"], value["finished_monotonic_ns"])
            previous_sample_ns = row["probe_finished_ns"]
        sampler_value = value["load"]["sampler"]
        if sampler_value["started"] and (sampler_value["python_threads_at_start"] != 1 or sampler_value["os_threads_at_start"] != 1
                                         or sampler_value["process_identity_sha256"] is None):
            raise ValueError()
        if value["load"] != load_summary(value["load"]["samples"], value["visibility"]["samples"] if value["visibility"] else (), sampler_value) or value["scoped_checks"] != scoped_checks(value):
            raise ValueError()
        passed = all(value["scoped_checks"].values()) and not value["failure_categories"]
        if (value["status"] == "measured_scoped_checks_passed") != passed:
            raise ValueError()
    except Exception:
        raise ValueError("Invalid metadata measurement report") from None


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "_server":
        serve(argv[1])
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("state-dir", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("source-sha256", "config-sha256", "broker", "bolt-url", "load-url"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--unavailable-broker")
    defaults = Settings()
    for name in ("request_samples", "visibility_samples", "clients", "warmup_requests", "queue_size"):
        parser.add_argument("--" + name.replace("_", "-"), type=int, default=getattr(defaults, name))
    for name in ("request_timeout", "visibility_timeout", "overall_timeout", "send_timeout", "visibility_send_timeout"):
        parser.add_argument("--" + name.replace("_", "-"), type=float, default=getattr(defaults, name))
    args = parser.parse_args(argv)
    settings = Settings(**{name: getattr(args, name) for name in asdict(defaults)})
    try:
        settings.validate()
        if args.output.exists():
            raise ValueError("Output already exists")
        args.output.parent.mkdir(parents=True, exist_ok=True)
        def interrupted(signum, frame):
            raise MeasurementDeadline()
        signal.signal(signal.SIGALRM, interrupted)
        signal.signal(signal.SIGTERM, interrupted)
        report = run_measurement(args, settings)
        write_json(args.output, report)
        print(canonical({"status": report["status"], "run_id": report["run_id"]}))
        return 0 if report["status"] == "measured_scoped_checks_passed" else 1
    except (Exception, MeasurementDeadline):
        print('{"status":"failed","category":"configuration_or_measurement_unavailable"}')
        return 2
    finally:
        signal.alarm(0)


if __name__ == "__main__":
    raise SystemExit(main())
