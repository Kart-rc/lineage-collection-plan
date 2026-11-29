"""WP-18 / IA-6: actual metadata alert delivery, durable retry and fail-open CI."""
from __future__ import annotations

import fcntl
import json
import os
import socket
import stat
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import lineage.alerts as alerts
from lineage.alerts import AlertOutbox, DeliveryConfig, deliver_alerts, unavailable_alert
from lineage.ci import main, scan

SECRET = "credential-and-payload-must-not-be-persisted"


@pytest.fixture(autouse=True)
def isolated_delivery_environment(monkeypatch):
    for name in tuple(os.environ):
        if name.startswith("LINEAGE_ALERT_"):
            monkeypatch.delenv(name)


@pytest.fixture
def alert():
    return unavailable_alert(repository="demo", commit="a" * 40, stage="merged", observed_at="2026-11-28T12:00:00Z")


@contextmanager
def receiver(callback=None, *, port=0, receipts=None):
    received = []
    if receipts:
        receipts.mkdir(parents=True, exist_ok=True)
    accepted = {"sha256:" + path.stem for path in receipts.glob("*.json")} if receipts else set()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.append({"body": body, "idempotency_key": self.headers.get("Idempotency-Key"),
                             "authorization": self.headers.get("Authorization")})
            duplicate = body["alert_id"] in accepted
            if receipts and not duplicate:
                path = receipts / (body["alert_id"].removeprefix("sha256:") + ".json")
                with path.open("xb") as handle:
                    handle.write(json.dumps(body).encode())
                    handle.flush()
                    os.fsync(handle.fileno())
                descriptor = os.open(receipts, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
            accepted.add(body["alert_id"])
            status, payload = (200, {"alert_id": body["alert_id"], "status": "duplicate" if duplicate else "accepted"})
            if callback:
                result = callback(self, body, len(received))
                if result is None:
                    self.close_connection = True
                    return
                status, payload = result
            encoded = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            try:
                self.wfile.write(encoded)
            except (BrokenPipeError, ConnectionResetError):
                pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/alerts", received, accepted
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def records(root, kind="pending"):
    directories = ("pending", "deferred") if kind == "pending" else (kind,)
    return [json.loads(path.read_text()) for directory in directories for path in sorted((root / directory).glob("*.json"))]


def pending_path(root):
    return next(path for directory in ("pending", "deferred") for path in (root / directory).glob("*.json"))


def persisted(root):
    return "\n".join(path.read_text() for path in root.rglob("*.json"))


def test_default_queues_without_sending_and_keeps_first_observation(tmp_path, alert, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unconfigured delivery must not start a network worker")
    monkeypatch.setattr(alerts.subprocess, "run", forbidden)
    first = deliver_alerts(tmp_path, alert=alert)
    repeated = {**alert, "observed_at": "2026-11-28T13:00:00Z"}
    second = deliver_alerts(tmp_path, alert=repeated)
    assert first["status"] == second["status"] == "unconfigured"
    assert first["configured"] is False
    assert first["pending"] == second["pending"] == 1
    assert first["current_alert_status"] == "pending"
    assert first["acknowledged"] == first["attempted"] == 0
    assert records(tmp_path)[0]["alert"] == alert


def test_real_socket_delivery_and_durable_ack_skip_duplicates(tmp_path, alert):
    with receiver() as (endpoint, received, accepted):
        first = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint,
                               environ={"LINEAGE_ALERT_BEARER_TOKEN": SECRET})
        second = deliver_alerts(tmp_path, alert={**alert, "observed_at": "2026-11-28T14:00:00Z"}, endpoint=endpoint)
    assert first["status"] == "delivered"
    assert first["pending"] == 0 and first["acknowledged"] == first["attempted"] == 1
    assert second["current_alert_status"] == "acknowledged" and second["attempted"] == 0
    assert len(received) == len(accepted) == 1
    assert received[0] == {"body": alert, "idempotency_key": alert["alert_id"], "authorization": "Bearer " + SECRET}
    assert records(tmp_path, "acknowledged")[0]["ack_status"] == "accepted"
    assert SECRET not in persisted(tmp_path) and endpoint not in persisted(tmp_path)


def cli_drain(root, endpoint, **environment):
    result = subprocess.run([sys.executable, "-m", "lineage.ci", "deliver-alerts", "--alert-outbox", str(root)],
                            env={**os.environ, "LINEAGE_ALERT_ENDPOINT": endpoint,
                                 "LINEAGE_ALERT_MAX_ATTEMPTS": "1", "LINEAGE_ALERT_RETRY_DELAY_SECONDS": "0.01",
                                 **environment}, capture_output=True, text=True, timeout=10)
    assert result.returncode == 0 and not result.stderr, result.stderr
    return json.loads(result.stdout)


def test_unreachable_receiver_then_fresh_process_retry(tmp_path, alert):
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    endpoint = f"http://127.0.0.1:{port}/alerts"
    first = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint, max_attempts=1, retry_delay_seconds=0.01)
    assert first["status"] == "pending" and first["pending"] == 1
    assert first["errors"] == ["receiver_unavailable"]
    assert records(tmp_path)[0]["attempts"] == 1
    with receiver(port=port) as (endpoint, received, accepted):
        recovered = cli_drain(tmp_path, endpoint)
    assert recovered["pending"] == 0 and recovered["acknowledged"] == 1
    assert received[0]["body"]["alert_id"] == alert["alert_id"]
    assert len(accepted) == 1
    assert records(tmp_path, "acknowledged")[0]["attempts"] == 2


def test_lost_ack_retries_same_id_and_accepts_receiver_duplicate_after_restart(tmp_path, alert):
    def ambiguous(handler, body, count):
        if count == 1:
            return None  # Receiver committed the ID but the connection died before acknowledgment.
        return 200, {"alert_id": body["alert_id"], "status": "duplicate"}
    with receiver(ambiguous) as (endpoint, received, accepted):
        first = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint, max_attempts=1, retry_delay_seconds=0.01)
        assert first["pending"] == 1
        recovered = cli_drain(tmp_path, endpoint)
    assert recovered["pending"] == 0 and recovered["acknowledged"] == 1
    assert len(received) == 2 and len(accepted) == 1
    assert received[0]["body"] == received[1]["body"]
    assert records(tmp_path, "acknowledged")[0]["ack_status"] == "duplicate"


def test_client_and_receiver_restart_preserve_one_durable_receipt(tmp_path, alert):
    box, receipts = tmp_path / "outbox", tmp_path / "receiver-receipts"
    with receiver(lambda *args: None, receipts=receipts) as (endpoint, first_received, _):
        first = deliver_alerts(box, alert=alert, endpoint=endpoint, max_attempts=1, retry_delay_seconds=0.01)
    assert first["pending"] == 1 and len(first_received) == 1
    port = int(endpoint.split(":")[2].split("/")[0])
    with receiver(port=port, receipts=receipts) as (endpoint, retried, accepted):
        recovered = cli_drain(box, endpoint)
    assert recovered["pending"] == 0 and recovered["acknowledged"] == 1
    assert len(list(receipts.glob("*.json"))) == len(accepted) == len(retried) == 1
    assert first_received[0]["body"] == retried[0]["body"]
    assert records(box, "acknowledged")[0]["ack_status"] == "duplicate"


@pytest.mark.parametrize("ack", [b"not-json", b"x" * 2048, [], {},
                                      {"alert_id": "wrong", "status": "accepted"},
                                      {"alert_id": "correct", "status": "pending"},
                                      {"alert_id": "correct", "status": "accepted", "payload": SECRET}])
def test_malformed_ack_never_clears_pending_or_persists_response(tmp_path, alert, ack):
    if isinstance(ack, dict):
        ack = {**ack, "alert_id": alert["alert_id"] if ack.get("alert_id") == "correct" else ack.get("alert_id")}
    with receiver(lambda *args: (200, ack)) as (endpoint, received, accepted):
        report = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint, max_attempts=1)
    assert report["pending"] == 1 and report["acknowledged"] == 0
    assert report["errors"] == ["invalid_ack"]
    assert not records(tmp_path, "acknowledged")
    assert SECRET not in persisted(tmp_path)


def test_retries_are_bounded_and_backoff_survives_restart(tmp_path, alert):
    with receiver(lambda *args: (503, SECRET.encode())) as (endpoint, received, accepted):
        report = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint, max_attempts=3, retry_delay_seconds=0.01)
        row = records(tmp_path)[0]
        assert report["attempted"] == len(received) == row["attempts"] == 3
        # A future retry deadline is durable and respected by a new invocation.
        row["next_attempt_at"] = time.time() + 60
        path = pending_path(tmp_path)
        path.write_text(json.dumps(row))
        restarted = deliver_alerts(tmp_path, endpoint=endpoint, budget_seconds=0.1)
    assert restarted["attempted"] == 0 and restarted["pending"] == 1
    assert row["last_error"] == "http_rejected"
    assert SECRET not in persisted(tmp_path)


def test_slow_response_is_bounded_by_whole_attempt_and_budget(tmp_path, alert):
    def slow(handler, body, count):
        handler.send_response(200)
        handler.send_header("Content-Length", "999")
        handler.end_headers()
        try:
            for _ in range(30):
                handler.wfile.write(b" ")
                handler.wfile.flush()
                time.sleep(0.04)
        except (BrokenPipeError, ConnectionResetError):
            pass
        return None
    with receiver(slow) as (endpoint, received, accepted):
        began = time.monotonic()
        report = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint, max_attempts=10,
                                timeout_seconds=0.2, budget_seconds=0.45, retry_delay_seconds=0.01)
        elapsed = time.monotonic() - began
    assert report["status"] == "pending" and report["current_alert_status"] == "pending"
    assert report["acknowledged"] == 0 and report["pending_lower_bound"] == 1
    if report["pending_count_complete"]:
        # Backoff can exceed the remaining budget before the deadline itself,
        # leaving enough time to count the one unresolved record accurately.
        assert report["pending"] == 1 and report["backlog_state"] == "pending" and report["blocked"] == 0
    else:
        assert report["pending"] is None and report["backlog_state"] == "incomplete" and report["blocked"] is None
        assert report["budget_exhausted"] is True
    pending = records(tmp_path)
    assert len(pending) == 1 and pending[0]["alert"] == alert
    assert records(tmp_path, "acknowledged") == []
    assert "timeout" in report["errors"]
    assert report["attempted"] <= 3
    assert elapsed < 1.5


def test_redirect_is_not_followed(tmp_path, alert):
    with receiver() as (target, target_received, _):
        def redirect(handler, body, count):
            handler.send_response(307)
            handler.send_header("Location", target)
            handler.end_headers()
            return None
        with receiver(redirect) as (endpoint, received, _):
            report = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint, max_attempts=1)
    assert report["errors"] == ["http_rejected"] and report["pending"] == 1
    assert len(received) == 1 and not target_received


def test_ambiguous_duplicate_ack_fields_are_rejected(tmp_path, alert):
    body = ('{"alert_id":"wrong","alert_id":"' + alert["alert_id"] + '","status":"accepted"}').encode()
    with receiver(lambda *args: (200, body)) as (endpoint, _, _):
        report = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint, max_attempts=1)
    assert report["errors"] == ["invalid_ack"] and report["pending"] == 1


def test_ambient_proxy_cannot_redirect_the_configured_receiver(tmp_path, alert, monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1/" + SECRET)
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1/" + SECRET)
    monkeypatch.setenv("NO_PROXY", "")
    with receiver() as (endpoint, received, _):
        report = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint)
    assert report["status"] == "delivered" and len(received) == 1
    assert SECRET not in persisted(tmp_path) + json.dumps(report)


@pytest.mark.parametrize("settings", [
    {"endpoint": "file:///tmp/" + SECRET}, {"endpoint": "http://user:" + SECRET + "@127.0.0.1/"},
    {"endpoint": "http://127.0.0.1/?token=" + SECRET}, {"endpoint": "http://127.0.0.1/#" + SECRET},
    {"endpoint": "http://127.0.0.1:99999/"}, {"endpoint": "http://127.0.0.1/\r\n" + SECRET},
    {"timeout_seconds": "NaN"}, {"timeout_seconds": "inf"}, {"timeout_seconds": 0}, {"timeout_seconds": 5.1},
    {"budget_seconds": 11}, {"retry_delay_seconds": 0}, {"max_attempts": 0}, {"max_attempts": 11},
    {"max_attempts": SECRET}, {"max_attempts": 1.5}, {"max_attempts": True}, {"timeout_seconds": True},
    {"endpoint": False},
])
def test_invalid_configuration_is_safe_observable_and_keeps_pending(tmp_path, alert, settings, capsys):
    report = deliver_alerts(tmp_path, alert=alert, **settings)
    assert report["status"] == "configuration_error"
    assert report["errors"] == ["invalid_delivery_configuration"]
    assert report["attempted"] == 0 and report["pending"] == 1
    assert SECRET not in json.dumps(report) + persisted(tmp_path) + str(capsys.readouterr())


def test_bearer_header_validation_and_configuration_repr_are_safe(tmp_path, alert):
    with pytest.raises(ValueError, match="invalid alert delivery configuration"):
        DeliveryConfig(endpoint="http://127.0.0.1", bearer_token=SECRET + "\r\nHeader: value")
    config = DeliveryConfig(endpoint="https://receiver.example.invalid/" + SECRET, bearer_token=SECRET)
    assert SECRET not in repr(config)
    report = deliver_alerts(tmp_path, alert=alert, environ={"LINEAGE_ALERT_BEARER_TOKEN": SECRET + "\n"})
    assert report["status"] == "configuration_error"
    assert SECRET not in persisted(tmp_path) + json.dumps(report)


def test_ack_and_pending_surviving_crash_are_reconciled_without_resend(tmp_path, alert):
    with receiver() as (endpoint, received, _):
        assert deliver_alerts(tmp_path, alert=alert, endpoint=endpoint)["acknowledged"] == 1
        ack = next((tmp_path / "acknowledged").glob("*.json"))
        row = json.loads(ack.read_text())
        del row["acknowledged_at"], row["ack_status"]
        (tmp_path / "pending" / ack.name).write_text(json.dumps(row))
        report = deliver_alerts(tmp_path, endpoint=endpoint)
    assert report["pending"] == report["attempted"] == 0
    assert len(received) == 1


def test_failed_ack_persistence_preserves_retry_and_omits_exception(tmp_path, alert, monkeypatch):
    write = alerts._write
    def unavailable(path, value, **kwargs):
        if path.parent.name == "acknowledged":
            raise OSError(SECRET)
        return write(path, value, **kwargs)
    with receiver() as (endpoint, received, accepted):
        monkeypatch.setattr(alerts, "_write", unavailable)
        first = deliver_alerts(tmp_path, alert=alert, endpoint=endpoint)
        assert first["status"] == "storage_unavailable" and first["pending"] is None
        assert first["pending_count_complete"] is False and first["pending_lower_bound"] == 1
        assert first["attempted"] == 1 and first["acknowledged"] == 0
        monkeypatch.setattr(alerts, "_write", write)
        recovered = deliver_alerts(tmp_path, endpoint=endpoint)
    assert recovered["acknowledged"] == 1 and recovered["pending"] == 0
    assert len(received) == 2 and len(accepted) == 1
    assert SECRET not in persisted(tmp_path) + json.dumps(first)


def test_delivery_lock_does_not_block_enqueue_or_ci(tmp_path, alert):
    box = AlertOutbox(tmp_path)
    with (tmp_path / "delivery.lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = deliver_alerts(tmp_path, alert=alert, endpoint="http://127.0.0.1:1")
    assert report["status"] == "busy" and report["attempted"] == 0 and report["pending"] is None
    assert report["pending_count_complete"] is False
    assert records(tmp_path)[0]["alert"] == alert


def test_corrupt_outbox_is_visible_preserved_and_never_sent(tmp_path, alert):
    AlertOutbox(tmp_path).enqueue(alert)
    path = next((tmp_path / "pending").glob("*.json"))
    path.write_text(json.dumps({"payload": SECRET}))
    with receiver() as (endpoint, received, _):
        report = deliver_alerts(tmp_path, endpoint=endpoint)
    assert report["status"] == "pending" and report["pending"] == 1
    assert report["errors"] == ["outbox_record_invalid"] and report["attempted"] == 0
    assert not received and not path.exists()
    assert json.loads(next((tmp_path / "blocked").glob("*.json")).read_text()) == {"payload": SECRET}
    assert SECRET not in json.dumps(report)


def test_unwritable_outbox_is_fail_open_and_does_not_log_path(tmp_path, alert):
    path = tmp_path / SECRET
    path.write_text("not a directory")
    report = deliver_alerts(path, alert=alert, endpoint="http://127.0.0.1:1")
    assert report["status"] == "storage_unavailable"
    assert report["current_alert_status"] == "not_queued"
    assert SECRET not in json.dumps(report)


def test_stable_ids_distinguish_scope_and_reject_arbitrary_payload(alert):
    changed = unavailable_alert(repository="demo", commit="a" * 40, stage="proposed", pr=7)
    assert alert["alert_id"] != changed["alert_id"]
    with pytest.raises(ValueError, match="invalid alert metadata"):
        alerts._validate_alert({**alert, "payload": SECRET})


def test_invalid_alert_identity_cannot_enter_status_output(tmp_path):
    report = deliver_alerts(tmp_path, alert={"alert_id": SECRET, "payload": SECRET})
    assert report["current_alert_id"] is None and report["current_alert_status"] == "not_queued"
    assert SECRET not in json.dumps(report) + persisted(tmp_path)


def test_concurrent_enqueue_deduplicates_without_overwriting(tmp_path, alert):
    with ThreadPoolExecutor(max_workers=8) as pool:
        reports = list(pool.map(lambda _: deliver_alerts(tmp_path, alert=alert), range(24)))
    assert all(report["current_alert_status"] == "pending" for report in reports)
    assert len(records(tmp_path)) == 1
    with receiver() as (endpoint, received, _):
        report = deliver_alerts(tmp_path, endpoint=endpoint)
    assert report["pending"] == 0 and len(received) == 1


def test_explicit_empty_endpoint_overrides_environment_without_send(tmp_path, alert):
    with receiver() as (endpoint, received, _):
        report = deliver_alerts(tmp_path, alert=alert, endpoint="", environ={"LINEAGE_ALERT_ENDPOINT": endpoint})
    assert report["status"] == "unconfigured" and report["pending"] == 1 and not received


@pytest.fixture
def scan_repo(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    def git(*arguments):
        return subprocess.check_output(["git", "-C", str(repo), *arguments], stderr=subprocess.DEVNULL).decode().strip()
    git("init", "-q")
    (repo / ".lineage.yaml").write_text("version: 1\nrepository: alert-demo\nenvironment: twin\nowner: team-platform\n"
                                      "services:\n  - name: checkout\n    path: src/checkout\n")
    (repo / "src/checkout").mkdir(parents=True)
    (repo / "src/checkout/main.go").write_text("package main\n")
    git("add", ".")
    git("-c", "user.email=fixture@example.invalid", "-c", "user.name=Fixture", "commit", "-qm", "fixture")
    return repo, git("rev-parse", "HEAD")


@pytest.mark.parametrize("fault", ["unavailable", "connection", "timeout"])
def test_unavailable_scan_actually_delivers_alert_and_preserves_manifest(tmp_path, scan_repo, fault):
    repo, commit = scan_repo
    class FailingPublisher:
        def publish(self, *args, **kwargs):
            raise (ConnectionError if fault == "connection" else TimeoutError)(SECRET)
    with receiver() as (endpoint, received, _):
        result = scan(repository_dir=repo, commit=commit, stage="merged", stub=True,
                      out_dir=tmp_path / "scan", state_dir=tmp_path / "state",
                      transport="unavailable" if fault == "unavailable" else "local",
                      publisher=None if fault == "unavailable" else FailingPublisher(), alert_endpoint=endpoint)
    assert result["manifest"]["outcome"] == "unavailable"
    assert result["record"]["alert_delivery"]["current_alert_status"] == "acknowledged"
    assert len(received) == 1
    assert received[0]["body"]["repository"] == "alert-demo"
    assert received[0]["body"]["commit"] == commit
    assert not (tmp_path / "state/alert-demo/candidate-merged.json").exists()
    assert json.loads((tmp_path / "scan/comment.json").read_text())["posted"] is False
    assert SECRET not in persisted(tmp_path / "scan") + persisted(tmp_path / "state/alerts")


def test_delivery_has_no_effect_on_normalized_content_and_timing_includes_delivery(tmp_path, scan_repo):
    repo, commit = scan_repo
    plain = scan(repository_dir=repo, commit=commit, stage="merged", stub=True, transport="unavailable",
                 state_dir=tmp_path / "plain-state", out_dir=tmp_path / "plain")
    def delayed(handler, body, count):
        time.sleep(0.05)
        return 200, {"alert_id": body["alert_id"], "status": "accepted"}
    with receiver(delayed) as (endpoint, _, _):
        configured = scan(repository_dir=repo, commit=commit, stage="merged", stub=True, transport="unavailable",
                          state_dir=tmp_path / "configured-state", out_dir=tmp_path / "configured", alert_endpoint=endpoint)
    assert (tmp_path / "plain/scan-content.json").read_bytes() == (tmp_path / "configured/scan-content.json").read_bytes()
    assert plain["record"]["alert_delivery"]["status"] == "unconfigured"
    assert configured["record"]["alert_delivery"]["status"] == "delivered"
    assert configured["record"]["timings"]["total_ms"] >= 50
    assert configured["manifest"]["finished"] != plain["manifest"]["finished"]


def test_cli_environment_delivery_failures_stay_zero_and_pending(tmp_path, scan_repo, monkeypatch, capsys):
    repo, commit = scan_repo
    with receiver(lambda *args: (503, SECRET.encode())) as (endpoint, received, _):
        monkeypatch.setenv("LINEAGE_ALERT_ENDPOINT", endpoint)
        monkeypatch.setenv("LINEAGE_ALERT_MAX_ATTEMPTS", "1")
        monkeypatch.setenv("LINEAGE_ALERT_OUTBOX", str(tmp_path / "durable"))
        assert main(["scan", "--repo", str(repo), "--stage", "merged", "--commit", commit, "--stub",
                     "--transport", "unavailable", "--out", str(tmp_path / "out")]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["outcome"] == "unavailable" and report["alert_delivery"]["status"] == "pending"
    assert report["alert_delivery"]["pending"] == 1 and len(received) == 1
    assert SECRET not in persisted(tmp_path / "out") + persisted(tmp_path / "durable") + json.dumps(report)


def test_healthy_scan_retries_pending_without_changing_outcome(tmp_path, scan_repo):
    repo, commit = scan_repo
    box = tmp_path / "outbox"
    first = scan(repository_dir=repo, commit=commit, stage="merged", stub=True, transport="unavailable",
                 state_dir=tmp_path / "state", out_dir=tmp_path / "unavailable", alert_outbox=box)
    with receiver() as (endpoint, received, _):
        recovered = scan(repository_dir=repo, commit=commit, stage="merged", stub=True,
                         state_dir=tmp_path / "state", out_dir=tmp_path / "healthy", alert_outbox=box,
                         alert_endpoint=endpoint)
    assert first["manifest"]["outcome"] == "unavailable"
    assert recovered["manifest"]["outcome"] == "emitted" and recovered["record"]["alerts"] == []
    assert recovered["record"]["alert_delivery"]["acknowledged"] == 1 and len(received) == 1


def test_action_and_plain_cli_deliver_same_id_with_identical_normalized_scan(tmp_path, scan_repo):
    repo, commit = scan_repo
    root = Path(__file__).resolve().parents[1]
    common = {**os.environ, "PATH": str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"],
              "PYTHONPATH": str(root / "src"), "LINEAGE_REPO_ROOT": str(root),
              "LINEAGE_ALERT_MAX_ATTEMPTS": "1"}
    with receiver() as (endpoint, received, accepted):
        plain = subprocess.run([sys.executable, "-m", "lineage.ci", "scan", "--stage", "merged", "--commit", commit,
                                "--stub", "--transport", "unavailable", "--out", str(tmp_path / "plain"),
                                "--state-dir", str(tmp_path / "plain-state")], cwd=repo,
                               env={**common, "LINEAGE_ALERT_ENDPOINT": endpoint},
                               capture_output=True, text=True, timeout=10)
        action = subprocess.run(["bash", str(root / "lineage-ci/action.sh")], cwd=repo,
                                env={**common, "LINEAGE_ALERT_ENDPOINT": endpoint, "LINEAGE_STAGE": "merged",
                                     "LINEAGE_COMMIT": commit, "LINEAGE_STUB": "true", "LINEAGE_TRANSPORT": "unavailable",
                                     "LINEAGE_OUT": str(tmp_path / "action"),
                                     "LINEAGE_STATE_DIR": str(tmp_path / "action-state")},
                                capture_output=True, text=True, timeout=10)
    assert plain.returncode == action.returncode == 0
    assert json.loads(plain.stdout)["outcome"] == json.loads(action.stdout)["outcome"] == "unavailable"
    assert (tmp_path / "plain/scan-content.json").read_bytes() == (tmp_path / "action/scan-content.json").read_bytes()
    assert len(received) == 2 and len(accepted) == 1
    assert received[0]["body"]["alert_id"] == received[1]["body"]["alert_id"]
    assert records(tmp_path / "action-state/alerts", "acknowledged")[0]["ack_status"] == "duplicate"


def seed_backlog(root, count, *, future=True):
    box = AlertOutbox(root)
    for index in range(count):
        item = unavailable_alert(repository="backlog", commit=f"{index:040x}", stage="merged")
        row = {"alert": item, "attempts": 0, "next_attempt_at": time.time() + 3600 if future else 0, "last_error": None}
        (box.pending / (item["alert_id"].removeprefix("sha256:") + ".json")).write_text(json.dumps(row))
    return box


def test_5000_record_probe_stops_enumeration_at_shared_deadline(tmp_path, monkeypatch):
    seed_backlog(tmp_path, 5000)
    original = alerts._read
    def slow_read(*args, **kwargs):
        time.sleep(0.002)
        return original(*args, **kwargs)
    monkeypatch.setattr(alerts, "_read", slow_read)
    monkeypatch.setattr(alerts, "_attempt", lambda *args: pytest.fail("future records must not send"))
    with monkeypatch.context() as guard:
        guard.setattr(Path, "glob", lambda *args: pytest.fail("outbox enumeration must be lazy and bounded"))
        began = time.monotonic()
        report = deliver_alerts(tmp_path, endpoint="http://127.0.0.1:1", budget_seconds=0.05)
        elapsed = time.monotonic() - began
    assert elapsed < 0.20  # watchdog allowance for a single non-preemptible filesystem operation
    assert report["attempted"] == 0 and report["records_examined"] < alerts.MAX_RECORDS_PER_RUN
    assert report["directory_steps"] <= alerts.MAX_DIRECTORY_ENTRIES
    assert report["budget_exhausted"] is True
    assert report["pending"] is None and report["pending_count_complete"] is False
    assert report["pending_lower_bound"] > 0 and report["backlog_state"] == "incomplete"
    assert report["status"] == "pending"


@pytest.mark.parametrize("mode", ["unconfigured", "invalid", "busy"])
def test_large_backlog_counts_are_incomplete_on_every_non_delivery_path(tmp_path, monkeypatch, mode):
    seed_backlog(tmp_path, 5000)
    monkeypatch.setattr(alerts, "_read", lambda *args, **kwargs: pytest.fail("counting must not read records"))
    monkeypatch.setattr(alerts, "_attempt", lambda *args: pytest.fail("this path must not send"))
    settings = {} if mode == "unconfigured" else {"endpoint": "file:///invalid"} if mode == "invalid" else {"endpoint": "http://127.0.0.1:1"}
    with (tmp_path / "delivery.lock").open("a") as lock:
        if mode == "busy":
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = deliver_alerts(tmp_path, **settings)
    assert report["status"] == {"unconfigured": "unconfigured", "invalid": "configuration_error", "busy": "busy"}[mode]
    assert report["attempted"] == report["records_examined"] == 0
    assert report["pending"] is None and report["pending_count_complete"] is False
    assert report["pending_lower_bound"] >= 0
    assert report["work_limit_reached"] is (mode != "busy")
    assert report["directory_steps"] == (0 if mode == "busy" else alerts.MAX_DIRECTORY_ENTRIES)


def test_deferred_prefix_makes_progress_across_fresh_processes(tmp_path):
    box = seed_backlog(tmp_path, 130)
    # Pick a last-observed entry without assuming a filesystem ordering contract.
    paths = list(box.pending.iterdir())
    due = paths[-1]
    row = json.loads(due.read_text())
    row["next_attempt_at"] = 0
    due.write_text(json.dumps(row))
    script = ("import json,sys; import lineage.alerts as a; "
              "a._attempt=lambda *args: 'accepted'; "
              "print(json.dumps(a.deliver_alerts(sys.argv[1], endpoint='http://127.0.0.1:1', budget_seconds=.05, max_attempts=1)))")
    for _ in range(8):
        process = subprocess.run([sys.executable, "-c", script, str(tmp_path)], capture_output=True, text=True, timeout=5)
        assert process.returncode == 0, process.stderr
        result = json.loads(process.stdout)
        if result["acknowledged"]:
            break
    assert (box.acknowledged / due.name).is_file()
    assert len(records(tmp_path)) == 129
    assert all(item["next_attempt_at"] > time.time() for item in records(tmp_path))


def test_invalid_prefix_is_blocked_without_starving_valid_work(tmp_path, alert, monkeypatch):
    box = seed_backlog(tmp_path, 70)
    for path in box.pending.iterdir():
        path.write_text("not-json")
    box.enqueue(alert)
    monkeypatch.setattr(alerts, "_attempt", lambda *args: "accepted")
    for _ in range(4):
        report = deliver_alerts(tmp_path, endpoint="http://127.0.0.1:1", max_attempts=1)
        if box.current_status(alert) == "acknowledged":
            break
    assert box.current_status(alert) == "acknowledged"
    assert report["status"] == "pending"
    assert len(list(box.blocked.iterdir())) > 0
    assert all(path.read_text() == "not-json" for path in box.blocked.iterdir())


def test_ack_precedence_clears_defer_crash_residue_without_resend(tmp_path, alert, monkeypatch):
    box = AlertOutbox(tmp_path)
    box.enqueue(alert)
    path = pending_path(tmp_path)
    os.link(path, box.deferred / path.name)  # crash between durable link and source unlink
    sent = []
    def accept(config, item, timeout):
        sent.append(item["alert_id"])
        return "accepted"
    monkeypatch.setattr(alerts, "_attempt", accept)
    first = deliver_alerts(tmp_path, alert=alert, endpoint="http://127.0.0.1:1", max_attempts=1)
    assert first["current_alert_status"] == "acknowledged"
    recovered = deliver_alerts(tmp_path, endpoint="http://127.0.0.1:1")
    assert recovered["pending"] == 0 and recovered["pending_count_complete"] is True
    assert sent == [alert["alert_id"]]


def test_rotation_interruption_keeps_pending_files_recoverable(tmp_path, alert, monkeypatch):
    box = AlertOutbox(tmp_path)
    box.enqueue(alert)
    box._defer(pending_path(tmp_path))
    original = alerts._mkdir
    def interrupted(path):
        if path == box.deferred and not path.exists():
            raise OSError(SECRET)
        return original(path)
    monkeypatch.setattr(alerts, "_mkdir", interrupted)
    monkeypatch.setattr(alerts, "_attempt", lambda *args: "accepted")
    first = deliver_alerts(tmp_path, alert=alert, endpoint="http://127.0.0.1:1")
    assert first["status"] == "storage_unavailable" and first["attempted"] == 0
    assert first["current_alert_status"] == "pending"
    monkeypatch.setattr(alerts, "_mkdir", original)
    second = deliver_alerts(tmp_path, endpoint="http://127.0.0.1:1")
    assert second["acknowledged"] == 1 and second["pending"] == 0
    assert SECRET not in json.dumps(first) + persisted(tmp_path)


def test_backlog_accounting_holds_lock_against_concurrent_drainers(tmp_path, alert, monkeypatch):
    original = AlertOutbox.account
    def checked(self, report, budget):
        with (self.root / "delivery.lock").open("a") as competing:
            with pytest.raises(BlockingIOError):
                fcntl.flock(competing.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return original(self, report, budget)
    monkeypatch.setattr(AlertOutbox, "account", checked)
    queued = deliver_alerts(tmp_path, alert=alert)
    assert queued["pending"] == 1 and queued["pending_count_complete"] is True
    monkeypatch.setattr(alerts, "_attempt", lambda *args: "accepted")
    sent = deliver_alerts(tmp_path, endpoint="http://127.0.0.1:1")
    assert sent["pending"] == 0 and sent["pending_count_complete"] is True


@pytest.mark.parametrize("placement", ["pending", "deferred", "acknowledged"])
@pytest.mark.parametrize("idle_descriptor", [False, True], ids=["no-writer", "idle-descriptor"])
def test_fifo_records_are_rejected_without_waiting_for_io(tmp_path, alert, placement, idle_descriptor):
    box = AlertOutbox(tmp_path)
    name = alert["alert_id"].removeprefix("sha256:") + ".json"
    path = tmp_path / placement / name
    os.mkfifo(path)
    descriptor = os.open(path, os.O_RDWR | os.O_NONBLOCK) if idle_descriptor else None
    script = ("import json,sys; import lineage.alerts as a; "
              "a._attempt=lambda *args: (_ for _ in ()).throw(AssertionError('network forbidden')); "
              "item=a.unavailable_alert(repository='demo',commit='a'*40,stage='merged',observed_at='2026-11-28T12:00:00Z'); "
              "result=a.deliver_alerts(sys.argv[1],alert=item if sys.argv[2]=='acknowledged' else None,"
              "endpoint='http://127.0.0.1:1',budget_seconds=.05); print(json.dumps(result))")
    try:
        completed = subprocess.run([sys.executable, "-c", script, str(tmp_path), placement],
                                   capture_output=True, text=True, timeout=2)
    finally:
        if descriptor is not None:
            os.close(descriptor)
    assert completed.returncode == 0 and completed.stderr == ""
    report = json.loads(completed.stdout)
    assert report["attempted"] == report["acknowledged"] == 0
    assert report["status"] not in ("idle", "delivered")
    retained = path if placement == "acknowledged" else box.blocked / name
    assert stat.S_ISFIFO(retained.lstat().st_mode)
    if placement == "acknowledged":
        assert report["status"] == "storage_unavailable" and report["pending_count_complete"] is False
    else:
        assert "outbox_record_invalid" in report["errors"]
        assert box.current_status(alert) == "blocked"


@pytest.mark.parametrize("target_kind", ["regular", "malformed", "missing"])
def test_outbox_symlinks_are_not_followed_and_targets_are_untouched(tmp_path, alert, monkeypatch, target_kind):
    root = tmp_path / "outbox"
    box = AlertOutbox(root)
    box.enqueue(alert)
    path = pending_path(root)
    target = tmp_path / "target"
    content = path.read_bytes() if target_kind == "regular" else json.dumps({"payload": SECRET}).encode()
    if target_kind != "missing":
        target.write_bytes(content)
    path.unlink()
    path.symlink_to(target)
    monkeypatch.setattr(alerts, "_attempt", lambda *args: pytest.fail("symlink must not send"))
    with monkeypatch.context() as guard:
        guard.setattr(alerts.os, "fdopen", lambda *args, **kwargs: pytest.fail("symlink target must not be read"))
        report = deliver_alerts(root, endpoint="http://127.0.0.1:1")
    assert report["attempted"] == report["acknowledged"] == 0
    assert report["status"] == "pending" and report["blocked"] == report["pending"] == 1
    assert report["errors"] == ["outbox_record_invalid"]
    assert (box.blocked / path.name).is_symlink() and box.current_status(alert) == "blocked"
    assert SECRET not in json.dumps(report)
    if target_kind != "missing":
        assert target.read_bytes() == content
    else:
        assert not target.exists()


def test_regular_and_hardlinked_records_remain_readable(tmp_path, alert):
    box = AlertOutbox(tmp_path)
    box.enqueue(alert)
    path = pending_path(tmp_path)
    os.link(path, box.deferred / path.name)
    assert alerts._read(path)["alert"] == alert
    assert alerts._read(box.deferred / path.name)["alert"] == alert
    assert path.stat().st_nlink == 2


def test_directory_record_is_blocked_without_reading_children(tmp_path, alert, monkeypatch):
    box = AlertOutbox(tmp_path)
    name = alert["alert_id"].removeprefix("sha256:") + ".json"
    path = box.pending / name
    path.mkdir()
    (path / "nested").write_text(SECRET)
    monkeypatch.setattr(alerts, "_attempt", lambda *args: pytest.fail("directory must not send"))
    report = deliver_alerts(tmp_path, endpoint="http://127.0.0.1:1")
    assert report["attempted"] == report["acknowledged"] == 0
    assert report["status"] == "pending" and report["blocked"] == 1
    assert (box.blocked / name / "nested").read_text() == SECRET
    assert SECRET not in json.dumps(report)


def test_descriptor_guard_rejects_record_replaced_with_fifo_before_open(tmp_path, alert, monkeypatch):
    box = AlertOutbox(tmp_path)
    box.enqueue(alert)
    path = pending_path(tmp_path)
    original = alerts.os.open
    switched = []
    def replace_then_open(name, flags, *args, **kwargs):
        if Path(name) == path and not switched:
            path.unlink()
            os.mkfifo(path)
            switched.append(True)
        return original(name, flags, *args, **kwargs)
    monkeypatch.setattr(alerts.os, "open", replace_then_open)
    monkeypatch.setattr(alerts, "_attempt", lambda *args: pytest.fail("replaced record must not send"))
    report = deliver_alerts(tmp_path, endpoint="http://127.0.0.1:1")
    assert switched == [True]
    assert report["attempted"] == report["acknowledged"] == 0
    assert report["errors"] == ["outbox_record_invalid"]
    assert stat.S_ISFIFO((box.blocked / path.name).lstat().st_mode)
