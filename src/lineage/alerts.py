"""Metadata-only, fail-open alert delivery with a durable local outbox.

Delivery is opt-in. A receiver must durably deduplicate ``alert_id`` and return
2xx JSON ``{"alert_id": "sha256:...", "status": "accepted"|"duplicate"}``.
An HTTP success without that acknowledgment never clears a pending alert.
"""
from __future__ import annotations

import errno
import fcntl
import hashlib
import http.client
import json
import math
import os
import re
import stat
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping
from urllib.parse import urlsplit

CODE = "LINEAGE_CHECK_UNAVAILABLE"
MESSAGE = "lineage check unavailable"
MAX_ACK_BYTES = 1024
FAILURES = frozenset({"timeout", "receiver_unavailable", "http_rejected", "invalid_ack", "worker_unavailable"})
MAX_DIRECTORY_ENTRIES = 256
MAX_RECORDS_PER_RUN = 64


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def unavailable_alert(*, repository: str | None, commit: str | None, stage: str | None,
                      pr: int | None = None, observed_at: str | None = None) -> dict:
    """Build a strict metadata envelope; repeated failures of one scan share an ID."""
    identity = {"version": 1, "code": CODE, "repository": repository,
                "commit": commit, "stage": stage, "pr": pr}
    alert = {**identity, "alert_id": "sha256:" + hashlib.sha256(_canonical(identity)).hexdigest(),
             "message": MESSAGE, "observed_at": observed_at or _now()}
    _validate_alert(alert)
    return alert


def _validate_alert(alert: object) -> None:
    fields = {"version", "code", "repository", "commit", "stage", "pr", "alert_id", "message", "observed_at"}
    if (not isinstance(alert, dict) or set(alert) != fields
            or type(alert["version"]) is not int or alert["version"] != 1):
        raise ValueError("invalid alert metadata")
    if alert["code"] != CODE or alert["message"] != MESSAGE:
        raise ValueError("invalid alert metadata")
    for name, pattern in (("repository", r"[A-Za-z0-9._-]+"), ("commit", r"[0-9a-f]{40}")):
        value = alert[name]
        if value is not None and (not isinstance(value, str) or not re.fullmatch(pattern, value)):
            raise ValueError("invalid alert metadata")
    if alert["stage"] not in (None, "proposed", "merged"):
        raise ValueError("invalid alert metadata")
    if alert["pr"] is not None and (type(alert["pr"]) is not int or alert["pr"] < 1):
        raise ValueError("invalid alert metadata")
    stamp = alert["observed_at"]
    if not isinstance(stamp, str) or len(stamp) > 40 or not stamp.endswith("Z"):
        raise ValueError("invalid alert metadata")
    datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    identity = {name: alert[name] for name in ("version", "code", "repository", "commit", "stage", "pr")}
    if alert["alert_id"] != "sha256:" + hashlib.sha256(_canonical(identity)).hexdigest():
        raise ValueError("invalid alert identity")


@dataclass(frozen=True)
class DeliveryConfig:
    # repr must never expose a receiver URL or its credential.
    endpoint: str | None = field(default=None, repr=False)
    bearer_token: str | None = field(default=None, repr=False)
    timeout_seconds: float = 1.0
    max_attempts: int = 2
    retry_delay_seconds: float = 0.1
    budget_seconds: float = 3.0

    def __post_init__(self):
        try:
            if self.endpoint is not None and not isinstance(self.endpoint, str):
                raise ValueError
            if self.endpoint:
                if (len(self.endpoint) > 4096
                        or any(ord(char) <= 32 or ord(char) >= 127 for char in self.endpoint)):
                    raise ValueError
                url = urlsplit(self.endpoint)
                if (url.scheme not in ("http", "https") or not url.hostname or url.username is not None
                        or url.password is not None or url.query or url.fragment or url.port == 0):
                    raise ValueError
            if self.bearer_token is not None and (not isinstance(self.bearer_token, str)
                    or not 1 <= len(self.bearer_token) <= 4096
                    or any(ord(char) <= 32 or ord(char) >= 127 for char in self.bearer_token)):
                raise ValueError
            for value, lower, upper in ((self.timeout_seconds, 0.05, 5.0),
                                         (self.retry_delay_seconds, 0.01, 5.0),
                                         (self.budget_seconds, 0.05, 10.0)):
                if isinstance(value, bool) or not math.isfinite(value) or not lower <= value <= upper:
                    raise ValueError
            if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 10:
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError("invalid alert delivery configuration") from None

    @classmethod
    def from_settings(cls, *, environ: Mapping[str, str] | None = None, **settings) -> "DeliveryConfig":
        env = os.environ if environ is None else environ
        names = {"endpoint": "ENDPOINT", "timeout_seconds": "TIMEOUT_SECONDS", "max_attempts": "MAX_ATTEMPTS",
                 "retry_delay_seconds": "RETRY_DELAY_SECONDS", "budget_seconds": "BUDGET_SECONDS"}
        defaults = cls()
        values = {name: settings.get(name) if settings.get(name) is not None else
                  env.get("LINEAGE_ALERT_" + suffix, getattr(defaults, name)) for name, suffix in names.items()}
        try:
            for name in ("timeout_seconds", "retry_delay_seconds", "budget_seconds"):
                if isinstance(values[name], bool):
                    raise ValueError
                values[name] = float(values[name])
            if type(values["max_attempts"]) not in (int, str):
                raise ValueError
            values["max_attempts"] = int(values["max_attempts"])
        except (ValueError, TypeError, OverflowError):
            raise ValueError("invalid alert delivery configuration") from None
        values["bearer_token"] = env.get("LINEAGE_ALERT_BEARER_TOKEN")
        return cls(**values)


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _mkdir(path: Path) -> None:
    missing = []
    ancestor = path
    while not ancestor.exists():
        missing.append(ancestor)
        ancestor = ancestor.parent
    for directory in reversed(missing):
        directory.mkdir(exist_ok=True)
        _fsync_directory(directory.parent)


def _write(path: Path, value: dict, *, exclusive: bool = False) -> None:
    # Staging outside the queue allows an empty active directory to be rotated
    # without racing the absolute pathname of an enqueue's temporary file.
    descriptor, temporary = tempfile.mkstemp(prefix=".alert-", dir=path.parent.parent)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(_canonical(value))
            handle.flush()
            os.fsync(handle.fileno())
        if exclusive:
            os.link(temporary, path)
        else:
            os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _read(path: Path, *, acknowledged: bool = False) -> dict:
    # Outbox records are not general-purpose payloads. Refuse corrupt state;
    # never delete it or send arbitrary stored fields to a receiver.
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.ENXIO, errno.ENODEV):
            raise ValueError("invalid outbox record type") from None
        raise
    try:
        # Descriptor validation closes the check/open race. Nonblocking open
        # avoids waiting for a FIFO writer before its type can be rejected.
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise ValueError("invalid outbox record type")
        with os.fdopen(descriptor, "rb", closefd=False) as handle:
            raw = handle.read(65537)
    finally:
        os.close(descriptor)
    if len(raw) > 65536:
        raise ValueError("invalid outbox record")
    row = json.loads(raw)
    fields = {"alert", "attempts", "next_attempt_at", "last_error"}
    if acknowledged:
        fields |= {"acknowledged_at", "ack_status"}
    if not isinstance(row, dict) or set(row) != fields:
        raise ValueError("invalid outbox record")
    _validate_alert(row["alert"])
    if (type(row["attempts"]) is not int or row["attempts"] < 0
            or type(row["next_attempt_at"]) not in (float, int) or not math.isfinite(row["next_attempt_at"])
            or row["last_error"] not in FAILURES | {None}
            or path.stem != row["alert"]["alert_id"].removeprefix("sha256:")):
        raise ValueError("invalid outbox record")
    if acknowledged and (row["ack_status"] not in ("accepted", "duplicate")
                         or not isinstance(row["acknowledged_at"], str)):
        raise ValueError("invalid outbox acknowledgment")
    return row


@dataclass
class _Budget:
    deadline: float
    entries: int = 0
    records: int = 0
    limited: bool = False
    known_pending: set[str] = field(default_factory=set, repr=False)

    def available(self) -> bool:
        return time.monotonic() < self.deadline and not self.limited

    def entry(self) -> bool:
        if self.entries >= MAX_DIRECTORY_ENTRIES:
            self.limited = True
        if not self.available():
            return False
        self.entries += 1
        return True

    def record(self) -> bool:
        if self.records >= MAX_RECORDS_PER_RUN:
            self.limited = True
        if not self.available():
            return False
        self.records += 1
        return True


class AlertOutbox:
    """At-least-once send, with stable IDs and durable receiver acknowledgments."""

    def __init__(self, root: str | Path):
        if isinstance(root, str) and (not root.strip() or "://" in root):
            raise ValueError("invalid alert outbox directory")
        self.root = Path(root)
        self.pending = self.root / "pending"
        self.deferred = self.root / "deferred"
        self.blocked = self.root / "blocked"
        self.acknowledged = self.root / "acknowledged"
        for path in (self.pending, self.deferred, self.blocked, self.acknowledged):
            _mkdir(path)

    def enqueue(self, alert: dict) -> str:
        _validate_alert(alert)
        name = alert["alert_id"].removeprefix("sha256:") + ".json"
        if os.path.lexists(self.acknowledged / name):
            _read(self.acknowledged / name, acknowledged=True)
            return "acknowledged"
        if os.path.lexists(self.blocked / name):
            return "blocked"
        if os.path.lexists(self.deferred / name):
            try:
                _read(self.deferred / name)
                return "pending"
            except FileNotFoundError:
                pass  # The drainer rotated deferred into pending.
        row = {"alert": alert, "attempts": 0, "next_attempt_at": 0, "last_error": None}
        try:
            _write(self.pending / name, row, exclusive=True)
        except FileExistsError:
            try:
                _read(self.pending / name)
            except FileNotFoundError:
                return self.current_status(alert)
        return "pending"

    def current_status(self, alert: dict | None) -> str | None:
        if alert is None:
            return None
        name = alert["alert_id"].removeprefix("sha256:") + ".json"
        if os.path.lexists(self.acknowledged / name):
            _read(self.acknowledged / name, acknowledged=True)
            return "acknowledged"
        if os.path.lexists(self.pending / name) or os.path.lexists(self.deferred / name):
            return "pending"
        return "blocked" if os.path.lexists(self.blocked / name) else "not_queued"

    def _defer(self, path: Path) -> None:
        destination = self.deferred / path.name
        try:
            os.link(path, destination)
            _fsync_directory(self.deferred)
        except FileExistsError:
            _read(destination)
        path.unlink()
        _fsync_directory(self.pending)

    def _block(self, path: Path) -> str:
        name = path.name if re.fullmatch(r"[0-9a-f]{64}\.json", path.name) else hashlib.sha256(path.name.encode()).hexdigest() + ".json"
        destination = self.blocked / name
        if os.path.lexists(destination):
            destination = self.blocked / (name.removesuffix(".json") + "-" + os.urandom(8).hex() + ".json")
        os.replace(path, destination)
        _fsync_directory(self.blocked)
        _fsync_directory(self.pending)
        return "blocked:" + destination.name

    def _rotate(self, budget: _Budget) -> bool:
        if not budget.entry():
            return False
        with os.scandir(self.deferred) as entries:
            if next(entries, None) is None:
                return False
        try:
            # Atomic replacement of an empty directory; concurrent enqueues
            # either land in the new queue or prevent this rotation safely.
            os.replace(self.deferred, self.pending)
        except OSError as error:
            if error.errno in (errno.ENOTEMPTY, errno.EEXIST):
                return True
            raise
        _fsync_directory(self.root)
        _mkdir(self.deferred)
        return True

    def deliver(self, config: DeliveryConfig, report: dict, budget: _Budget, alert: dict | None) -> None:
        with (self.root / "delivery.lock").open("a") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                report["errors"].append("delivery_busy")
                return
            while budget.available() and report["attempted"] < config.max_attempts:
                exhausted, next_ready = False, None
                with os.scandir(self.pending) as entries:
                    while budget.entry() and report["attempted"] < config.max_attempts:
                        entry = next(entries, None)
                        if entry is None:
                            exhausted = True
                            break
                        if not budget.record():
                            break
                        path = Path(entry.path)
                        try:
                            # A durable receipt always wins over crash residue.
                            if os.path.lexists(self.acknowledged / path.name):
                                _read(self.acknowledged / path.name, acknowledged=True)
                                path.unlink()
                                _fsync_directory(self.pending)
                                budget.known_pending.discard(path.name)
                                continue
                            row = _read(path)
                        except (ValueError, TypeError, KeyError):
                            budget.known_pending.add(self._block(path))
                            if "outbox_record_invalid" not in report["errors"]:
                                report["errors"].append("outbox_record_invalid")
                            continue
                        budget.known_pending.add(path.name)
                        ready_at = row["next_attempt_at"]
                        if ready_at <= time.time() and budget.available():
                            row["attempts"] += 1
                            _write(path, row)
                            remaining = budget.deadline - time.monotonic()
                            if remaining <= 0:
                                break
                            report["attempted"] += 1
                            status = _attempt(config, row["alert"], min(config.timeout_seconds, remaining))
                            if status in ("accepted", "duplicate"):
                                acknowledged = {**row, "last_error": None, "acknowledged_at": _now(), "ack_status": status}
                                _write(self.acknowledged / path.name, acknowledged)
                                path.unlink()
                                _fsync_directory(self.pending)
                                budget.known_pending.discard(path.name)
                                report["acknowledged"] += 1
                                continue
                            row["last_error"] = status
                            ready_at = time.time() + min(60.0, config.retry_delay_seconds * 2 ** min(row["attempts"] - 1, 10))
                            row["next_attempt_at"] = ready_at
                            _write(path, row)
                            if status not in report["errors"]:
                                report["errors"].append(status)
                        self._defer(path)
                        next_ready = ready_at if next_ready is None else min(next_ready, ready_at)
                if not exhausted or report["attempted"] >= config.max_attempts:
                    break
                wait = max(0, next_ready - time.time()) if next_ready is not None else 0
                if wait >= budget.deadline - time.monotonic():
                    break
                if wait:
                    time.sleep(wait)
                if not self._rotate(budget):
                    break
            report["current_alert_status"] = self.current_status(alert)
            self.account(report, budget)

    def observe(self, report: dict, budget: _Budget, alert: dict | None) -> None:
        with (self.root / "delivery.lock").open("a") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                report["errors"].append("delivery_busy")
                return
            report["current_alert_status"] = self.current_status(alert)
            self.account(report, budget)

    def account(self, report: dict, budget: _Budget) -> None:
        """Bounded observational count, never a full pre/post delivery sweep."""
        seen, blocked, complete = set(), 0, True
        for directory in (self.pending, self.deferred, self.blocked):
            with os.scandir(directory) as entries:
                while True:
                    if not budget.entry():
                        complete = False
                        break
                    entry = next(entries, None)
                    if entry is None:
                        break
                    seen.add(("blocked:" if directory == self.blocked else "") + entry.name)
                    if directory == self.blocked:
                        blocked += 1
            if not complete:
                break
        lower_bound = len(seen if complete else seen | budget.known_pending)
        if report["current_alert_status"] in ("pending", "blocked"):
            lower_bound = max(1, lower_bound)
        report.update(pending=len(seen) if complete else None, pending_count_complete=complete,
                      pending_lower_bound=lower_bound, backlog_state="empty" if complete and not seen else
                      "pending" if complete else "incomplete", blocked=blocked if complete else None)
        if blocked and "outbox_record_invalid" not in report["errors"]:
            report["errors"].append("outbox_record_invalid")


def _attempt(config: DeliveryConfig, alert: dict, timeout: float) -> str:
    # Isolate DNS, connect, TLS and response-body reads behind one wall-clock
    # timeout. socket timeouts alone do not bound DNS or a trickling response.
    request = {"endpoint": config.endpoint, "bearer_token": config.bearer_token,
               "timeout": timeout, "alert": alert}
    try:
        result = subprocess.run([sys.executable, "-m", "lineage.alerts", "--attempt"],
                                input=_canonical(request), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                timeout=timeout, check=False)
        status = result.stdout.decode("ascii").strip()
        if result.returncode == 0 and status in FAILURES | {"accepted", "duplicate"}:
            return status
    except subprocess.TimeoutExpired:
        return "timeout"
    except (OSError, UnicodeError, ValueError):
        pass
    return "worker_unavailable"


def _http_attempt(request: dict) -> str:
    connection = None
    try:
        alert = request["alert"]
        _validate_alert(alert)
        url = urlsplit(request["endpoint"])
        cls = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
        connection = cls(url.hostname, port=url.port, timeout=request["timeout"])
        headers = {"Content-Type": "application/json", "Accept": "application/json",
                   "Idempotency-Key": alert["alert_id"]}
        if request["bearer_token"]:
            headers["Authorization"] = "Bearer " + request["bearer_token"]
        # http.client follows neither redirects nor ambient proxy settings.
        connection.request("POST", url.path or "/", body=_canonical(alert), headers=headers)
        response = connection.getresponse()
        if not 200 <= response.status < 300:
            return "http_rejected"
        body = response.read(MAX_ACK_BYTES + 1)
        if len(body) > MAX_ACK_BYTES:
            return "invalid_ack"
        try:
            def unique_object(pairs):
                if len({key for key, _ in pairs}) != len(pairs):
                    raise ValueError("duplicate acknowledgment fields")
                return dict(pairs)
            ack = json.loads(body, object_pairs_hook=unique_object)
        except (ValueError, UnicodeError):
            return "invalid_ack"
        if (not isinstance(ack, dict) or set(ack) != {"alert_id", "status"}
                or ack["alert_id"] != alert["alert_id"] or ack["status"] not in ("accepted", "duplicate")):
            return "invalid_ack"
        return ack["status"]
    except (TimeoutError, OSError, http.client.HTTPException):
        return "receiver_unavailable"
    except Exception:
        return "worker_unavailable"
    finally:
        if connection:
            connection.close()


def deliver_alerts(root: str | Path, *, alert: dict | None = None,
                   environ: Mapping[str, str] | None = None, **settings) -> dict:
    """Queue before sending and always return metadata-only operational status."""
    started = time.monotonic()
    report = {"configured": False, "status": "unconfigured", "attempted": 0, "acknowledged": 0,
              "pending": None, "current_alert_id": None,
              "current_alert_status": "not_queued" if alert else None, "errors": [],
              "pending_count_complete": False, "pending_lower_bound": 0, "backlog_state": "incomplete",
              "blocked": None}
    outbox = None
    configuration_error = False
    try:
        config = DeliveryConfig.from_settings(environ=environ, **settings)
    except Exception:
        config, configuration_error = DeliveryConfig(), True
    budget = _Budget(started + config.budget_seconds)
    try:
        if alert:
            _validate_alert(alert)
            report["current_alert_id"] = alert["alert_id"]
        outbox = AlertOutbox(root)
        if alert:
            report["current_alert_status"] = outbox.enqueue(alert)
        report["configured"] = bool(config.endpoint)
        if config.endpoint:
            outbox.deliver(config, report, budget, alert)
        else:
            outbox.observe(report, budget, alert)
        if configuration_error:
            report.update(status="configuration_error", errors=["invalid_delivery_configuration", *report["errors"]])
        elif config.endpoint:
            report["status"] = ("pending" if not report["pending_count_complete"] or report["pending"] else "delivered"
                                if report["acknowledged"] or report["current_alert_status"] == "acknowledged" else "idle")
            if "delivery_busy" in report["errors"]:
                report["status"] = "busy"
    except Exception:
        # Never persist exception text, response bodies, credentials or URLs.
        report["status"] = "storage_unavailable"
        report["errors"].append("outbox_unavailable")
        if outbox is not None:
            try:
                report["current_alert_status"] = outbox.current_status(alert)
                if report["current_alert_status"] in ("pending", "blocked"):
                    report["pending_lower_bound"] = 1
            except Exception:
                pass
    report.update(budget_exhausted=time.monotonic() >= budget.deadline, work_limit_reached=budget.limited,
                  directory_steps=budget.entries, records_examined=budget.records)
    return report


if __name__ == "__main__":
    # Internal isolated network worker. Configuration stays in its stdin, never
    # the process command line or a durable file; output is a closed enum.
    result = "worker_unavailable"
    if sys.argv[1:] == ["--attempt"]:
        try:
            result = _http_attempt(json.loads(sys.stdin.buffer.read(65537)))
        except Exception:
            pass
    print(result)
