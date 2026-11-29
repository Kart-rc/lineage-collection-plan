"""C10-F1: dependency text, exception types and argv never become diagnostics."""
import json
import os

import pytest

import lineage.alerts as alerts
import lineage.ci as ci
import lineage.plugins as plugins
import lineage.snapshots as snapshots
from lineage.plugins import PluginRegistry, RepoView, StubExtractor, WorkerFailure, WorkerTimeout, stub_fixture

SECRET = "SYNTHETIC_CREDENTIAL_SENTINEL"
PREFIXES = ("stage:", "pr:", "configuration:", "transport:", "state:", "extractors:")
NETWORK_ATTEMPT = alerts._attempt


@pytest.fixture(autouse=True)
def no_delivery(monkeypatch):
    for name in tuple(os.environ):
        if name.startswith("LINEAGE_ALERT_"):
            monkeypatch.delenv(name)
    monkeypatch.setattr(alerts, "_attempt", lambda *args: pytest.fail("diagnostic tests must not send"))


@pytest.fixture
def local_scan(tmp_path, monkeypatch):
    commit = "a" * 40
    view = RepoView(commit, "2026-11-28T12:00:00Z", {
        ".lineage.yaml": b"version: 1\nrepository: safe-demo\nenvironment: twin\nowner: team-platform\nservices:\n  - name: checkout\n    path: src/checkout\n",
        "src/checkout/main.go": b"package main\n",
    })
    monkeypatch.setattr(ci.RepoView, "from_git", lambda *args, **kwargs: view)
    monkeypatch.setattr(ci, "_ancestor", lambda *args: True)
    class Coordinator:
        def reserve(self, *args):
            return 1
        def reservation(self, *args):
            return {"reserved_at": "2026-11-28T12:00:00Z"}
    monkeypatch.setattr(snapshots, "SnapshotCoordinator", lambda *args: Coordinator())
    state, output = tmp_path / "state", tmp_path / "output"
    cache = state / "safe-demo/candidate-merged.json"
    cache.parent.mkdir(parents=True)
    cache.write_text(json.dumps({"candidate": True, "repository": "safe-demo", "commit": commit, "units": {}}))
    return commit, state, output, cache


def assert_safe_outputs(tmp_path, captured):
    assert SECRET not in captured.out + captured.err
    for path in tmp_path.rglob("*"):
        if path.is_file():
            assert SECRET.encode() not in path.read_bytes(), path.name


@pytest.mark.parametrize("prefix", PREFIXES)
def test_all_trusted_looking_prefixes_are_untrusted_in_real_cli_output(tmp_path, local_scan, monkeypatch, capfd, prefix):
    commit, state, output, cache = local_scan
    before = cache.read_bytes()
    class Publisher:
        def __init__(self, *args, **kwargs):
            pass
        def publish(self, *args, **kwargs):
            raise ValueError(prefix + " https://user:" + SECRET + "@receiver.invalid/")
    monkeypatch.setattr(snapshots, "SnapshotPublisher", Publisher)
    assert ci.main(["scan", "--repo", str(tmp_path), "--stage", "merged", "--commit", commit,
                    "--stub", "--state-dir", str(state), "--out", str(output)]) == 0
    captured = capfd.readouterr()
    result = json.loads(captured.out)
    assert result["outcome"] == "unavailable"
    assert result["errors"] == ["runner: unavailable (invalid_data)"]
    assert result["alert_delivery"]["current_alert_status"] == "pending"
    assert result["alert_delivery"]["status"] == "unconfigured"
    assert cache.read_bytes() == before
    assert json.loads((output / "unit-manifest.json").read_text())["outcome"] == "unavailable"
    assert_safe_outputs(tmp_path, captured)


class UnsafeString(ValueError):
    def __str__(self):
        pytest.fail("exception __str__ must not be called")


class UnsafeArgument:
    def __repr__(self):
        pytest.fail("exception argument repr must not be called")


ERROR_FACTORIES = [lambda cls=cls: cls(SECRET) for cls in
                   (Exception, ValueError, TypeError, KeyError, RuntimeError, ConnectionError,
                    TimeoutError, OSError, WorkerFailure, WorkerTimeout)]
ERROR_FACTORIES += [lambda: type(SECRET, (Exception,), {})(SECRET),
                    lambda: UnsafeString(SECRET), lambda: ValueError(UnsafeArgument())]


@pytest.mark.parametrize("factory", ERROR_FACTORIES, ids=["generic", "value", "type", "key", "runtime", "connection",
                                                        "timeout", "io", "worker", "worker-timeout", "custom-name",
                                                        "unsafe-string", "unsafe-repr"])
def test_arbitrary_exception_types_remain_safe_through_scan_and_main(tmp_path, local_scan, monkeypatch, capfd, factory):
    commit, state, output, cache = local_scan
    before = cache.read_bytes()
    class Publisher:
        def publish(self, *args, **kwargs):
            error = factory()
            error.__cause__ = RuntimeError(SECRET)
            raise error
    result = ci.scan(repository_dir=tmp_path, stage="merged", commit=commit, stub=True,
                     state_dir=state, out_dir=output, publisher=Publisher())
    assert result["manifest"]["outcome"] == "unavailable"
    assert result["record"]["alert_delivery"]["current_alert_status"] == "pending"
    assert cache.read_bytes() == before
    def fail(*args, **kwargs):
        raise factory()
    monkeypatch.setattr(ci, "scan", fail)
    assert ci.main(["scan", "--stage", "merged", "--commit", commit]) == 0
    assert_safe_outputs(tmp_path, capfd.readouterr())


@pytest.mark.parametrize("reason,message", ci._FAILURE_MESSAGES.items())
def test_internal_reasons_preserve_literal_diagnostics(reason, message):
    assert ci._safe_failure(ci._RunnerFailure(reason)) == message
    assert ci._safe_failure(ValueError(message)) == "runner: unavailable (invalid_data)"


def test_invalid_internal_reason_cannot_escape_formatter():
    assert SECRET not in ci._safe_failure(ci._RunnerFailure(SECRET))
    assert ci._safe_failure(ci._RunnerFailure([])) == "runner: unavailable (internal)"


@pytest.mark.parametrize("arguments", [
    [SECRET], ["scan", "--stage", SECRET], ["scan", "--stage", "merged", "--commit", "a" * 40, "--transport", SECRET],
    ["impact", "--pr", SECRET], ["--" + SECRET], ["scan", "--alert-endpoint", "--" + SECRET],
])
def test_invalid_argv_values_are_not_echoed(arguments, capfd):
    assert ci.main(arguments) == 0
    captured = capfd.readouterr()
    assert SECRET not in captured.out + captured.err
    assert "invalid arguments; use --help" in captured.err


def test_help_and_invalid_direct_api_transport_are_safe(tmp_path, local_scan, capfd):
    assert ci.main(["scan", "--help"]) == 0
    assert "--alert-endpoint" in capfd.readouterr().out
    commit, state, output, _ = local_scan
    result = ci.scan(repository_dir=tmp_path, stage="merged", commit=commit, transport=SECRET,
                     state_dir=state, out_dir=output)
    assert result["record"]["transport"] == "unknown"
    assert result["record"]["errors"] == ["transport: choose local, kafka or unavailable"]
    assert_safe_outputs(tmp_path, capfd.readouterr())


@pytest.mark.parametrize("factory", ERROR_FACTORIES, ids=range(len(ERROR_FACTORIES)))
def test_outbox_errors_do_not_format_exception_data(tmp_path, monkeypatch, capfd, factory):
    alert = alerts.unavailable_alert(repository="safe-demo", commit="a" * 40, stage="merged")
    def fail(*args, **kwargs):
        raise factory()
    monkeypatch.setattr(alerts, "_write", fail)
    result = alerts.deliver_alerts(tmp_path, alert=alert)
    assert result["status"] == "storage_unavailable"
    assert SECRET not in json.dumps(result)
    assert_safe_outputs(tmp_path, capfd.readouterr())


def test_worker_stdout_is_a_closed_category_without_launching_worker(monkeypatch):
    monkeypatch.setattr(alerts.subprocess, "run", lambda *args, **kwargs:
                        type("Result", (), {"returncode": 0, "stdout": SECRET.encode()})())
    assert NETWORK_ATTEMPT(alerts.DeliveryConfig(endpoint="http://127.0.0.1:1"), {}, 1) == "worker_unavailable"


@pytest.mark.parametrize("name", ["https://user:" + SECRET + "@receiver.invalid/", "INVALID NAME", None, 7, UnsafeArgument()],
                         ids=["credential-url", "invalid-format", "none", "integer", "unsafe-object"])
def test_invalid_registration_names_never_become_rejection_keys(name, monkeypatch, capfd):
    plugin = type("InvalidIdentity", (), {"name": name, "version": "0.1.0"})()
    monkeypatch.setattr(plugins, "check_conformance", lambda *args: pytest.fail("invalid identities must not run conformance"))
    registry = PluginRegistry()
    assert registry.register(plugin, None) is False
    assert registry.values() == ()
    assert registry.rejected == {plugins.INVALID_IDENTITY: ["invalid_name"]}
    assert SECRET not in json.dumps(registry.rejected) + str(capfd.readouterr())


@pytest.mark.parametrize("version", ["https://user:" + SECRET + "@receiver.invalid/", None, 7, UnsafeArgument()],
                         ids=["credential-url", "none", "integer", "unsafe-object"])
def test_invalid_versions_keep_only_the_validated_name(version, monkeypatch):
    plugin = type("InvalidVersion", (), {"name": "valid-name", "version": version})()
    monkeypatch.setattr(plugins, "check_conformance", lambda *args: pytest.fail("invalid versions must not run conformance"))
    registry = PluginRegistry()
    assert registry.register(plugin, None) is False
    assert registry.rejected == {"valid-name": ["invalid_version"]}


@pytest.mark.parametrize("attribute", ["name", "version"])
def test_identity_getter_exceptions_use_closed_diagnostics(attribute):
    def fail(self):
        raise type(SECRET, (Exception,), {})(SECRET)
    plugin_type = type("UnavailableIdentity", (), {"name": "valid-name", "version": "0.1.0", attribute: property(fail)})
    registry = PluginRegistry()
    assert registry.register(plugin_type(), None) is False
    key = plugins.INVALID_IDENTITY if attribute == "name" else "valid-name"
    assert registry.rejected == {key: ["identity_unavailable"]}


def test_check_conformance_handles_invalid_identity_types_without_formatting():
    for name, version in ((None, "0.1.0"), (UnsafeArgument(), "0.1.0"), ("valid-name", UnsafeArgument())):
        plugin = type("InvalidIdentity", (), {"name": name, "version": version})()
        checks = plugins.check_conformance(plugin, None)
        assert set(checks) == set(plugins.CONFORMANCE_CHECKS)
        assert not any(checks.values())


def test_stateful_name_is_captured_once_and_valid_identity_is_pinned(tmp_path, local_scan, capfd):
    class Stateful(StubExtractor):
        reads = 0
        @property
        def name(self):
            self.reads += 1
            return "stub" if self.reads == 1 else "https://user:" + SECRET + "@receiver.invalid/"
    raw = Stateful()
    registry = PluginRegistry()
    assert registry.register(raw, stub_fixture())
    assert raw.reads == 1
    raw.version = "https://user:" + SECRET + "@receiver.invalid/"
    registered = registry.get("stub")
    assert registered.name == "stub" and registered.version == "0.1.0"
    commit, state, output, _ = local_scan
    class Publisher:
        def publish(self, *args, **kwargs):
            return {"acknowledged": True}
    result = ci.scan(repository_dir=tmp_path, stage="merged", commit=commit, registry=registry,
                     state_dir=state, out_dir=output, publisher=Publisher())
    assert result["manifest"]["outcome"] == "emitted"
    assert result["manifest"]["units"][0]["extractor"] == "stub"
    assert result["manifest"]["units"][0]["extractor_version"] == "0.1.0"
    assert raw.reads == 1
    assert_safe_outputs(tmp_path, capfd.readouterr())


def test_invalid_first_stateful_name_is_not_re_read_for_bookkeeping():
    class Stateful:
        reads = 0
        version = "0.1.0"
        @property
        def name(self):
            self.reads += 1
            return "https://" + SECRET if self.reads == 1 else "valid-name"
    raw = Stateful()
    registry = PluginRegistry()
    assert registry.register(raw, None) is False
    assert raw.reads == 1 and registry.rejected == {plugins.INVALID_IDENTITY: ["invalid_name"]}


@pytest.mark.parametrize("matching_fixture", [False, True])
def test_invalid_discovery_names_are_rejected_before_loading(monkeypatch, matching_fixture):
    class InvalidEntry:
        name = "https://user:" + SECRET + "@receiver.invalid/"
        def load(self):
            pytest.fail("invalid entry point must not load")
    entry = InvalidEntry()
    monkeypatch.setattr(plugins.metadata, "entry_points", lambda *, group:
                        [entry] if group == "lineage_ci.extractors" or matching_fixture else [])
    registry = PluginRegistry()
    registry.discover()
    assert registry.values() == ()
    assert registry.rejected == {plugins.INVALID_IDENTITY: ["invalid_name"]}


@pytest.mark.parametrize("mode,category", [("invalid-name", "invalid_name"), ("invalid-version", "invalid_version"),
                                          ("mismatch", "entrypoint_name_mismatch"), ("load-error", "isolation_or_load")])
def test_discovery_keeps_valid_entry_names_with_closed_failure_categories(monkeypatch, mode, category):
    class Entry:
        name = "valid-name"
        def load(self):
            if mode == "load-error":
                raise type(SECRET, (Exception,), {})(SECRET)
            plugin = StubExtractor()
            plugin.name = "https://" + SECRET if mode == "invalid-name" else "other-name" if mode == "mismatch" else self.name
            plugin.version = "https://" + SECRET if mode == "invalid-version" else "0.1.0"
            return plugin
    class Fixture:
        name = "valid-name"
        def load(self):
            return stub_fixture
    monkeypatch.setattr(plugins.metadata, "entry_points", lambda *, group:
                        [Entry()] if group == "lineage_ci.extractors" else [Fixture()])
    monkeypatch.setattr(plugins, "isolated", lambda call, timeout: call())
    registry = PluginRegistry()
    registry.discover()
    assert registry.values() == () and registry.rejected == {"valid-name": [category]}


def test_stateful_discovery_name_is_captured_once(monkeypatch):
    class Entry:
        reads = 0
        @property
        def name(self):
            self.reads += 1
            return "stub" if self.reads == 1 else "https://" + SECRET
        def load(self):
            return StubExtractor()
    class Fixture:
        name = "stub"
        def load(self):
            return stub_fixture
    entry = Entry()
    monkeypatch.setattr(plugins.metadata, "entry_points", lambda *, group:
                        [entry] if group == "lineage_ci.extractors" else [Fixture()])
    monkeypatch.setattr(plugins, "isolated", lambda call, timeout: call())
    monkeypatch.setattr(plugins, "check_conformance", lambda *args: {name: True for name in plugins.CONFORMANCE_CHECKS})
    registry = PluginRegistry()
    registry.discover()
    assert entry.reads == 1 and registry.get("stub").name == "stub"
    assert registry.rejected == {}


def test_ci_rejection_snapshot_revalidates_public_mapping_and_does_not_alias(tmp_path, local_scan, monkeypatch, capfd):
    registry = PluginRegistry()
    assert registry.register(StubExtractor(), stub_fixture())
    registry.rejected = {"https://user:" + SECRET + "@receiver.invalid/": [SECRET],
                         "valid-plugin": ["golden", SECRET, UnsafeArgument()]}
    monkeypatch.setattr(ci, "PluginRegistry", lambda: registry)
    class Publisher:
        def __init__(self, *args, **kwargs):
            pass
        def publish(self, *args, **kwargs):
            registry.rejected["valid-plugin"].append(SECRET)
            registry.rejected[SECRET] = [SECRET]
            raise ConnectionError(SECRET)
    monkeypatch.setattr(snapshots, "SnapshotPublisher", Publisher)
    commit, state, output, cache = local_scan
    before = cache.read_bytes()
    assert ci.main(["scan", "--repo", str(tmp_path), "--stage", "merged", "--commit", commit, "--stub",
                    "--state-dir", str(state), "--out", str(output)]) == 0
    captured = capfd.readouterr()
    assert json.loads(captured.out)["outcome"] == "unavailable"
    saved = json.loads((output / "run-record.json").read_text())["conformance_rejected"]
    assert saved == {plugins.INVALID_IDENTITY: ["invalid_name", "invalid_rejection_diagnostics"],
                     "valid-plugin": ["golden", "invalid_rejection_diagnostics"]}
    assert cache.read_bytes() == before
    assert_safe_outputs(tmp_path, captured)


@pytest.mark.parametrize("original", [SECRET, {"valid-name": SECRET}, {"valid-name": [UnsafeArgument()]},
                                      {UnsafeArgument(): ["golden"]}], ids=["not-map", "not-list", "unsafe-reason", "unsafe-key"])
def test_rejection_report_never_formats_invalid_keys_or_values(original):
    safe = plugins.rejection_report(original)
    assert SECRET not in json.dumps(safe)
    assert all(key == plugins.INVALID_IDENTITY or key == "valid-name" for key in safe)
    assert all(type(category) is str and category in plugins.REJECTION_CATEGORIES for categories in safe.values() for category in categories)


@pytest.mark.parametrize("version", ["0.1.0", "1.2.3-rc.1", "1.2.3+build-1"])
def test_valid_registered_identity_values_are_preserved(monkeypatch, version):
    plugin = StubExtractor()
    plugin.name, plugin.version = "valid-extractor-2", version
    monkeypatch.setattr(plugins, "check_conformance", lambda *args: {name: True for name in plugins.CONFORMANCE_CHECKS})
    registry = PluginRegistry()
    assert registry.register(plugin, None)
    assert registry.get("valid-extractor-2").name == plugin.name
    assert registry.get("valid-extractor-2").version == version
    assert registry.rejected == {}


def test_unknown_conformance_keys_are_closed_failure_categories(monkeypatch):
    checks = {name: True for name in plugins.CONFORMANCE_CHECKS} | {SECRET: False}
    monkeypatch.setattr(plugins, "check_conformance", lambda *args: checks)
    registry = PluginRegistry()
    assert registry.register(StubExtractor(), None) is False
    assert registry.rejected == {"stub": ["conformance_unavailable"]}
