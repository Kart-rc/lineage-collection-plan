"""Local/twin Schema Registry watcher emitting envelope-v2 CHANGE_EVENTs (WP-21)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Callable, Protocol

from lineage.urn import normalize as normalize_urn

from .diff import DescriptorChange, diff_descriptors
from .wire import FileDescriptorSetIR, decode_file_descriptor_set, encode_file_descriptor_set

VERSION = "0.1.0"
PRODUCER = f"lineage-extractors/protobuf@{VERSION}"


@dataclass(frozen=True)
class RegistrySchemaVersion:
    subject: str
    dataset_urn: str
    version: int
    descriptor_bytes: bytes
    registered_at: str
    actor: str = "schema-registry"

    @property
    def descriptor_hash(self) -> str:
        return "sha256:" + hashlib.sha256(self.descriptor_bytes).hexdigest()[:16]

    def decode(self) -> FileDescriptorSetIR:
        return decode_file_descriptor_set(self.descriptor_bytes)


class SchemaRegistryBackend(Protocol):
    def list_subjects(self) -> list[str]: ...
    def latest_version(self, subject: str) -> RegistrySchemaVersion | None: ...


class LocalSchemaRegistryTwin:
    """In-memory twin-compatible Schema Registry storing binary FileDescriptorSets."""

    def __init__(self) -> None:
        self._versions: dict[str, list[RegistrySchemaVersion]] = {}

    def register(
        self,
        subject: str,
        descriptor: FileDescriptorSetIR | bytes,
        *,
        dataset_urn: str | None = None,
        registered_at: str | None = None,
        actor: str = "schema-registry",
    ) -> RegistrySchemaVersion:
        raw = descriptor if isinstance(descriptor, (bytes, bytearray)) else encode_file_descriptor_set(descriptor)
        history = self._versions.setdefault(subject, [])
        next_ver = len(history) + 1
        stamp = registered_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        ds_urn = normalize_urn(dataset_urn or subject)
        entry = RegistrySchemaVersion(
            subject=subject,
            dataset_urn=ds_urn,
            version=next_ver,
            descriptor_bytes=bytes(raw),
            registered_at=stamp,
            actor=actor,
        )
        history.append(entry)
        return entry

    def list_subjects(self) -> list[str]:
        return sorted(self._versions)

    def latest_version(self, subject: str) -> RegistrySchemaVersion | None:
        history = self._versions.get(subject)
        return history[-1] if history else None


class SchemaRegistryWatcher:
    """Polls a ``SchemaRegistryBackend`` and emits valid ``CHANGE_EVENT`` schema_change envelopes."""

    def __init__(
        self,
        backend: SchemaRegistryBackend,
        *,
        on_event: Callable[[dict], None] | None = None,
        environment: str = "otel-demo",
    ) -> None:
        self.backend = backend
        self.on_event = on_event
        self.environment = environment
        self._seen: dict[str, RegistrySchemaVersion] = {}
        self.last_diffs: dict[str, list[DescriptorChange]] = {}

    def poll_once(self, *, now: str | None = None) -> list[dict]:
        events: list[dict] = []
        event_time = now or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        for subject in self.backend.list_subjects():
            latest = self.backend.latest_version(subject)
            if latest is None:
                continue
            prev = self._seen.get(subject)
            if prev is None:
                self._seen[subject] = latest
                continue
            if prev.version == latest.version and prev.descriptor_bytes == latest.descriptor_bytes:
                continue

            changes = diff_descriptors(prev.decode(), latest.decode(), environment=self.environment)
            self.last_diffs[subject] = changes
            self._seen[subject] = latest

            change_event = {
                "schemaVersion": "2",
                "eventType": "CHANGE_EVENT",
                "eventTime": event_time,
                "producer": PRODUCER,
                "change": {
                    "kind": "schema_change",
                    "subject": normalize_urn(latest.dataset_urn),
                    "at": latest.registered_at,
                    "from": f"v{prev.version}:{prev.descriptor_hash}",
                    "to": f"v{latest.version}:{latest.descriptor_hash}",
                    "ref": f"registry://{subject}/v{latest.version}",
                    "actor": latest.actor,
                },
            }
            events.append(change_event)
            if self.on_event is not None:
                self.on_event(change_event)
        return events
