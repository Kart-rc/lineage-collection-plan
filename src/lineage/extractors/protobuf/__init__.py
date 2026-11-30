"""WP-21 Protobuf schema extractor, field-number differ, and registry watcher."""
from __future__ import annotations

from .diff import DescriptorChange, diff_descriptors, diff_proto
from .extractor import ProtobufExtractor, extractor
from .fixtures import conformance_fixture
from .mapper import FieldNode, build_proto_events, extract_proto_nodes, service_slug
from .proto_text import ProtoParseError, parse_proto_files, parse_proto_text
from .registry import (
    LocalSchemaRegistryTwin,
    RegistrySchemaVersion,
    SchemaRegistryBackend,
    SchemaRegistryWatcher,
)
from .wire import (
    DescriptorIR,
    EnumDescriptorIR,
    EnumValueDescriptorIR,
    FieldDescriptorIR,
    FileDescriptorIR,
    FileDescriptorSetIR,
    MethodDescriptorIR,
    ProtoWireError,
    ServiceDescriptorIR,
    decode_file_descriptor_set,
    encode_file_descriptor_set,
)

__all__ = [
    "DescriptorChange",
    "DescriptorIR",
    "EnumDescriptorIR",
    "EnumValueDescriptorIR",
    "FieldDescriptorIR",
    "FieldNode",
    "FileDescriptorIR",
    "FileDescriptorSetIR",
    "LocalSchemaRegistryTwin",
    "MethodDescriptorIR",
    "ProtoParseError",
    "ProtoWireError",
    "ProtobufExtractor",
    "RegistrySchemaVersion",
    "SchemaRegistryBackend",
    "SchemaRegistryWatcher",
    "ServiceDescriptorIR",
    "build_proto_events",
    "conformance_fixture",
    "decode_file_descriptor_set",
    "diff_descriptors",
    "diff_proto",
    "encode_file_descriptor_set",
    "extract_proto_nodes",
    "extractor",
    "parse_proto_files",
    "parse_proto_text",
    "service_slug",
]
