"""Pure-Python C# Entity Framework Core ORM extractor (`ef-core-orm`, WP-24)."""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass, field
import re
from typing import Iterator

from lineage.extractors.service_fields.common import (
    ProtoSchema,
    build_derives_event,
    build_edge_event,
    build_opaque_fallback,
    camel_to_snake,
    collect_schema_input_refs,
    make_unit_ref,
    merge_proto_schemas,
    normalized_expr_hash,
    parse_sql_database_name,
    service_descriptor_map,
)
from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path
from lineage.urn import normalize

_EF_CORE_CSPROJ_MARKERS = ("Microsoft.EntityFrameworkCore", "Npgsql.EntityFrameworkCore", "EFCore.NamingConventions")
_EF_CORE_CS_MARKERS = ("Microsoft.EntityFrameworkCore", ": DbContext", "[Table(")


def _strip_csharp_comments_and_check_balance(source: str) -> tuple[str, bool]:
    """Strip // and /*...*/ comments while preserving newlines; verify delimiter balance."""
    out: list[str] = []
    stack: list[str] = []
    matching = {"{": "}", "(": ")", "[": "]"}
    closing = {"}": "{", ")": "(", "]": "["}
    i = 0
    n = len(source)
    while i < n:
        ch = source[i]
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            while i < n and source[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            end = source.find("*/", i + 2)
            if end == -1:
                return "", False
            out.append("\n" * source[i : end + 2].count("\n"))
            i = end + 2
            continue
        # Verbatim string @"...", @$"...", $@"..."
        if source[i : i + 2] == '@"' or source[i : i + 3] in ('@$"', '$@"'):
            is_interp = source[i : i + 2] != '@"'
            j = i + (2 if not is_interp else 3)
            while j < n:
                if source[j] == '"':
                    if j + 1 < n and source[j + 1] == '"':
                        j += 2
                        continue
                    break
                if is_interp and source[j] == "{":
                    if j + 1 < n and source[j + 1] == "{":
                        j += 2
                        continue
                    j = _skip_csharp_interp_expr(source, j)
                    continue
                j += 1
            if j >= n:
                return "", False
            out.append(source[i : j + 1])
            i = j + 1
            continue
        if ch == '"' or (ch == "$" and i + 1 < n and source[i + 1] == '"'):
            is_interp = ch == "$"
            j = i + (2 if is_interp else 1)
            while j < n:
                if source[j] == "\\":
                    j += 2
                    continue
                if is_interp and source[j] == "{":
                    if j + 1 < n and source[j + 1] == "{":
                        j += 2
                        continue
                    j = _skip_csharp_interp_expr(source, j)
                    continue
                if source[j] == '"':
                    break
                if source[j] == "\n":
                    return "", False
                j += 1
            if j >= n:
                return "", False
            out.append(source[i : j + 1])
            i = j + 1
            continue
        if ch == "'":
            j = i + 1
            while j < n:
                if source[j] == "\\":
                    j += 2
                    continue
                if source[j] == "'":
                    break
                j += 1
            if j >= n:
                return "", False
            out.append(source[i : j + 1])
            i = j + 1
            continue
        if ch in matching:
            stack.append(ch)
        elif ch in closing:
            if not stack or stack[-1] != closing[ch]:
                return "", False
            stack.pop()
        out.append(ch)
        i += 1
    return "".join(out), len(stack) == 0


@dataclass
class _EntityProperty:
    name: str
    explicit_column: str | None = None


@dataclass
class _EntityDef:
    class_name: str
    table_name: str
    schema_name: str | None = None
    properties: dict[str, _EntityProperty] = field(default_factory=dict)

    def column_name(self, prop_name: str, *, snake_case: bool) -> str:
        prop = self.properties.get(prop_name)
        if prop and prop.explicit_column:
            return prop.explicit_column
        return camel_to_snake(prop_name) if snake_case else prop_name


def _skip_csharp_non_code(text: str, i: int) -> int:
    """If text[i:] starts a C# comment, string (regular/verbatim/interpolated), or char literal, return end index; else i."""
    n = len(text)
    if i >= n:
        return i
    ch = text[i]
    if ch == "/" and i + 1 < n and text[i + 1] == "/":
        nl = text.find("\n", i + 2)
        return n if nl == -1 else nl
    if ch == "/" and i + 1 < n and text[i + 1] == "*":
        end = text.find("*/", i + 2)
        return n if end == -1 else end + 2
    if text[i : i + 2] == '@"' or text[i : i + 3] in ('@$"', '$@"'):
        is_interp = text[i : i + 2] != '@"'
        j = i + (2 if not is_interp else 3)
        while j < n:
            c = text[j]
            if c == '"':
                if j + 1 < n and text[j + 1] == '"':
                    j += 2
                    continue
                return j + 1
            if is_interp and c == "{":
                if j + 1 < n and text[j + 1] == "{":
                    j += 2
                    continue
                j = _skip_csharp_interp_expr(text, j)
                continue
            j += 1
        return n
    if ch == '"' or (ch == "$" and i + 1 < n and text[i + 1] == '"'):
        is_interp = ch == "$"
        j = i + (2 if is_interp else 1)
        while j < n:
            c = text[j]
            if c == "\\":
                j += 2
                continue
            if is_interp and c == "{":
                if j + 1 < n and text[j + 1] == "{":
                    j += 2
                    continue
                j = _skip_csharp_interp_expr(text, j)
                continue
            if c == '"':
                return j + 1
            j += 1
        return n
    if ch == "'":
        j = i + 1
        while j < n:
            if text[j] == "\\":
                j += 2
                continue
            if text[j] == "'":
                return j + 1
            j += 1
        return n
    return i


def _skip_csharp_interp_expr(text: str, brace_pos: int) -> int:
    """Skip balanced {...} inside a C# interpolated string starting at '{'."""
    n = len(text)
    depth = 1
    j = brace_pos + 1
    while j < n and depth > 0:
        next_j = _skip_csharp_non_code(text, j)
        if next_j > j:
            j = next_j
            continue
        if text[j] == "{":
            depth += 1
        elif text[j] == "}":
            depth -= 1
        j += 1
    return j


def _find_matching_brace(text: str, open_pos: int) -> int:
    depth = 0
    i = open_pos
    n = len(text)
    while i < n:
        next_i = _skip_csharp_non_code(text, i)
        if next_i > i:
            i = next_i
            continue
        ch = text[i]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return n - 1


def _index_csharp_attributes_and_non_code(text: str) -> tuple[dict[int, int], list[tuple[int, int]]]:
    """Return (top_level_bracket_end_to_start, sorted_non_code_ranges) in a single string/comment-aware pass."""
    end_to_start: dict[int, int] = {}
    non_code_ranges: list[tuple[int, int]] = []
    bracket_stack: list[int] = []
    i = 0
    n = len(text)
    while i < n:
        next_i = _skip_csharp_non_code(text, i)
        if next_i > i:
            non_code_ranges.append((i, next_i))
            i = next_i
            continue
        ch = text[i]
        if ch == "[":
            bracket_stack.append(i)
        elif ch == "]" and bracket_stack:
            open_pos = bracket_stack.pop()
            if not bracket_stack:
                end_to_start[i + 1] = open_pos
        i += 1
    return end_to_start, non_code_ranges


def _in_non_code(pos: int, non_code_ranges: list[tuple[int, int]]) -> bool:
    if not non_code_ranges:
        return False
    idx = bisect_right(non_code_ranges, (pos, float("inf"))) - 1
    if idx >= 0:
        start, end = non_code_ranges[idx]
        return start <= pos < end
    return False


def _preceding_attributes(text: str, decl_start: int, end_to_start: dict[int, int]) -> str:
    pos = decl_start
    attr_start = decl_start
    while pos > 0:
        j = pos
        while j > 0 and text[j - 1] in " \t\r\n":
            j -= 1
        if j in end_to_start:
            attr_start = end_to_start[j]
            pos = attr_start
        else:
            break
    return text[attr_start:decl_start]


def _parse_entities(clean_files: dict[str, str]) -> dict[str, _EntityDef]:
    entities: dict[str, _EntityDef] = {}
    table_attr_re = re.compile(
        r"\[Table\(\s*\"([^\"]+)\"(?:\s*,\s*Schema\s*=\s*\"([^\"]+)\")?\s*\)\]"
    )
    class_re = re.compile(
        r"(?:(?:public|internal|private|protected)\s+)?(?:sealed\s+|partial\s+)?class\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?::[^{]+)?\{"
    )
    prop_re = re.compile(
        r"\b(?:public|internal)\s+(?:(?:required|virtual|override|new)\s+)*[A-Za-z_][A-Za-z0-9_<>?.\[\]]*(?:\s*<[^>\n]+>)?[?\[\]]*\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{\s*get\s*;"
    )
    col_attr_re = re.compile(r'(?:^|[\s\[,])Column(?:Attribute)?\s*\(\s*"([^"]+)"')

    for text in clean_files.values():
        text_attrs, text_non_code = _index_csharp_attributes_and_non_code(text)
        for cm in class_re.finditer(text):
            if _in_non_code(cm.start(), text_non_code):
                continue
            cls_name = cm.group(1)
            header_slice = _preceding_attributes(text, cm.start(), text_attrs)
            tmatches = list(table_attr_re.finditer(header_slice))
            if not tmatches:
                continue
            tm = tmatches[-1]
            raw_table = tm.group(1).strip('"')
            schema_name = tm.group(2)
            if "." in raw_table and schema_name is None:
                schema_name, raw_table = raw_table.split(".", 1)
            body_start = cm.end()
            body_end = _find_matching_brace(text, cm.end() - 1)
            body = text[body_start:body_end]
            body_attrs, body_non_code = _index_csharp_attributes_and_non_code(body)
            props: dict[str, _EntityProperty] = {}
            for pm in prop_re.finditer(body):
                if _in_non_code(pm.start(), body_non_code):
                    continue
                attrs_block = _preceding_attributes(body, pm.start(), body_attrs)
                col_m = col_attr_re.search(attrs_block)
                explicit_col = col_m.group(1) if col_m else None
                prop_name = pm.group(1)
                props[prop_name] = _EntityProperty(name=prop_name, explicit_column=explicit_col)
            entities[cls_name] = _EntityDef(
                class_name=cls_name,
                table_name=raw_table,
                schema_name=schema_name,
                properties=props,
            )
    return entities


def _detect_snake_case_convention(clean_files: dict[str, str]) -> bool:
    for text in clean_files.values():
        if "UseSnakeCaseNamingConvention" in text:
            return True
    return False


def _resolve_csharp_proto_path(rhs: str, var_bindings: dict[str, tuple[str, str]], proto: ProtoSchema) -> str | None:
    """Resolve `order.OrderId` or `item.Cost.CurrencyCode` into snake_case proto path."""
    parts = [p.strip() for p in rhs.split(".") if p.strip()]
    if len(parts) < 2:
        return None
    root_var = parts[0]
    if root_var not in var_bindings:
        return None
    msg_type, prefix = var_bindings[root_var]
    segments: list[str] = [prefix] if prefix else []
    cur_type = msg_type
    for raw_seg in parts[1:]:
        snake_seg = camel_to_snake(raw_seg)
        resolved_msg = proto.resolve_message_name(cur_type) if cur_type else None
        if resolved_msg and snake_seg in proto.messages[resolved_msg]:
            pf = proto.messages[resolved_msg][snake_seg]
            segments.append(f"{pf.name}[]" if pf.repeated else pf.name)
            cur_type = pf.field_type
        else:
            segments.append(snake_seg)
            cur_type = ""
    return ".".join(s for s in segments if s)


class EfCoreExtractor:
    """Pure-Python C# Entity Framework Core ORM extractor (`ef-core-orm`)."""

    name = "ef-core-orm"
    version = "0.1.0"
    technologies = frozenset({"csharp", "ef-core"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        descriptors = service_descriptor_map(repo)
        input_refs = collect_schema_input_refs(repo, extensions=(".proto", ".sql"))
        units: list[UnitRef] = []
        seen_paths: set[str] = set()
        for path in sorted(set(paths)):
            try:
                rel = checked_path(path)
            except ValueError:
                continue
            if rel in seen_paths:
                continue
            seen_paths.add(rel)
            files = repo.files(rel)
            _, item = descriptors.get(rel, ("services", {}))
            explicit = self.name in item.get("extractors", [])
            has_ef = False
            if not explicit:
                for fpath in files:
                    if fpath.endswith(".csproj"):
                        try:
                            txt = repo.read_text(fpath)
                        except (UnicodeDecodeError, KeyError, ValueError):
                            continue
                        if any(marker in txt for marker in _EF_CORE_CSPROJ_MARKERS):
                            has_ef = True
                            break
                    elif fpath.endswith(".cs"):
                        try:
                            txt = repo.read_text(fpath)
                        except (UnicodeDecodeError, KeyError, ValueError):
                            continue
                        if any(marker in txt for marker in _EF_CORE_CS_MARKERS):
                            has_ef = True
                            break
            if explicit or has_ef:
                units.append(make_unit_ref(repo, rel, descriptors, input_refs))
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        producer = f"lineage-extractors/{self.name}@{self.version}"
        cs_files = [f for f in unit.files if f.endswith(".cs")]
        if not unit.files or not cs_files:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        raw_files: dict[str, str] = {}
        clean_files: dict[str, str] = {}
        for fpath in sorted(cs_files):
            try:
                raw = ctx.repo.read_text(fpath)
            except (UnicodeDecodeError, KeyError, ValueError):
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            clean, balanced = _strip_csharp_comments_and_check_balance(raw)
            if not balanced:
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            raw_files[fpath] = raw
            clean_files[fpath] = clean

        if not any(re.search(r"\b(?:class|record|struct|namespace)\b", c) for c in clean_files.values()):
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        # Load schemas via ctx.schema_at
        proto_texts: list[str] = []
        sql_texts: list[str] = []
        for ref in unit.input_refs:
            try:
                raw = ctx.schema_at(ref, ctx.repo.commit).decode("utf-8", errors="ignore")
            except (KeyError, ValueError):
                continue
            if ref.path.endswith(".proto"):
                proto_texts.append(raw)
            elif ref.path.endswith(".sql"):
                sql_texts.append(raw)
        proto = merge_proto_schemas(proto_texts)
        db_name = parse_sql_database_name(sql_texts) or "astronomy_db"
        db_authority = "astronomy-db" if db_name == "astronomy_db" else "postgres"

        env = unit.environment or "fixture"
        service = unit.name or unit.path.rsplit("/", 1)[-1]
        svc_urn = f"svc://{env}/{service}"

        entities = _parse_entities(clean_files)
        if not entities:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        snake_case = _detect_snake_case_convention(clean_files)

        # Resolve Kafka topic
        topic_vars: dict[str, str] = {}
        for text in clean_files.values():
            for m in re.finditer(
                r"\b(?:private|public|internal)?\s*(?:static\s+)?(?:readonly\s+)?string\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*[^;]*?\?\?\s*\"([A-Za-z0-9_.-]+)\"",
                text,
            ):
                topic_vars[m.group(1)] = m.group(2)
            for m in re.finditer(
                r"\b(?:var|string)\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*\"([A-Za-z0-9_.-]+)\"",
                text,
            ):
                topic_vars.setdefault(m.group(1), m.group(2))

        consumed_topics: list[tuple[str, str, int, str]] = []
        for fpath, clean in sorted(clean_files.items()):
            lines = raw_files[fpath].splitlines()
            for m in re.finditer(r"\.Subscribe\s*\(\s*(\"[^\"]+\"|[A-Za-z_][A-Za-z0-9_]*)\s*\)", clean):
                arg = m.group(1)
                topic = arg.strip('"') if arg.startswith('"') else topic_vars.get(arg)
                if topic:
                    line_no = clean[: m.start()].count("\n") + 1
                    snippet = lines[line_no - 1].strip() if line_no <= len(lines) else m.group(0)
                    consumed_topics.append((topic, fpath, line_no, snippet))

        primary_topic = consumed_topics[0][0] if consumed_topics else "orders"
        kafka_urn = f"kafka://{env}/{primary_topic}"

        emitted: list[dict] = []
        seen_keys: set[tuple] = set()

        for topic, fpath, line_no, snippet in consumed_topics:
            t_urn = f"kafka://{env}/{topic}"
            key = ("CONSUMES", t_urn, svc_urn)
            if key not in seen_keys:
                seen_keys.add(key)
                emitted.append(
                    build_edge_event(
                        unit=unit,
                        repo=ctx.repo,
                        producer=producer,
                        edge_type="CONSUMES",
                        from_dataset=t_urn,
                        to_dataset=svc_urn,
                        location_path=fpath,
                        location_line=line_no,
                        location_text=snippet,
                    )
                )

        # Track entity saves & field mappings
        written_columns_by_table: dict[str, tuple[set[str], str, int, str]] = {}

        for fpath, clean in sorted(clean_files.items()):
            lines = raw_files[fpath].splitlines()
            # Check if SaveChanges / Add exists in file
            has_save = bool(re.search(r"\bSaveChanges(?:Async)?\s*\(", clean))
            if not has_save:
                continue

            # Map parsed protobuf message variables: `var order = OrderResult.Parser.ParseFrom(message.Value);`
            var_bindings: dict[str, tuple[str, str]] = {}
            for m in re.finditer(
                r"\b(?:var|[A-Za-z_][A-Za-z0-9_]*)\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_]*)\.Parser\.ParseFrom\s*\(",
                clean,
            ):
                var_bindings[m.group(1)] = (m.group(2), "")

            # Map foreach loop variables: `foreach (var item in order.Items)`
            for m in re.finditer(
                r"\bforeach\s*\(\s*(?:var|[A-Za-z_][A-Za-z0-9_]*)\s+([A-Za-z_][A-Za-z0-9_]*)\s+in\s+([A-Za-z_][A-Za-z0-9_.]*)\s*\)",
                clean,
            ):
                loop_var, iter_expr = m.group(1), m.group(2)
                iter_parts = iter_expr.split(".")
                if len(iter_parts) >= 2 and iter_parts[0] in var_bindings:
                    base_type, base_prefix = var_bindings[iter_parts[0]]
                    prop_snake = camel_to_snake(iter_parts[1])
                    item_type = ""
                    msg_name = proto.resolve_message_name(base_type)
                    if msg_name and prop_snake in proto.messages[msg_name]:
                        pf = proto.messages[msg_name][prop_snake]
                        item_type = pf.field_type
                        seg = f"{pf.name}[]" if pf.repeated else pf.name
                    else:
                        seg = f"{prop_snake}[]"
                    full_prefix = f"{base_prefix}.{seg}" if base_prefix else seg
                    var_bindings[loop_var] = (item_type, full_prefix)

            # Find entity object initializers `new <EntityClass> { ... }`
            init_re = re.compile(r"\bnew\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{")
            for m in init_re.finditer(clean):
                cls_name = m.group(1)
                if cls_name not in entities:
                    continue
                entity = entities[cls_name]
                # Check if entity variable or initializer is added to dbContext
                body_start = m.end()
                body_end = _find_matching_brace(clean, m.end() - 1)
                body = clean[body_start:body_end]

                schema_part = f"{entity.schema_name}." if entity.schema_name else ""
                table_urn = normalize(f"postgres://{db_authority}/{db_name}.{schema_part}{entity.table_name}")

                save_m = re.search(r"\b([A-Za-z_][A-Za-z0-9_]*)\.SaveChanges(?:Async)?\s*\(", clean)
                save_line = clean[: save_m.start()].count("\n") + 1 if save_m else 1
                save_txt = lines[save_line - 1].strip() if save_line <= len(lines) else "SaveChanges()"

                w_entry = written_columns_by_table.setdefault(table_urn, (set(), fpath, save_line, save_txt))

                for am in re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_.]*)", body):
                    prop_name, rhs_expr = am.group(1), am.group(2)
                    col_name = entity.column_name(prop_name, snake_case=snake_case)
                    src_field = _resolve_csharp_proto_path(rhs_expr, var_bindings, proto)
                    if not src_field:
                        continue
                    w_entry[0].add(col_name)
                    assign_line = clean[: body_start + am.start()].count("\n") + 1
                    assign_txt = lines[assign_line - 1].strip() if assign_line <= len(lines) else am.group(0)
                    eh = normalized_expr_hash("IDENTITY", [f"{kafka_urn}#{src_field}"], f"{table_urn}#{col_name}", f"ormMap({col_name})")
                    key = ("DERIVES", kafka_urn, table_urn, src_field, col_name, "IDENTITY")
                    if key not in seen_keys:
                        seen_keys.add(key)
                        emitted.append(
                            build_derives_event(
                                unit=unit,
                                repo=ctx.repo,
                                producer=producer,
                                from_dataset=kafka_urn,
                                to_dataset=table_urn,
                                from_field=src_field,
                                to_field=col_name,
                                dep_class="DIRECT",
                                subtype="IDENTITY",
                                location_path=fpath,
                                location_line=assign_line,
                                location_text=assign_txt,
                                expr_hash=eh,
                            )
                        )

        for table_urn, (cols, fpath, save_line, save_txt) in sorted(written_columns_by_table.items()):
            key = ("WRITES", svc_urn, table_urn, tuple(sorted(cols)))
            if key not in seen_keys:
                seen_keys.add(key)
                emitted.append(
                    build_edge_event(
                        unit=unit,
                        repo=ctx.repo,
                        producer=producer,
                        edge_type="WRITES",
                        from_dataset=svc_urn,
                        to_dataset=table_urn,
                        location_path=fpath,
                        location_line=save_line,
                        location_text=save_txt,
                        columns=sorted(cols),
                    )
                )

        if not emitted:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        for ev in emitted:
            yield ev


extractor = EfCoreExtractor()
