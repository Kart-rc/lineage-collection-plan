"""Deterministic Terraform plan diff approval validator (WP-52)."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import unicodedata
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

APPROVALS_DIR = Path(__file__).resolve().parent
SCHEMA_PATH = APPROVALS_DIR / "schema.json"
RECORDS_DIR = APPROVALS_DIR / "records"

FORBIDDEN_APPROVER_TOKENS = {
    "agent",
    "ai",
    "anthropic",
    "auto",
    "autoapprove",
    "automated",
    "bot",
    "chatgpt",
    "ci",
    "cicd",
    "claude",
    "codex",
    "copilot",
    "dependabot",
    "devin",
    "gemini",
    "github",
    "github-actions",
    "gpt",
    "llm",
    "na",
    "none",
    "noreply",
    "null",
    "openai",
    "renovate",
    "robot",
    "service",
    "service-account",
    "serviceaccount",
    "system",
    "unknown",
}

FORBIDDEN_EMAIL_SUBSTRINGS = (
    "noreply",
    "github-actions",
    "githubactions",
    "service-account",
    "serviceaccount",
    "autoapprove",
    "chatgpt",
    "openai",
    "anthropic",
    "copilot",
)


def compute_plan_diff_sha256(plan_text: str) -> str:
    """Return canonical sha256:<hex> digest for a Terraform plan diff string."""
    normalized_lines = [line.rstrip() for line in plan_text.replace("\r\n", "\n").replace("\r", "\n").splitlines()]
    while normalized_lines and normalized_lines[0] == "":
        normalized_lines.pop(0)
    while normalized_lines and normalized_lines[-1] == "":
        normalized_lines.pop()
    canonical = ("\n".join(normalized_lines) + "\n") if normalized_lines else "\n"
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _split_identifier_tokens(value: str) -> set[str]:
    raw_tokens = [tok for tok in re.split(r"[^A-Za-z0-9]+", value) if tok]
    tokens: set[str] = set()
    for tok in raw_tokens:
        tokens.add(tok.lower())
        for part in re.findall(r"[A-Z]+(?=[A-Z][a-z]|\d|$)|[A-Z]?[a-z]+|\d+", tok):
            tokens.add(part.lower())
    return tokens


def _has_forbidden_unicode(value: str) -> bool:
    return any(unicodedata.category(ch).startswith("C") or ch in ("\u2028", "\u2029") for ch in value)


def _is_named_human(approver_name: str, approver_email: str) -> bool:
    if _has_forbidden_unicode(approver_name) or _has_forbidden_unicode(approver_email):
        return False

    cleaned = " ".join(approver_name.strip().split())
    if len(cleaned) < 2:
        return False

    raw_tokens = [tok for tok in re.split(r"[^A-Za-z0-9]+", approver_name) if tok]
    if not raw_tokens or not any(re.search(r"[A-Za-z]{2,}", tok) for tok in raw_tokens):
        return False

    tokens = _split_identifier_tokens(approver_name)
    if not tokens or (tokens & FORBIDDEN_APPROVER_TOKENS):
        return False

    normalized_phrase = re.sub(r"[^a-z0-9]+", "-", cleaned.lower()).strip("-")
    if normalized_phrase in FORBIDDEN_APPROVER_TOKENS or normalized_phrase in {"ci-cd", "n-a"}:
        return False

    if "@" not in approver_email:
        return False
    email_local = approver_email.split("@", 1)[0].lower()
    email_tokens = _split_identifier_tokens(email_local)
    if not email_tokens or (email_tokens & FORBIDDEN_APPROVER_TOKENS):
        return False
    if any(marker in email_local for marker in FORBIDDEN_EMAIL_SUBSTRINGS):
        return False

    return True


def _load_validator() -> Draft202012Validator:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def validate_record(record: object, plan_text: str | None = None) -> list[str]:
    """Validate an approval record dict and optional plan diff text."""
    errors: list[str] = []
    if not isinstance(record, dict):
        return ["Approval record must be a JSON object"]

    validator = _load_validator()
    for err in sorted(validator.iter_errors(record), key=lambda e: str(list(e.path))):
        loc = ".".join(str(p) for p in err.path) or "<root>"
        errors.append(f"schema[{loc}]: {err.message}")

    approver_name = str(record.get("approver_name", ""))
    approver_email = str(record.get("approver_email", ""))
    if not _is_named_human(approver_name, approver_email):
        errors.append(f"approver_name/email rejected: {approver_name!r} is not a named human approver")

    if record.get("policy_check_findings") != 0:
        errors.append(f"policy_check_findings must be 0, got {record.get('policy_check_findings')!r}")

    if plan_text is not None:
        expected_sha = compute_plan_diff_sha256(plan_text)
        if record.get("plan_diff_sha256") != expected_sha:
            errors.append(
                f"plan_diff_sha256 mismatch: record={record.get('plan_diff_sha256')!r} expected={expected_sha!r}"
            )

    return errors


def verify_approval_for_plan(plan_text: str, approval_record: dict | None) -> list[str]:
    """Verify a plan diff has a valid, matching, named-human approval record."""
    if approval_record is None:
        return ["Missing approval record for Terraform plan diff"]
    return validate_record(approval_record, plan_text=plan_text)


def validate_all_records(records_dir: Path = RECORDS_DIR) -> list[str]:
    """Validate every *.json approval record (and matching *.plan.txt if present)."""
    errors: list[str] = []
    record_files = sorted(records_dir.glob("*.json"))
    if not record_files:
        return [f"No approval records found in {records_dir}"]
    for record_path in record_files:
        try:
            record = json.loads(record_path.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"{record_path.name}: invalid JSON ({exc})")
            continue
        plan_path = record_path.with_suffix(".plan.txt")
        plan_text: str | None = None
        if plan_path.is_symlink() and not plan_path.exists():
            errors.append(f"{record_path.name}: broken symlink for plan file {plan_path.name}")
        elif plan_path.exists():
            try:
                plan_text = plan_path.read_text(encoding="utf-8")
            except OSError as exc:
                errors.append(f"{record_path.name}: unreadable plan file {plan_path.name} ({exc})")
        elif isinstance(record, dict) and record.get("applied") is True:
            errors.append(f"{record_path.name}: applied=true requires matching {plan_path.name} plan file")

        for err in validate_record(record, plan_text=plan_text):
            errors.append(f"{record_path.name}: {err}")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--records-dir", type=Path, default=RECORDS_DIR)
    parser.add_argument("--plan", type=Path, help="Optional plan diff text file to verify against --record")
    parser.add_argument("--record", type=Path, help="Single approval JSON record to verify")
    args = parser.parse_args(argv)

    if args.record is not None:
        record = json.loads(args.record.read_text(encoding="utf-8"))
        plan_text = args.plan.read_text(encoding="utf-8") if args.plan else None
        errors = validate_record(record, plan_text=plan_text)
    else:
        errors = validate_all_records(args.records_dir)

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    print("approvals valid: 0 errors")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
