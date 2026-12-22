"""Screen the Git index and captured check output without printing matches."""

import re
import subprocess
import sys
from pathlib import PurePosixPath

TEXT = {".py", ".typed", ".toml", ".md", ".yml", ".yaml", ".sql", ".sh"}
SPECIAL = {".gitignore", ".python-version", "uv.lock", "Dockerfile", ".dockerignore"}
RULES = {
    "private reference": re.compile(
        r"(?i)(?:/(?:home|users|mnt|scratch|shared|root)/|[a-z]:\\users\\|"
        r"(?:gs|s3)://|(?:linear\.app|(?:app\.)?notion\.(?:so|com))/|"
        r"\bTECH-\d+|\b(?:data|private|restricted|outputs|datasets|secrets)/)"
    ),
    "credential": re.compile(
        r"(?i)(?:-----BEGIN [A-Z ]*PRIVATE KEY|"
        r"\b(?:gh[pousr]_|github_pat_|sk-|AKIA|AIza|xox[baprs]-)[\w-]{12,}|"
        r"\bbearer[ \t]+[\w.~+/-]{12,}|"
        r"\b[\w-]*(?:password|passwd|secret|token|api[_-]?key|access[_-]?key)"
        r"[\w-]*['\"]?[ \t]*[:=][ \t]*"
        r"(?:['\"]|(?![a-z_][\w.]*[.(\[]))(?!\$[\w{(])[^\s'\"]{6,}|"
        r"://[^/\s:@]+:[^/\s@]+@)"
    ),
    "database export": re.compile(r"(?im)^-- PostgreSQL database dump\b"),
    "artifact": re.compile(
        r"(?i)\.(?:h5ad|parquet|csv|tsv|fastq|bam|dump|rds|pem)\b|"
        r"(?:^|[/\\\"'\s])(?:[.](?:key|env))\b"
    ),
}


def violation(data: bytes) -> str | None:
    try:
        text = data.decode()
    except UnicodeDecodeError:
        return "binary"
    if "\0" in text:
        return "binary"
    return next((label for label, rule in RULES.items() if rule.search(text)), None)


def file_violation(name: str, data: bytes) -> str | None:
    path = PurePosixPath(name)
    if path.parts[:1] == ("review",):
        return "review report"
    if path.suffix not in TEXT and path.name not in SPECIAL:
        return "file type"
    if name == ".gitignore":
        data = re.sub(
            rb"(?m)^(?:\*\.(?:key|pem|parquet|csv|tsv|dump|h5ad|fastq|bam|rds)|"
            rb"[.]env\*|(?:data|private|outputs)/)$",
            b"",
            data,
        )
    return violation(name.encode()) or violation(data)


def check_index() -> None:
    entries = subprocess.check_output(["git", "ls-files", "--stage", "-z"])
    for entry in entries.split(b"\0")[:-1]:
        info, name = entry.split(b"\t", 1)
        mode, digest, stage = info.split()
        if mode not in (b"100644", b"100755") or stage != b"0" or violation(name):
            sys.exit("Unexpected file name, type or unresolved merge in index.")
        if reason := file_violation(name.decode(), b""):
            sys.exit(f"Check staged file {name.decode()!a} for {reason}.")
        data = subprocess.check_output(["git", "cat-file", "blob", digest.decode()])
        if reason := file_violation(name.decode(), data):
            sys.exit(f"Check staged file {name.decode()!a} for {reason}.")


if __name__ == "__main__":
    check_index()
    if sys.argv[1:]:
        result = subprocess.run(
            sys.argv[1:], check=False, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
        )
        if reason := violation(result.stdout):
            sys.exit(f"Output withheld. Check for {reason} locally.")
        if result.returncode:
            for name in (
                "test_upgrade_preserves_pins_and_constraints",
                "test_trace_assertion_and_exclude_study",
                "test_pooled_inputs_and_rights",
                "test_no_mutating_or_incomplete_lineage",
                "test_history",
                "test_concurrent_cycle",
                "test_shared_parent_and_staging_table",
                "test_primary_input_covers_multiple_experiments",
                "test_reference_input_and_declared_order",
                "test_late_publication",
                "test_reject_unknown_and_filtered_history",
                "test_revision_changes_before_traversal",
                "test_context_writer_blocks_migration",
                "test_unbound_scopes_block_upgrade",
                "test_fixture_scopes",
                "test_missing_is_never_universal",
                "test_exact_scope",
                "test_component_digest_and_missing_actions",
                "test_combination_replay",
                "test_source_and_technical_variants",
                "test_confounding_requires_flag",
                "test_missing_source_values",
                "test_units_across_batches",
                "test_invalid_exposures",
                "test_scope_integrity",
                "test_histories_packaged",
                "test_empty_target",
                "test_seeded_upgrade",
                "test_protected_requires_both_roles",
                "test_stale_snapshot_cannot_mix_histories",
                "test_revision_changes_between_preflight_and_assessment",
                "test_revision_security_is_a_hold",
                "test_search_path_must_match_requested_namespace",
            ):
                if b"::" + name.encode() in result.stdout:
                    print(name)
            sys.exit("Validation failed. Reproduce the check locally.")
        print("Validation and output scan passed.")
