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
    # Only the writer's exact suffix constant. Keep artifact paths, captured
    # output and every other source string subject to the same checks.
    if name == "src/prima_cell_kg/export.py":
        data = re.sub(rb'(?m)^    return table[.]name [+] "[.]parquet"$', b"", data)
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
            for line in re.findall(
                rb"tests/test_promotion_postgres[.]py:(\d{1,3}):", result.stdout
            ):
                print("Synthetic publication assertion", int(line))
            for pattern, label in [
                (b"SyntaxError", "query syntax"),
                (b"InsufficientPrivilege", "role permission"),
                (b"PermissionError", "policy check"),
                (b"UndefinedColumn", "column reference"),
                (b"UndefinedTable", "table reference"),
                (b"UndefinedFunction", "function reference"),
                (b"Ambiguous", "ambiguous reference"),
                (b"TypeError", "type mismatch"),
                (b"CheckViolation", "constraint"),
                (b"UniqueViolation", "uniqueness"),
                (b"ValueError", "field check"),
                (b"RuntimeError", "runtime check"),
                (b"AssertionError", "test expectation"),
                (b"Timeout", "timeout"),
                (b"ProgrammingError", "statement"),
                (b"InvalidTextRepresentation", "input format"),
                (b"DID NOT RAISE", "expected failure"),
                (b"Regex pattern", "expected message"),
                (b"psycopg.errors.", "postgres"),
                (b"DeadlockDetected", "lock order"),
                (b"QueryCanceled", "cancelled"),
                (b"LockNotAvailable", "locking"),
                (b"RaiseException", "procedure gate"),
                (b"InvalidColumnReference", "column"),
            ]:
                if pattern in result.stdout:
                    print("Synthetic publication category", label)
            sys.exit("Validation failed. Reproduce the check locally.")
        print("Validation and output scan passed.")
