"""Screen the Git index and captured check output without printing matches."""

import re
import subprocess
import sys
from pathlib import PurePosixPath

TEXT = {".py", ".typed", ".toml", ".md", ".yml", ".yaml", ".sql", ".sh"}
SPECIAL = {".gitignore", ".python-version", "uv.lock", "Dockerfile", ".dockerignore"}
PRIVATE = re.compile(
    r"(?i)(?:/(?:home|users|mnt|scratch|shared|root)/|[a-z]:\\users\\|"
    r"(?:gs|s3)://|(?:linear\.app|(?:app\.)?notion\.(?:so|com))/|"
    r"\bTECH-\d+|-----BEGIN [A-Z ]*PRIVATE KEY|"
    r"(?:gh[pousr]_|github_pat_|sk-|AKIA|AIza|xox[baprs]-)[\w-]{12,}|"
    r"\b(?:password|passwd|secret|token|api[_-]?key)\s*[:=]\s*['\"]?[^\s'\"$]{6,}|"
    r"://[^/\s:@]+:[^/\s@]+@|"
    r"\b(?:data|private|restricted|outputs|datasets|secrets)/|"
    r"\.(?:h5ad|parquet|csv|tsv|fastq|bam|dump|rds|pem|key|env)\b)"
)


def safe_text(data: bytes) -> bool:
    try:
        text = data.decode()
    except UnicodeDecodeError:
        return False
    return "\0" not in text and not PRIVATE.search(text)


def safe_file(name: str, data: bytes) -> bool:
    path = PurePosixPath(name)
    if name == ".gitignore":
        data = re.sub(
            rb"(?m)^(?:\*\.(?:key|pem|parquet|csv|tsv|dump)|[.]env\*|(?:data|private|outputs)/)$",
            b"",
            data,
        )
    return (
        (path.suffix in TEXT or path.name in SPECIAL)
        and safe_text(name.encode())
        and safe_text(data)
    )


def safe_index() -> bool:
    entries = subprocess.check_output(["git", "ls-files", "--stage", "-z"])
    for entry in entries.split(b"\0")[:-1]:
        info, name = entry.split(b"\t", 1)
        mode, digest, stage = info.split()
        if mode not in (b"100644", b"100755") or stage != b"0" or not safe_text(name):
            return False
        data = subprocess.check_output(["git", "cat-file", "blob", digest.decode()])
        if not safe_file(name.decode(), data):
            return False
    return True


if __name__ == "__main__":
    if not safe_index():
        sys.exit("Public file check failed. Inspect staged changes locally.")
    if sys.argv[1:]:
        result = subprocess.run(
            sys.argv[1:], check=False, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
        )
        if not safe_text(result.stdout):
            sys.exit("Output withheld. Check for restricted content locally.")
        if result.returncode:
            sys.exit("Validation failed. Reproduce the check locally.")
        print("Validation and output scan passed.")
