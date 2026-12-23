import subprocess

import pytest

from tools.public_check import file_violation, violation


@pytest.mark.parametrize(
    "name",
    [
        "review/report.md",
        "table." + "csv",
        "dataset." + "parquet",
        "private" + "/test.py",
        "." + "env",
    ],
)
def test_block_artifacts(name: str) -> None:
    assert file_violation(name, b"example")


@pytest.mark.parametrize(
    "data",
    [
        b"ghp_" + b"x" * 36,
        b"password" + b"=example",
        b"/home" + b"/person/key",
        b"gs:" + b"//bucket/item",
        b"\xff",
        b"\x00",
    ],
)
def test_block_output(data: bytes) -> None:
    assert violation(data)


def test_allow_source() -> None:
    assert file_violation("src/example.py", b"print(row.key)") is None


def test_ignore_patterns_still_check_secrets() -> None:
    assert file_violation(".gitignore", b"*." + b"h5ad\n") is None
    assert file_violation(".gitignore", b"ghp_" + b"x" * 36)


@pytest.mark.parametrize(
    "key",
    [
        "DB_PASSWORD",
        "PGPASSWORD",
        "AWS_SECRET_ACCESS_KEY",
        "HF_TOKEN",
        "access_token",
        "api-key",
    ],
)
def test_config_and_output(key: str) -> None:
    for value in (f"{key}=example", f'{{"{key}": "example"}}'):
        assert violation(value.encode()) == "credential"
        assert file_violation("settings.toml", value.encode()) == "credential"
    assert violation(f"{key}=${{EXAMPLE}}".encode()) is None
    assert violation(b"task-level-identifiers") is None


def test_code_references() -> None:
    assert not file_violation("skills/review/SKILL.md", b"How to review")
    assert not file_violation("schema.sql", b"CREATE SCHEMA example;")
    assert file_violation("data.sql", b"-- PostgreSQL " + b"database dump\n")
    for expression in (
        'os.environ["EXAMPLE"]',
        'os.getenv("EXAMPLE")',
        "settings.password",
        "response.next_page_token",
        '"${EXAMPLE}"',
    ):
        assert not violation(b"token = " + expression.encode())
    assert violation(b"password=" + b"pa$$w0rd123")
    assert violation(b"Authorization: Bearer " + b"x" * 24)


def test_reject_before_loading(monkeypatch: pytest.MonkeyPatch) -> None:
    from tools import public_check

    def files(args: list[str]) -> bytes:
        assert args[1] == "ls-files"
        return b"100644 abc 0\tarchive.bin\0"

    monkeypatch.setattr(subprocess, "check_output", files)
    with pytest.raises(SystemExit, match="file type"):
        public_check.check_index()


def test_parquet_suffix_is_local_to_writer() -> None:
    name = "src/prima_cell_kg/export.py"
    suffix = b"." + b"parquet"
    line = b'    return table.name + "' + suffix + b'"'
    assert file_violation(name, line) is None
    assert violation(line) == "artifact"
    assert file_violation("example.py", line) == "artifact"
    assert file_violation(name, line + b"\nfile" + suffix) == "artifact"
    assert file_violation(name, line + b"\n\x00") == "binary"
    assert file_violation("export" + suffix.decode() + ".py", b"") == "artifact"
