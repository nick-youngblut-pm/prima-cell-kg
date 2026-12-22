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
