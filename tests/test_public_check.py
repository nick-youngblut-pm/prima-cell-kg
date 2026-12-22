import pytest

from tools.public_check import safe_file, safe_text


@pytest.mark.parametrize(
    "name",
    ["table." + "csv", "dataset." + "parquet", "private" + "/test.py", "." + "env"],
)
def test_block_artifacts(name: str) -> None:
    assert not safe_file(name, b"example")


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
    assert not safe_text(data)


def test_allow_source() -> None:
    assert safe_file("src/example.py", b"print('hello')")


def test_ignore_patterns_still_check_secrets() -> None:
    assert safe_file(".gitignore", b"*." + b"csv\n")
    assert not safe_file(".gitignore", b"ghp_" + b"x" * 36)
