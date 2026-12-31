"""Each release stage logs one sanitized record, even for a failed attempt."""

import json
import logging
from collections.abc import Callable
from hashlib import sha256
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
from psycopg import errors
from psycopg.pq import TransactionStatus

from prima_cell_kg import operations
from prima_cell_kg.export import export_release, restore_release
from prima_cell_kg.operations import (
    TELEMETRY,
    ErrorClass,
    Stage,
    measured,
    observe,
    revision_id,
    telemetry_run,
)
from prima_cell_kg.promotion import Request, promote

RUN = UUID(int=7)
SENSITIVE = "prompt text fake-credential protected evidence"


def records(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    found = [r for r in caplog.records if r.name == TELEMETRY.name]
    assert all(r.exc_info is None and not r.args for r in found)
    return [json.loads(r.getMessage()) for r in found]


@pytest.fixture(autouse=True)
def capture(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)


def test_success_names_the_verified_release(caplog: pytest.LogCaptureFixture) -> None:
    with telemetry_run(RUN), measured(Stage.PROMOTION):
        observe("a" * 64, "b" * 64, "c" * 64, 3)
        with measured(Stage.RESTORE):
            observe("a" * 64, "b" * 64, "c" * 64, 3)
    restore, promotion = records(caplog)
    assert restore.pop("latency_ms") >= 0 and promotion.pop("latency_ms") >= 0
    assert (restore.pop("stage"), promotion.pop("stage")) == ("restore", "promotion")
    # The restore belongs to the same run, release and software as its caller.
    assert restore == promotion
    assert promotion["run"] == sha256(RUN.bytes).hexdigest()
    release = revision_id("release", "a" * 64)
    assert promotion["release"] == sha256(release.bytes).hexdigest()
    assert len({promotion[k] for k in ("release", "snapshot", "policy")}) == 3
    assert (promotion["result_count"], promotion["error_class"]) == (3, None)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (PermissionError, ErrorClass.DENIED),
        (errors.InsufficientPrivilege, ErrorClass.DENIED),
        (errors.RaiseException, ErrorClass.DENIED),
        (TimeoutError, ErrorClass.TIMEOUT),
        (errors.QueryCanceled, ErrorClass.TIMEOUT),
        (errors.LockNotAvailable, ErrorClass.TIMEOUT),
        (errors.OperationalError, ErrorClass.UNAVAILABLE),
        (ConnectionError, ErrorClass.UNAVAILABLE),
        (ValueError, ErrorClass.INVALID_INPUT),
        (KeyError, ErrorClass.INVALID_INPUT),
        (RuntimeError, ErrorClass.INTERNAL),
        (KeyboardInterrupt, ErrorClass.INTERNAL),
    ],
)
def test_failure_logs_only_its_class(
    caplog: pytest.LogCaptureFixture,
    error: type[BaseException],
    expected: ErrorClass,
) -> None:
    raised = error(SENSITIVE)
    with pytest.raises(error) as caught, measured(Stage.EXPORT):
        raise raised
    assert caught.value is raised
    (record,) = records(caplog)
    assert record["error_class"] == expected.value
    assert record["release"] is record["result_count"] is None
    assert not any(word in caplog.text for word in SENSITIVE.split())


class BrokenStream:
    def write(self, text: str) -> None:
        raise OSError("sink down")

    def flush(self) -> None: ...


class BrokenHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        raise SystemExit("sink down")


class StalledHandler(logging.Handler):
    released = Event()

    def emit(self, record: logging.LogRecord) -> None:
        self.released.wait()


def refuse(record: logging.LogRecord) -> bool:
    raise RuntimeError("filter down")


@pytest.mark.parametrize("sink", ["stream", "handler", "stalled", "filter"])
def test_broken_sink_never_changes_the_outcome(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str], sink: str
) -> None:
    logger = logging.getLogger("broken." + sink)
    logger.setLevel(logging.INFO)
    if sink == "filter":
        logger.addHandler(logging.NullHandler())
        logger.addFilter(refuse)
    else:
        handlers: dict[str, logging.Handler] = {
            "stream": logging.StreamHandler(BrokenStream()),
            "handler": BrokenHandler(),
            "stalled": StalledHandler(),
        }
        logger.addHandler(handlers[sink])
    monkeypatch.setattr(operations, "TELEMETRY", logger)
    monkeypatch.setattr(operations, "EMIT_SECONDS", 0.05)
    finished = False
    with measured(Stage.PROMOTION):
        observe("a" * 64, "b" * 64, "c" * 64, 3)
        finished = True
    assert finished
    raised = ValueError(SENSITIVE)
    try:
        raise RuntimeError(SENSITIVE)
    except RuntimeError:
        # Even a retry inside the caller's own handler must not leak its text.
        with pytest.raises(ValueError) as caught, measured(Stage.PROMOTION):
            raise raised
    assert caught.value is raised
    # Interpreter shutdown waits for the handler's lock.
    StalledHandler.released.set()
    printed = capfd.readouterr().err
    assert ("sink down" in printed) == (sink == "stream")
    assert not any(word in printed for word in SENSITIVE.split())


def test_unreadable_package_reports_unknown_software(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def unreadable() -> UUID:
        raise OSError(SENSITIVE)

    monkeypatch.setattr(operations, "_software", unreadable)
    with measured(Stage.EXPORT):
        observe("a" * 64, "b" * 64, "c" * 64, 3)
    (record,) = records(caplog)
    assert record["software"] is None and record["error_class"] is None


def busy() -> Any:
    status = SimpleNamespace(transaction_status=TransactionStatus.INTRANS)
    return SimpleNamespace(info=status, dsn=SENSITIVE)


@pytest.mark.parametrize(
    ("stage", "expected", "call"),
    [
        (
            Stage.EXPORT,
            RuntimeError,
            lambda path: export_release(busy(), busy(), path, SENSITIVE),
        ),
        (
            Stage.RESTORE,
            ValueError,
            lambda path: restore_release(busy(), path, "0" * 64),
        ),
        (
            Stage.PROMOTION,
            ValueError,
            lambda path: promote(
                busy(),
                Request("0" * 64, 0),
                directory=path,
                target=busy(),
                validation=busy(),
                records=(),
            ),
        ),
    ],
)
def test_every_stage_reports_a_refused_attempt(
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
    stage: Stage,
    expected: type[Exception],
    call: Callable[[Path], object],
) -> None:
    with pytest.raises(expected):
        call(tmp_path / SENSITIVE)
    (record,) = records(caplog)
    assert record["stage"] == stage.value and record["error_class"] is not None
    assert not any(word in caplog.text for word in SENSITIVE.split())
    assert str(tmp_path) not in caplog.text
