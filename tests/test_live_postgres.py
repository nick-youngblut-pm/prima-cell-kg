"""The complete rehearsal against the protected ledger in disposable CI."""

from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from time import sleep, time
from typing import Any

import pytest

from prima_cell_kg.broker import LedgerFence
from prima_cell_kg.checkpoint import Hold
from prima_cell_kg.development import development_plan
from tests import test_authority, test_live
from tests.test_authority import APPROVE, SETTLE, Connection, connect
from tests.test_development import PROJECT
from tools import live

database = test_authority.database
logins = test_authority.logins
pin = test_live.pin
settings = test_live.settings
pytestmark = test_authority.pytestmark


@pytest.fixture
def world(
    tmp_path: Path,
    settings: Path,
    pin: Path,
    logins: dict[str, Connection],
    monkeypatch: pytest.MonkeyPatch,
) -> test_live.World:
    root = tmp_path / "live"
    root.mkdir()
    accountant = logins["accountant"].info
    name, login = accountant.dbname, accountant.user

    def plan(*args: Any, **options: Any) -> dict[str, Any]:
        # Only the test cluster's names differ from the packaged plan.
        result = development_plan(*args, **options)
        result["sql"]["databases"]["private"] = name
        result["sql"]["principals"]["accountant"] = login
        return result

    monkeypatch.setattr(live, "development_plan", plan)
    return test_live.build(
        root, settings, pin, lambda: int(time()), lambda _: connect(name, login)
    )


def test_documented_order(
    world: test_live.World, logins: dict[str, Connection]
) -> None:
    def approve(run_id: str) -> None:
        config = live._load(world.root / "live.toml", live.Config)
        schedule = live.approved(config, PROJECT, run_id).schedule
        logins["approver"].execute(APPROVE, (schedule.scope_id,))
        for limit in schedule.controls.limits:
            logins["approver"].execute(
                "SELECT authority.allow_route(%s, %s, %s, %s, %s, %s)",
                (
                    schedule.scope_id,
                    limit.route,
                    limit.ceiling,
                    limit.gpu_seconds_ceiling,
                    limit.source_id,
                    limit.max_age_seconds,
                ),
            )
        world.confirm(run_id, schedule.scope_id)

    def apply(run_id: str, receipt: dict[str, Any]) -> None:
        db = logins["accountant"]
        row = db.execute(
            "SELECT to_timestamp(%s)", (receipt["observed_at"],)
        ).fetchone()
        assert row is not None
        values = (
            receipt["attempt"],
            receipt["source_id"],
            receipt["receipt_id"],
            row[0],
            receipt["units"],
            receipt["gpu_seconds"],
            receipt["cancelled"],
        )
        assert db.execute(SETTLE, values).fetchone() == ("settled",)

    # Receipts carry whole seconds and must not predate the reservation.
    execute = world.execute

    def paced(run_id: str, *action: str) -> dict[str, Any]:
        if action[0] == "settle":
            sleep(1.1)
        if "--observed-at" in action:
            position = action.index("--observed-at") + 1
            stamp = str(int(time()))
            action = (*action[:position], stamp, *action[position + 1 :])
        return execute(run_id, *action)

    world.execute = paced  # type: ignore[method-assign]
    test_live.rehearse_slurm(world, approve, apply)
    test_live.rehearse_batch(world, approve, apply)


@pytest.fixture
def second(logins: dict[str, Connection]) -> Iterator[Connection]:
    info = logins["accountant"].info
    with connect(info.dbname, info.user) as db:
        yield db


def test_ledger_fence(
    logins: dict[str, Connection], second: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("prima_cell_kg.broker.sleep", lambda _: sleep(0.02))
    info = logins["accountant"].info
    holder = LedgerFence(second, "run", info.dbname, info.user)
    other = replace(holder, db=logins["accountant"])
    with holder:
        assert abs(holder.now() - time()) < 60
        with pytest.raises(Hold, match="busy"), other:
            raise AssertionError("two holders")
        with replace(other, run_id="another"):
            pass
    with other:
        pass
    for wrong in (replace(other, accountant="x"), replace(other, database="x")):
        with pytest.raises(Hold, match="unexpected"), wrong:
            raise AssertionError("wrong session")
    # Losing the session releases the section and stops the holder.
    with holder:
        second.close()
        with pytest.raises(Hold):
            holder.now()
        with other:
            pass
