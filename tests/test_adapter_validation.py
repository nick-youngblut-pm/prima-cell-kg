"""Small known-answer fixture using an offline image pin and simulated identities."""

import json
from dataclasses import asdict, replace
from hashlib import sha256
from inspect import getsource
from platform import python_version

import pytest

from prima_cell_kg.adapter_validation import Adapter, CodeReview, KnownAnswer
from prima_cell_kg.admission import rules_digest
from prima_cell_kg.checkpoint import Hold, Run
from prima_cell_kg.evidence_review import Batch
from prima_cell_kg.images import ContainerImage
from tests.test_evidence_review import BATCH, DATA


def adapt(sign: bytes) -> bytes:
    return {b"activate": b"1", b"inhibit": b"-1"}[sign]


def broken(sign: bytes) -> bytes:
    return b"1"


def run_fixture(adapter: Adapter, sign: bytes) -> bytes:
    if adapter.source == getsource(broken).encode():
        return broken(sign)
    assert adapter.source == getsource(adapt).encode()
    return adapt(sign)


def implementation(batch: Batch) -> Adapter:
    run = Run(
        "run-" + batch.access.scope_id,
        batch.access.scope_id,
        batch.access.policy_version,
        "Normalize signed associations",
        (batch.source.file_sha256,),
        "first",
        sha256(b"synthetic-image").hexdigest(),
    )
    return Adapter(
        run,
        getsource(adapt).encode(),
        (f"python=={python_version()}",),
        rules_digest(),
        b"inhibit",
        b"-1",
    )


def evaluate(adapter: Adapter, batch: Batch) -> CodeReview:
    result = KnownAnswer(adapter.digest, run_fixture(adapter, adapter.known_input))
    return CodeReview(
        adapter, batch.access, result, "accept", "Reviewed both sign mappings"
    )


def stage(batch: Batch, adapter: Adapter) -> Batch:
    rows = []
    for row in batch.rows:
        claim = DATA["reports"][row.locator]["claim"]
        sign = int(run_fixture(adapter, DATA["claims"][claim]["sign"].encode()))
        rows.append(replace(row, proposal=replace(row.proposal, sign=sign)))
    staged = json.dumps([asdict(row) for row in rows], sort_keys=True).encode()
    return replace(
        batch,
        rows=tuple(rows),
        adapter_sha256=adapter.digest,
        staged_sha256=sha256(staged).hexdigest(),
    )


def test_same_run_known_answer_and_retention() -> None:
    adapter = implementation(BATCH)
    code = evaluate(adapter, BATCH)
    assert stage(BATCH, adapter).rows == BATCH.rows
    assert code.verdict == "accept"
    assert code.digest == sha256(code.encode()).hexdigest()
    _, record = json.loads(code.encode())
    saved = record["adapter"]
    assert bytes.fromhex(record["source_hex"]) == getsource(adapt).encode()
    assert saved["source_sha256"] == sha256(getsource(adapt).encode()).hexdigest()
    assert saved["run"]["image_digest"] == adapter.run.image_digest
    assert saved["dependencies"] == [f"python=={python_version()}"]
    assert record["observed_output_hex"] == saved["expected_output_hex"]
    assert record["verdict"] == "accept"
    wrong = replace(code, result=KnownAnswer(adapter.digest, b"1"))
    assert wrong.verdict == "reject"
    assert wrong.digest != code.digest
    assert replace(code, decision="reject").verdict == "reject"
    with pytest.raises(ValueError):
        replace(code, reason=" ")
    with pytest.raises(ValueError):
        replace(code, access=replace(code.access, scope_id="another"))


def test_retest_after_changes() -> None:
    adapter = implementation(BATCH)
    code = evaluate(adapter, BATCH)
    batch = stage(BATCH, adapter)
    for changed in (
        replace(adapter, source=adapter.source + b"\n"),
        replace(adapter, run=replace(adapter.run, image_digest="a" * 64)),
        replace(adapter, run=replace(adapter.run, run_id="another")),
        replace(adapter, dependencies=("python==3.10.1",)),
        replace(adapter, known_input=b"activate"),
        replace(adapter, expected_output=b"1"),
        replace(adapter, rules_sha256="f" * 64),
    ):
        assert changed.digest != adapter.digest
        assert replace(batch, adapter_sha256=changed.digest).digest != batch.digest
        with pytest.raises(ValueError, match="test"):
            replace(code, adapter=changed)


def test_require_exact_pins_and_fixture() -> None:
    adapter = implementation(BATCH)
    for pin in (
        "example==1!2.3rc4",
        "example==1.0.post1",
        "example==1.0.dev1",
        "example==4.5+build.1",
    ):
        assert replace(adapter, dependencies=(pin,)).dependencies == (pin,)
    for pins in (
        (),
        ("x==1.dev",),
        ("x==1+*",),
        ("x==1", "x==2"),
        ("x==latest",),
        ("x==1.*",),
        ("x>=1",),
        ("x==1", "y"),
    ):
        with pytest.raises(ValueError):
            replace(adapter, dependencies=pins)
    with pytest.raises(ValueError):
        replace(adapter, source=b"")
    with pytest.raises(ValueError):
        replace(adapter, expected_output=b"")
    with pytest.raises(ValueError):
        replace(adapter, run=replace(adapter.run, image_digest="latest"))
    with pytest.raises(ValueError):
        replace(adapter, rules_sha256="")


def test_recover_exact_code_review() -> None:
    code = evaluate(implementation(BATCH), BATCH)
    assert CodeReview.decode(code.encode(), code.digest) == code
    changed = code.encode().replace(b"adapter-review-v1", b"adapter-review-v2")
    with pytest.raises(ValueError, match="digest"):
        CodeReview.decode(changed, code.digest)
    with pytest.raises(ValueError, match="unsupported"):
        CodeReview.decode(changed, sha256(changed).hexdigest())
    changed = code.encode().replace(code.adapter.source.hex().encode(), b"abcd")
    with pytest.raises(ValueError, match="Invalid"):
        CodeReview.decode(changed, sha256(changed).hexdigest())
    alternate = replace(code.adapter, known_input=b"activate", expected_output=b"1")
    assert evaluate(alternate, BATCH).subject == code.subject
    assert evaluate(alternate, BATCH).digest != code.digest


def test_recover_pinned_conversion() -> None:
    base = implementation(BATCH)
    image = ContainerImage(
        "region-docker.pkg.dev/example/registry/probe@sha256:" + base.run.image_digest,
        "sha256:" + "c" * 64,
        "sha256:" + "d" * 64,
    )
    adapter = replace(base, run=replace(base.run, container=image))
    code = evaluate(adapter, BATCH)
    assert CodeReview.decode(code.encode(), code.digest) == code
    changed = replace(image, squashfs="sha256:" + "e" * 64)
    new = replace(base, run=replace(base.run, container=changed))
    with pytest.raises(ValueError):
        replace(code, adapter=new)
    with pytest.raises(Hold):
        replace(adapter, run=replace(adapter.run, image_digest="a" * 64))
