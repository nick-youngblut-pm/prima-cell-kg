"""Check the synthetic cases and their hand-written answers without a database."""

import tomllib
from collections import defaultdict
from fractions import Fraction
from pathlib import Path
from typing import Any

import pytest

FIXTURES = Path(__file__).with_name("fixtures")
DATA = tomllib.loads((FIXTURES / "evidence.toml").read_text())
EXPECTED = tomllib.loads((FIXTURES / "expected.toml").read_text())
VOTES = ("support", "opposition", "qualified_null", "unresolved")


def test_fixture_cases() -> None:
    experiments = DATA["experiments"]
    reports = DATA["reports"]
    assert set(DATA["contexts"]) == {"rest", "pulse"}
    assert (
        DATA["contexts"]["rest"]["condition"] != DATA["contexts"]["pulse"]["condition"]
    )
    assert DATA["predicate"]["directed"] and DATA["predicate"]["exclusive"]
    assert DATA["predicate"]["required_signs"] == ["activate", "inhibit"]
    claims = DATA["claims"]
    assert claims["up"]["sign"] == "activate"
    assert claims["down"] == {**claims["up"], "sign": "inhibit"}
    assert claims["reverse"] == {**claims["down"], "context": "pulse"}
    assert claims["other"] == {**claims["up"], "context": "pulse"}
    assert reports["original"]["claim"] == reports["repeat"]["claim"] == "up"
    for key in ("original", "repeat"):
        assert lineage(reports[key]["origin"])[0][-1] == "a"
    assert reports["original"]["source"] != reports["repeat"]["source"]
    assert (
        experiments["b"]["paper"]
        == experiments["c"]["paper"]
        == reports["citation"]["paper"]
    )
    assert len({exp["sample"] for exp in experiments.values()}) == len(experiments)
    assert reports["blocked"]["origin"] == "x"
    assert lineage(reports["derived"]["origin"]) == [
        ["mixed", "analysis", "x"],
        ["mixed", "e"],
    ]
    assert not experiments["x"]["allowed"]


def test_candidate_identity() -> None:
    aliases: dict[str, list[str]] = defaultdict(list)
    for protein, row in DATA["proteins"].items():
        for alias in row["aliases"]:
            aliases[alias].append(protein)
    ambiguous = {key: ids for key, ids in aliases.items() if len(ids) > 1}
    assert ambiguous == EXPECTED["ambiguities"]

    rejected = {}
    for key, report in DATA["reports"].items():
        assert DATA["sources"][report["source"]]["release"]
        claim = DATA["claims"][report["claim"]]
        context = DATA["contexts"][claim["context"]]
        for endpoint in (claim["regulator"], claim["target"]):
            if endpoint in ambiguous:
                rejected[key] = "ambiguous_identifier"
            else:
                protein = DATA["proteins"][endpoint]
                assert protein["taxon"] == context["taxon"]
                assert protein["state"]
        if "sign" not in claim:
            rejected[key] = "missing_sign"
        else:
            assert claim["sign"] in DATA["predicate"]["required_signs"]
    assert rejected == EXPECTED["rejections"]


def lineage(origin: str) -> list[list[str]]:
    if origin in DATA["experiments"]:
        return [[origin]]
    return [
        [origin, *path]
        for parent in DATA["derivations"][origin]
        for path in lineage(parent)
    ]


@pytest.mark.parametrize("snapshot", ["default", "holdout"])
def test_snapshot_membership(snapshot: str) -> None:
    expected = EXPECTED["snapshots"][snapshot]
    excluded = DATA["snapshots"][snapshot]["exclude_studies"]
    authorized, forbidden, held_out = {}, [], []
    for key, report in DATA["reports"].items():
        if key in EXPECTED["rejections"]:
            continue
        if "paper" in report:
            assert "origin" not in report
            paths = [[report["paper"]]]
            roots = [
                exp
                for exp in DATA["experiments"].values()
                if exp["paper"] == report["paper"]
            ]
            assert roots
        else:
            paths = lineage(report["origin"])
            roots = [DATA["experiments"][path[-1]] for path in paths]
        if any(not root["allowed"] for root in roots):
            forbidden.append(key)
        elif any(root["study"] in excluded for root in roots):
            held_out.append(key)
        else:
            (authorized[key],) = paths

    assert sorted(forbidden) == sorted(expected["forbidden"])
    assert sorted(held_out) == sorted(expected["held_out"])
    assert sorted(authorized) == sorted(expected["authorized"])
    assert authorized == {key: EXPECTED["lineage"][key] for key in authorized}
    if snapshot == "default":
        assert authorized == EXPECTED["lineage"]


def scope(claim_id: str) -> tuple[str, str, str]:
    # The predicate, mechanism, readout and molecular states are fixed.
    claim = DATA["claims"][claim_id]
    return claim["regulator"], claim["target"], claim["context"]


def check_answer(answer: dict[str, Any], authorized: list[str]) -> None:
    query = DATA["claims"][answer["claim"]]
    groups: dict[str, set[str]] = defaultdict(set)
    citations = []
    excluded = 0
    for key, report in DATA["reports"].items():
        if key in EXPECTED["rejections"]:
            continue
        if scope(report["claim"]) != scope(answer["claim"]):
            continue
        claim = DATA["claims"][report["claim"]]
        if key not in authorized:
            excluded += 1
            continue
        if "paper" in report:
            citations.append(key)
            continue
        (path,) = lineage(report["origin"])
        experiment = path[-1]
        if "null_ci95" in report:
            low, high = report["null_ci95"]
            left, right = DATA["predicate"]["equivalence"]
            assert low <= 0 <= high
            stance = (
                "qualified_null" if left <= low <= high <= right else "inconclusive"
            )
        else:
            stance = "support" if claim["sign"] == query["sign"] else "opposition"
        groups[experiment].add(stance)

    by_stance: dict[str, list[str]] = defaultdict(list)
    for group, stances in groups.items():
        outcome = "unresolved" if len(stances) > 1 else next(iter(stances))
        by_stance[outcome].append(group)
    for stance in (*VOTES, "inconclusive"):
        assert sorted(by_stance[stance]) == sorted(answer[stance])
    assert sorted(citations) == sorted(answer["publication_only"])
    counts = [len(by_stance[stance]) for stance in VOTES]
    assert counts == answer["counts"]
    assert excluded == answer["excluded"]
    assert len(groups) == answer["eligible"]
    assert sum(counts[:3]) == answer["informative"]
    total = sum(counts)
    assert total == answer["voting"]
    assert [
        str(Fraction(n, total)) if total else "undefined" for n in counts
    ] == answer["fractions"]


@pytest.mark.parametrize("snapshot", ["default", "holdout"])
def test_exact_context_answers_and_paths(snapshot: str) -> None:
    expected = EXPECTED["snapshots"][snapshot]
    answers = [EXPECTED["answers"][name] for name in expected["answers"]]
    assert [row["claim"] for row in answers] == ["up", "reverse", "next"]
    assert {scope(row["claim"]) for row in answers} == {
        scope(DATA["reports"][key]["claim"]) for key in expected["authorized"]
    }
    edges: dict[str, list[str]] = defaultdict(list)
    for answer in answers:
        check_answer(answer, expected["authorized"])
        claim = DATA["claims"][answer["claim"]]
        if claim["context"] == "rest" and answer["support"]:
            edges[claim["regulator"]].append(claim["target"])
    paths = [["alpha", target] for target in edges["alpha"]]
    hops = [path + [end] for path in paths for end in edges[path[-1]]]
    assert paths + hops == expected["paths"]
