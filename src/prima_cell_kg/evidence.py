"""Group only eligible reports for one exact proposition, after exclusions."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from math import isfinite

from prima_cell_kg.schema import Database, ensure_working, verify_ledger

type Bound = int | float | Decimal

_MAX_SAMPLE_ROWS = 100_000
RULE = "exact-observations-v1"
_MISSING = {"unknown", "unreported", "inapplicable", "withheld"}


class Stance(StrEnum):
    SUPPORT = "support"
    OPPOSITION = "opposition"
    NULL = "qualified_null"
    INCONCLUSIVE = "inconclusive"
    CONFLICT = "unresolved"


@dataclass(frozen=True)
class Scope:
    source: str
    target: str
    predicate: str
    context: str
    mechanism: str
    source_state: str
    target_state: str
    conditions: str
    readout: str

    def __post_init__(self) -> None:
        if not all(
            isinstance(s, str) and s and s.strip() == s for s in vars(self).values()
        ):
            raise ValueError("incomplete scope")


@dataclass(frozen=True)
class Claim:
    scope: Scope
    sign: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.scope, Scope)
            or type(self.sign) is not int
            or self.sign not in (-1, 1)
        ):
            raise ValueError("signed claim required")


def _finite(value: Bound) -> bool:
    if isinstance(value, Decimal):
        return value.is_finite()
    return type(value) is int or (type(value) is float and isfinite(value))


def classify(
    query: Claim,
    observation: Claim,
    *,
    exclusive: bool,
    null_interval: tuple[Bound, Bound] | None = None,
    equivalence: tuple[Bound, Bound] | None = None,
) -> Stance | None:
    """Compare signed effects. None means a separate proposition, outside coverage.

    Resolve context state, required terms and molecular details first. Skip
    sign comparison when any is missing. For stored evidence, retain its
    own stance on the same assertion. Only compare stored support against
    a different, mutually exclusive opposite claim.
    Supply null_interval only for a reported null test. Directional estimates
    retain their confidence intervals separately from this comparison.
    """
    if equivalence is not None and null_interval is None:
        raise ValueError("equivalence requires an interval")
    if query.scope != observation.scope:
        return None
    if observation.sign != query.sign:
        if exclusive is not True or null_interval is not None:
            return None
        if any(
            value.strip().casefold() in _MISSING for value in vars(query.scope).values()
        ):
            return None
        return Stance.OPPOSITION
    if null_interval is None:
        return Stance.SUPPORT
    low, high = null_interval
    if not (_finite(low) and _finite(high) and low <= high):
        raise ValueError("invalid interval")
    if equivalence is not None:
        left, right = equivalence
        if not (_finite(left) and _finite(right) and left < 0 < right):
            raise ValueError("invalid equivalence bounds")
        if left <= low <= high <= right:
            return Stance.NULL
    return Stance.INCONCLUSIVE


@dataclass(frozen=True)
class Report:
    stable_id: str
    stance: Stance
    # Sample IDs supplied by the caller after canonical registration.
    # An empty set means independence could not be established.
    units: frozenset[str]

    def __post_init__(self) -> None:
        if (
            not isinstance(self.stable_id, str)
            or not self.stable_id
            or self.stable_id != self.stable_id.strip()
            or not isinstance(self.units, frozenset)
        ):
            raise ValueError("invalid report")
        if any(
            not isinstance(unit, str) or not unit or unit != unit.strip()
            for unit in self.units
        ):
            raise ValueError("invalid observation unit")
        if not isinstance(self.stance, Stance) or self.stance == Stance.CONFLICT:
            raise ValueError("invalid report stance")


@dataclass(frozen=True)
class Group:
    units: tuple[str, ...]
    reports: tuple[str, ...]
    stance: Stance


@dataclass(frozen=True)
class Grouping:
    groups: tuple[Group, ...]
    unknown: tuple[str, ...]
    overlapping: tuple[str, ...]

    @property
    def sensitivity_bounds(self) -> tuple[int, int]:
        """Possible additional independent units, never part of a vote count."""
        return 0, len(self.unknown) + len(self.overlapping)


def group_reports(reports: list[Report]) -> Grouping:
    """Prefer attributable estimates over pools, never union through a pool."""
    seen: set[str] = set()
    unknown: list[str] = []
    by_units: dict[frozenset[str], list[Report]] = defaultdict(list)
    for report in reports:
        if report.stable_id in seen:
            raise ValueError("duplicate report identity")
        seen.add(report.stable_id)
        if report.units:
            by_units[report.units].append(report)
        else:
            unknown.append(report.stable_id)

    groups: list[Group] = []
    overlapping: list[str] = []
    # A primary experiment can itself cover several samples. Keep minimal
    # footprints unless two such footprints overlap without one containing the other.
    # Every proper subset contains a minimal subset. Index one sample per
    # minimal footprint so independent experiments never need pairwise scans.
    anchors: dict[str, list[frozenset[str]]] = defaultdict(list)
    minimal: set[frozenset[str]] = set()
    occurrences: Counter[str] = Counter()
    for key in sorted(by_units, key=len):
        if any(other < key for unit in key for other in anchors.get(unit, ())):
            continue
        anchors[min(key)].append(key)
        minimal.add(key)
        occurrences.update(key)
    for key, items in by_units.items():
        ids = tuple(sorted(item.stable_id for item in items))
        if key not in minimal or any(occurrences[unit] > 1 for unit in key):
            overlapping.extend(ids)
            continue
        stances = {item.stance for item in items} - {Stance.INCONCLUSIVE}
        if not stances:
            stance = Stance.INCONCLUSIVE
        elif len(stances) == 1:
            stance = next(iter(stances))
        else:
            stance = Stance.CONFLICT
        groups.append(Group(tuple(sorted(key)), ids, stance))
    return Grouping(
        tuple(sorted(groups, key=lambda group: group.units)),
        tuple(sorted(unknown)),
        tuple(sorted(overlapping)),
    )


def install_evidence(connection: Database) -> None:
    """Upgrade the working target through evidence and verify the revision."""
    ensure_working(connection, "w006_evidence")


def load_reports(
    connection: Database,
    ids: frozenset[str],
) -> dict[str, Report]:
    """Resolve original samples for an already eligible selection, before comparison.

    Require a statement timeout and one canonical registration per physical
    sample. Record unresolved aliasing as unknown before selecting reports.
    Before grouping, select IDs for one assertion, readout and set of
    conditions. Keep the stored stance within that set. For other assertions
    compare only supporting observations with resolved, exclusive scope.
    Never infer a directional observation from a hypothesis or null.
    """
    if len(ids) > 10_000:
        raise ValueError("report selection exceeds limit")
    revision = verify_ledger(connection)
    if revision in {"w002_rights", "w003_identity", "w004_context", "w005_lineage"}:
        raise RuntimeError("The working database needs the evidence revision")
    rows = connection.execute(
        """
        SELECT e.stable_id, e.stance, e.independence, s.stable_id
        FROM kg.evidence e
        LEFT JOIN LATERAL unnest(e.experiment_ids) AS selected(label) ON true
        LEFT JOIN kg.experiment x ON x.stable_id = selected.label
        LEFT JOIN kg.experiment_sample es ON es.experiment_id = x.id
        LEFT JOIN kg.sample s ON s.id = es.sample_id
        WHERE e.stable_id = ANY(%s)
          AND (SELECT count(*) = 1 AND min(version_num) = %s FROM public.alembic_working)
          AND NOT row_security_active('public.alembic_working')
          AND NOT row_security_active('kg.evidence')
          AND NOT row_security_active('kg.derivation')
          AND NOT row_security_active('kg.artifact_experiment')
          AND NOT row_security_active('kg.experiment')
          AND NOT row_security_active('kg.experiment_sample')
          AND NOT row_security_active('kg.sample')
        LIMIT %s
        """,
        (sorted(ids), revision, _MAX_SAMPLE_ROWS + 1),
    )
    samples: dict[str, set[str]] = defaultdict(set)
    own: dict[str, Stance] = {}
    for index, (stable_id, stance, independence, sample) in enumerate(rows):
        if index >= _MAX_SAMPLE_ROWS:
            raise ValueError("resolved sample rows exceed limit")
        key = str(stable_id)
        own[key] = Stance(str(stance))
        if independence == "traceable":
            if sample is None:
                raise ValueError("unresolved primary lineage")
            samples[key].add(str(sample))
    if own.keys() != ids:
        raise ValueError(
            "missing report, incompatible revision or incomplete visibility"
        )
    return {
        key: Report(key, value, frozenset(samples[key])) for key, value in own.items()
    }
