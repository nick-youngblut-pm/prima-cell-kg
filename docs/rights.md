# Check an artifact before use

Apply `src/prima_cell_kg/migrations/002_rights.sql` once in a transaction
with a trusted search path. The ledger contains metadata only. Use separate
trusted writers and a reader with full visibility of these three tables.
Restrict schema creation and history changes to the owner. Never expose
the detailed findings through an audience-facing API.

## Record the evidence

1. Insert each `source_release` with a stable artifact ID, resource, exact
   version, lowercase SHA-256 of the bytes, HTTPS URL, retrieval time and
   source partition. Insert contributors first. Use an empty upstream array
   only for an original source. Leave `lineage_complete` false unless the
   full contributor list is verified. Source records are immutable. Stage
   incomplete manifests separately if they will need correction.
2. Append a `terms_observation` with the official terms URL, retrieval time
   and SHA-256 of the terms. Start at version 1 for each artifact. On change,
   immediately append the next version, including for every file affected
   by shared terms. This blocks new use through any dependent aggregate.
3. Append a `license_decision` for that exact observation. Number decisions
   from 1 within each observation. The highest revision replaces the entire
   previous grant. Record an explicit audience, evaluator, effective time,
   exclusive expiry (null for no expiry), cost, permissions, providers,
   required notices and control IDs. Empty arrays mean none. Record unknown
   conditions as unresolved. Only approve when obligations can be represented
   and jointly satisfied. Keep any paid entitlement and its expiry for
   audit. Even an active paid entitlement cannot pass this policy.

A decision applies to one audience. To suspend a grant append a higher
revision with status `suspended`. There is no fallback to older grants.
The ledger relies on trusted qualification to verify the evidence, URLs,
chronology and completeness. It does not retrieve terms or interpret them.

## Assess a proposed use

The trusted caller derives the audience and partition from authorization,
verifies the file digest, enumerates every intended operation, and supplies
only notices present in the proposed manifest and independently verified
controls. Use specific control IDs that include the relevant scope and
version. Include copyright, license and modification statements as required.

```python
from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights

pin = Artifact("sample", "v1", "a" * 64)
use = Use(
    audience="team",
    operations=frozenset({Operation.STORAGE, Operation.ADAPTATION}),
    notices=frozenset({"Example credit"}),
)
result = assess_rights(connection, pin, use)
if not result.allowed:
    raise PermissionError("Artifact use denied")
```

All operations require commercial permission. Retention also requires
storage. Model transfer requires model use, transfer permission and an
exact provider match. Evaluate each route separately. Export needs its own
permission. Public-only requests exclude proprietary inputs at every depth.
Assess software and experimental inputs separately, each for its own use.

The check reads a single statement snapshot. Use a fresh read-committed
statement on the authoritative database with a statement timeout. Treat
any exception as a hold. Recheck immediately before use or promotion.
Record the request and all findings with the candidate. Each finding
identifies the exact source, terms and decision, carries the required
attribution and lists denial reasons. A shared contributor appears once.

This check supplies one input to admission. Callers still handle identity,
access, scientific qualification, revocation of existing snapshots and
caches, and authorized retention. No live source is approved here.
