# Freeze a private default snapshot

The synthetic working builder reserves a release name and seals the eligible
evidence **before scoring**. It has no reader, access grant, approval state
transition or active release pointer. Production use remains out of scope.

## Build and consume

Apply the working Alembic history through the package head, including
`w011_report_coverage`. Give only the trusted builder `SELECT` and `INSERT` on
the first six working tables below, and `INSERT` alone on the last. Give
downstream jobs read-only access to those of the first six they check. Both
need full visibility over their inputs.
Deny untrusted writes to admission receipts, evidence, lineage and rights.
The builder, exporter and publisher need `USAGE` on schema `kg`, `EXECUTE`
on `kg.admitted_at(bigint)` and `SELECT` on `public.alembic_working` with
no active row filtering. Use an idle connection to the working database.

```python
from hashlib import sha256

from prima_cell_kg.snapshot import default_policy, freeze_default

policy = default_policy("team")
candidate = freeze_default(
    db,
    release_id="sample-release",
    snapshot_id="sample-default",
    audience="team",
    policy_sha256=sha256(policy).hexdigest(),
    scoring_version="descriptive-v1",
)
```

The builder owns one repeatable-read transaction. Each successful call needs
fresh names. On an uncertain commit, reconcile the exact snapshot and release
with `load_snapshot(db, snapshot_id)` before retrying. Reusing an existing
name fails without replacing it. The same eligible evidence has the same
membership digest under fresh names.

| Working table | Frozen fields and use |
| --- | --- |
| `kg.release` | Unpublished reservation, committed admission cutoff, working revision and scoring version |
| `kg.snapshot` | Default snapshot ID, release ID, audience, purpose, access tier, policy and membership digests, counts |
| `kg.snapshot_membership` | Composite key `(snapshot_id, evidence_id)` for downstream foreign keys. Each evidence ID is the stable admission version and pins its standing rules digest. |
| `kg.snapshot_origin` | Exact observation artifact, terms and license decision versions per member, including inherited dependencies |
| `kg.snapshot_reporting` | Independent reporting release and all upstream rights pins per member |
| `kg.snapshot_publication` | Publication links for eligible experiments at freeze, excluding later discoveries |
| `kg.snapshot_exclusion` | Owner-only count per claim of the admitted reports for this audience that rights, lineage or policy removed at freeze |

Never grant a service `SELECT` on `kg.snapshot_exclusion` or copy its counts
into an export, reader view, error or released summary. They reveal hidden
sources. A claim without a row lost no report. Snapshots frozen before
`w011_report_coverage` have no rows because nothing was counted. Candidates
rejected at admission are separate.

The membership digest is SHA-256 over the concatenation of sorted 64-character
lowercase evidence IDs encoded as ASCII. For no members, hash the empty byte
string. It covers the set alone. Manifest integrity, provenance and consensus
need separate checks. Preserve the exact bytes of `default_policy(audience)`
with the export. They bind the audience and the versioned exploration rules.
The policy digest does not grant access.

- **Consensus** can obtain the immutable set from
  `load_snapshot(db, snapshot_id).evidence_ids`. Filter before grouping.
  Call `require_membership(db, snapshot_id, evidence_ids)` for each proposed
  subset and reference the composite key on every persisted evidence input.
- **Export** must pass `exact=True` to that check for the complete population.
  Reject duplicate IDs, missing members and out-of-set references. In the same
  fresh repeatable-read transaction, set `LOCAL row_security = off` and call
  `verify_lineage(db, snapshot_id)`. It returns separate observation and
  reporting sets of evidence ID, artifact ID, terms version and decision
  version after checking current eligibility and exact lineage. Scope
  every join to those frozen keys and the frozen publication links.
- **Publication** must independently recheck current rights, authorizations,
  reviewer verdicts, costs, contents and restoration. For a fresh read-committed
  transaction with row security set to fail on filtering, `verify_origins`
  also rejects any correction or withdrawal of a member since the frozen
  cutoff. It takes share locks on the admission batch and change tables,
  rights decisions, terms and other eligibility inputs through
  `kg.lock_snapshot_inputs()`. Grant execute only to the restricted publisher.
  Hold locks through the decision. Build a fresh candidate after a
  correction or withdrawal. Historical membership stays unchanged.
  A repeatable-read export check alone cannot establish current rights
  at promotion.

Set a finite transaction-local statement timeout before checking lineage,
including when waiting on locks. If the timeout is disabled, the helper
sets a 30-second limit for the rest of the transaction.

## Eligibility and history

Start from `kg.admitted_at(source_cutoff)`. Each version links through
`kg.admission_change.version_sha256` to its batch, source locator, coverage,
mapping and review digests. The trusted admission writer owns validation of
those receipts. Follow the source artifact and all inputs to their immutable
datasets and analysis runs. Require agreement between graph and rights
lineage. Independently follow the reporting release in `kg.evidence.reporting_id`
through its source releases. A denied reporter cannot contribute even when
the observation is permitted. Reporter identities do not create extra votes.
A publication-only report must also clear every linked experiment
and its sources. Keep it for coverage without an independent vote. Exclude
unresolved origins and mixed derivatives with any ineligible input.
An authorized report with known ancestry but unknown independence stays
in coverage with no vote. Selecting one experiment for a report never
reduces the set of sources subject to eligibility checks.

The default builder accepts only public sources with free commercial,
storage, retention, adaptation and export permissions for the exact audience.
It claims no controls or notices, so unmet obligations exclude the source.
Apply supersessions and exclusions on both lineages. Check the snapshot
policy, the admission access policy and the adapter rules digest shared
across review scopes. The builder checks for rights changes from transaction
start through the start of the final assessment statement. If a time boundary
falls in that interval, even on denied inputs, retry in a fresh transaction.
Expiry after that check requires fresh verification before use. Create a
fresh candidate to change membership. This in-memory builder
targets small synthetic fixtures. Arbitrary exclusions, proprietary inputs
and formal evaluation isolation require additional policy and checks.

## Restricted serving inventory

Keep `snapshot_catalog` inaccessible to builders and consumers. A separate
job can record one immutable manifest reference, checksum and logical digest
per snapshot, then a new generation for each serving copy. It must verify
the actual serving database revision with `verify_revision` on that target,
content parity, isolation, role grants and access denials before marking a
copy ready. Record the applied revision and workload binding on the
generation. The inventory stores assertions by this trusted job. It makes
no connection to the serving target.

A generation starts in `building`. Rechecking a ready copy may advance
`verified_at` without changing its bindings. The timestamp cannot move
backward or into the future. A failed attempt is terminal and leaves
the previous ready copy intact. Retire a ready generation and mark its
verified replacement ready in one transaction. At most one is ready per
snapshot. Retired rows stay in history and cannot reappear in
`snapshot_catalog.ready_generation`. This restricted view reports only
technical readiness. A separate publisher must control availability.
Retirement must also revoke grants and drain sessions outside this inventory.

## Resolve a published name

`resolve(db, release_id=...)` or `resolve(db, snapshot_id=...)` from
`prima_cell_kg.resolver` returns the ready serving location. It requires a
publication in `rehearsal.history` with the same release, snapshot and
manifest digest. A draft, an unapproved release, an unknown name and a release
whose copy is retired all raise the same `LookupError`. An earlier published
release stays resolvable after a newer one or a rollback. Retire its
generation to close it.

Run it on an idle connection in the restricted job, on the database that holds
both histories. An open transaction is refused because it could still see a
retired copy. The
login needs `SELECT` on both revision tables, `kg.snapshot`,
`snapshot_catalog.generation`, `snapshot_catalog.manifest`,
`snapshot_catalog.ready_generation` and `rehearsal.history`. The development
script grants this combination to no service. A resolved location grants no
access. Check the caller's purpose, audience and current rights separately.
