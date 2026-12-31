# Offline release rehearsal

Use only small synthetic graphs. The writer and loader hold the candidate in
memory and compare all rows. They use idle psycopg connections to existing
databases. The caller supplies one exclusive, private local root for the
release namespace. Store it outside the checkout.

1. Reserve and freeze the default exploration snapshot in the working
   database with the canonical policy and current scoring version. Commit
   consensus built for that snapshot.
2. Have a separate provisioner supply an empty database for export.
   Revoke PUBLIC database and schema privileges. Allow CONNECT only to the
   database owner and a dedicated loader login. Give the loader CREATE on
   the database and USAGE and CREATE on the public schema. Close the
   provisioner session. Verify role memberships, default grants and identity
   separation independently. The loader applies the approved serving revision
   and loads rows together at the default read-committed isolation level.
   Keep the development administrator and serving role off this target.
   Reader targets from the [development script](../development/README.md#restricted-database-script)
   are reserved for `restore_and_grant` and cannot serve as export targets.
3. Call `export_release(working, target, root, snapshot_id)` from
   `prima_cell_kg.export`. The writer reads one repeatable-read view and
   checks the working revision, exact membership, current source eligibility,
   dependencies and recomputed consensus. It reserves a new directory named
   by the SHA-256 of the UTF-8 release ID. A collision stops the export.
4. Keep the returned snapshot manifest digest in an independent trusted
   record. Provision `new_target` as a second empty database with the loader
   and grants from step 2. After a fresh rights and authority check, call
   `restore_release(new_target, directory, manifest_sha256)` for that private
   copy. Use `restore_and_grant` for development reader copies.
   Never obtain the expected digest from the copy being restored.
5. Before promotion the publisher must call
   `verify_projection(working, target, release)` to compare the pinned files,
   working selection and restored tables again. Hold the publication locks
   through verification, the authority and rights decision and any pointer change.
   Use trusted connections with full visibility, row security disabled, a
   trusted search path and consistent transactions. The publisher separately
   owns authorization, review, accounting and catalog checks.
6. Before granting access a separate job must recheck the files and serving copy with
   `verify_restore(target, directory, manifest_sha256)` without working
   access. Hold the grant lock, disable row security in the transaction and
   independently verify the expected objects and intended reader privileges.

Both builds use the same transaction for the serving migration, PostgreSQL
`COPY FROM STDIN`, integrity checks and readback. A failure rolls back the
load. The local staging filesystem must support hard links and directory
sync. A crash after commit can leave an unregistered copy. Keep it closed.
An interrupted directory stays reserved. Retain it for private reconciliation
and retry under a new reservation. The loader never creates databases,
grants access, registers a generation or changes a publication pointer.

## Format and compatibility

The default format `default-parquet-v1` writes serving revision
`s002_report_coverage` and scoring version `descriptive-v1`. It accepts
snapshots frozen at working revisions `w009_consensus` through
`w011_report_coverage`. Artifacts sealed at `s001_projection` keep their
original files and digests. They restore, archive and verify at that revision
without `projection.technical`. Never upgrade a restored copy in place. It can
no longer be verified. Restore the sealed files into a new database instead.
A snapshot frozen at `w011_report_coverage`
cannot use the earlier format. The identity and context revisions define the synthetic
vocabulary. Reader compatibility is separate. A reader needs permission to
verify the serving revision in `public.alembic_serving` and can use only its
approved views in `serving`. Keep the underlying `projection` tables private.

The parent inventory in `release.json` pins the paths, sizes, row counts
and SHA-256 digests of the typed Parquet files. Counts and ordinals use
64-bit integers. Flags use booleans. Notices and publication identifiers use
string lists. Unbounded decimal measurements of association uncertainty and
experimental conditions use lossless decimal strings. The loader checks
column names, order and types even on empty tables.

The final `manifest.json` pins that inventory, scope, policy, source cutoff,
versions and digests. It appears only after the private build succeeds.
Logical hashes cover compact ASCII JSON with sorted object keys and rows
ordered by their encoded bytes. The membership digest follows the builder's
ordered fixed-width identifiers. The consensus digest covers headers and
all inputs. Comparison-only inputs preserve the independence calculation
without contributing votes or coverage. A separate digest covers sorted
relationship, evidence and publication reads.

Only entities referenced by eligible assertions and interventions are
included. The relationship view pairs each endpoint ID and kind with
`source_taxon` or `target_taxon`. The component view pairs `entity` with
`entity_kind` and `entity_taxon`. Restoration checks the frozen context
digest against the normalized terms and intervention components.

The projection contains source versions, attribution notices, mapping,
adapter and admission rule digests, dependencies, experiment and study
references, and eligible reports and summaries. The reporting
release and its upstream rights appear in `serving.reporting`. The observation
and its dependencies appear in `serving.lineage`. Publication links come
from the frozen snapshot. Multiple reporters for the same observation
retain their distinct attributions and share the same independent vote.

The evidence view preserves the report's experiment IDs, quality assessment,
optional sample size and [technical record](grouping.md#before-importing-study-data)
with its confounding flag. In the lineage view, `selected_experiment` marks
only contributing experiments. Every traceable report must already have an
explicit selection, even with one experiment in its ancestry. Reports with
unknown independence or only a publication link select no experiments and
cast no votes. Both still require verified source ancestry. The projection
omits original files, unrelated aliases, unbound annotations, sample identifiers, protected
controls and mutable serving locations. It supports the default synthetic
fixture only. Object storage retention, workload identity tests, downstream
reader verification, program fits and production publication remain separate.

## Archive and retrieve a sealed export

The [storage adapter](../src/prima_cell_kg/release_storage.py) works with
injected bucket handles. Only use it with a trusted, privately restored
`VerifiedRelease` from `export_release`. Keep the local directory exclusive.
Independently verify the project, owner, approved bucket and release prefix
including the trailing slash. Check retention, access separation and the
[development holds](../development/README.md) before any deployment.

1. The publisher calls `archive` with create-only access. The builder checks
   each exact generation via `verify_object` using its own get-only identity
   and independently approved destination and release ID. Supply this check
   through the trusted `verify` callback. Authenticate the response against
   the complete object pin. Never share credentials between the two roles.
2. Keep the returned `ReleasePin` in protected storage with the approved
   manifest digest. The pin records each path, generation, size and digest.
   A failed create or lost acknowledgement may leave objects, even the final
   manifest. Hold, preserve the namespace and reconcile independently.
   Never overwrite, infer completion from a listing or reuse a reservation.
3. The builder calls `fetch` with the trusted pin, independently approved
   manifest digest and a fresh private root. Pass the returned directory and
   digest to `restore_release`. Discard partial directories after a failure.
   Recheck restore results before any catalog decision.

For development, the [operator commands](../development/README.md#verify-before-opening-access)
`archive` and `fetch` supply both identities and accept only the synthetic
fixture.

### Recover a partial archive

A failed `archive` leaves its uploads in place and no pins file. The name is
taken, so a second run stops. The command never deletes or resumes.

1. Keep the evidence file and the sealed directory. `uploaded` in the record
   lists each object whose upload returned, with its generation and digest. One more may
   exist if the last acknowledgement was lost.
2. The bucket owner, not a workload, lists every generation under the release
   prefix and compares size and content with the sealed files. Treat any other
   object as an incident and stop.
3. With separate approval, the owner deletes exactly those generations and
   confirms the prefix is empty. Then run `archive` again. If a retention lock
   prevents deletion, approve a plan with a new `object_prefix` instead.

The adapter assumes trusted clients and an immutable destination. It cannot
establish IAM, enable retention, authenticate a callback or move a pointer.
