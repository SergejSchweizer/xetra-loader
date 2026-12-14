# xetra-loader

Deterministic XETRA market-data loader. The repository owns EODHD access,
Bronze/Silver/Gold datasets, PostgreSQL publication, and the Sunday schedule in
`deploy/cron/xetra-loader.cron`; `BACKLOG.md` is a historical archive.

## Contents

- [Python setup](#python-setup)
- [Local secrets](#local-secrets)
- [Lake storage format](#lake-storage-format)
- [API and durable weekly worker](#api-and-durable-weekly-worker)
- [PostgreSQL schema inventory](#postgresql-schema-inventory)
- [Schedule and resource limits](#schedule-and-resource-limits)
- [Validation](#validation)

## Python setup

The repository is pinned to **CPython 3.14.7**.

```bash
python3.14 -m venv .venv
source .venv/bin/activate  # Windows PowerShell: .venv\Scripts\Activate.ps1
python --version           # must report Python 3.14.7
python -m pip install --upgrade pip
python -m pip install -e .
python -c "import xetra_loader; print(xetra_loader.__version__)"
```

The repository-local `.venv/` is intentionally ignored and must never be committed.

For a new PostgreSQL serving database, apply the current contracts with an
administrative connection in this order: `sql/schema/001_xetra_loader.sql`,
`sql/schema/002_roles.sql`, `sql/schema/003_listing_lifecycle.sql`,
`sql/sync/001_xetra_loader_sync.sql`, and
`sql/schema/006_durable_jobs.sql`. The explicit provisioning command is
`.venv/bin/xdl-migrate --cores 6`; it uses the admin DSN to create the raw
market tables and durable job queue. `--cores` bounds PostgreSQL parallel plans; it defaults to
`weekly.cores` or six. The weekly API worker never creates or alters
PostgreSQL objects.
The XETRA login roles are `xetra_writer` and `xetra_reader`. The writer is a
superuser used by both weekly publication and controlled full refresh; this is
a deliberate high-privilege deployment choice. No additional XETRA PostgreSQL
roles are used: `xetra_writer` owns the pipeline objects, and `xetra_reader`
is reserved for externally configured read access. The files in `sql/migrations/` are
historical rename migrations, not the current clean-create setup.

## Local secrets

Copy `config.example.yaml` to `config.yaml`, then store the EODHD token and `xetra_writer` credential only there. Set `postgres.database` to `xetra_loader`; it overrides the database component of `postgres.writer_dsn`. Both `postgres.writer_dsn` (weekly/API publication) and `postgres.admin_dsn` (schema provisioning and controlled full refresh) authenticate as `xetra_writer`. `xetra_reader` is reserved for read-only consumers. The loader reads this ignored local file; never commit it. `EODHD_API_TOKEN` and `XDL_MEDALLION_ROOT` can still be provided through the environment.

Set `api.token` to a long random bearer token in `config.yaml`; it protects job
submission and status reads. The API defaults to loopback (`127.0.0.1:8765`),
so the scheduled enqueue client and API service run on the same host. The real
token must never be placed in cron arguments, logs, or tracked files.

## Lake storage format

All current row artifacts are written by Polars as Parquet with Zstandard
compression. Canonical paths are:

- Bronze monthly rows: `bronze/dataset_type={dataset_type}/exchange={exchange}/instrument_type={instrument_type}/symbol={symbol}/timeframe={timeframe}/year={YYYY}/month={YYYY-MM}/data.parquet`.
- Silver annual rows: `silver/dataset_type={dataset_type}/exchange={exchange}/symbol={symbol}/timeframe={timeframe}/year={YYYY}/{symbol}-{YYYY}.parquet`.
- Gold symbol snapshots: `gold/dataset_id={dataset_id}/dataset_type=gold_symbol_dataset/exchange={exchange}/symbol={symbol}/{symbol}_GOLD_{feature_hash}_{source_hash}.parquet`.

Typed Parquet manifests live under each layer's `_metadata/` directory and
identify the current canonical artifacts. Bronze provider objects are nested
typed Polars/Parquet values, not JSON-text payload columns. Gold
corporate-action retractions and restart checkpoints are also written as
Parquet. Legacy JSON control files are converted under the weekly lock and
removed after the Parquet copy is verified. Advisory process locks are kept
outside the lake in a hash-keyed `.logs/lake-locks/` directory next to the
lake root; they are coordination files, not lake data.

For complete Silver/Gold snapshots, new artifacts and the manifest are
published before unreferenced row files for that dataset are removed. This
keeps the manifest authoritative and makes interrupted orphan cleanup replayable.

The one-time migration reads the previous `versions/<storage_version>/`
snapshots and old row JSON, writes and validates canonical Parquet artifacts,
then moves legacy row files and obsolete layouts into a timestamped recovery
backup outside the lake. Versioned Parquet snapshots are converted one source
partition at a time and staged outside the lake; the writer buffers only one
canonical symbol/year partition instead of materializing the complete snapshot
as Python row objects. Manifests, retractions, and restart metadata are Parquet.
Legacy JSON is read only by the explicit migration path, which verifies the
Parquet replacement before removing the source. The normal runtime reader
refuses to fall back to retired layouts and requires the migration to have
published a canonical manifest first.

To migrate an existing JSON lake, first let any active writer finish, then run:

```bash
PYTHONPATH=src .venv/bin/python scripts/migrate_lake_to_parquet.py --cores 6
```

The migration uses the configured six-core default; override it with
`--cores N` to bound Polars threads and independent Bronze migration workers.
It holds the `.logs/lake-locks/` `authoritative-rewrite.lock` and `weekly.lock`, so it
cannot overlap either the destructive full refresh or the normal weekly writer.

The migration validates all Gold fingerprints in sorted Polars batches before
moving retired row artifacts below
`/home/dev_xetra/.xdl-lake-recovery-backups/`; it does not materialize the full
Silver or Gold snapshots as Python row lists for this final check. It also
checks that every canonical Silver/Gold Parquet file is referenced by exactly
one current manifest, validates declared Gold retraction sidecars, and
recoverably archives orphaned canonical artifacts and sidecars. This preserves
a recoverable copy while ensuring the lake itself contains only canonical,
manifest-owned row-bearing artifacts.

## Current scope

`BACKLOG.md` is a historical archive; it contains no active work orders. The
implemented Python pipeline owns EODHD transport, XETRA listings and corporate
actions, Bronze/Silver/Gold datasets, transactional PostgreSQL publication,
restart-safe orchestration, and acceptance verification.

The core pipeline downloads XETRA listings, EOD quotes, dividend events, and
split events from EODHD; builds their Bronze, Silver, and Gold datasets; and
publishes complete retained histories to PostgreSQL raw tables. Its
restart-safe weekly worker refreshes quote deltas and the complete corporate-
action event snapshots, replaying a listing's full quote history when its
dividend or split events change.

## API and durable weekly worker

`xdl-api` hosts both the REST application and its one durable sync worker in
the same process. The API remains available for explicit job submission. The
scheduled Sunday job uses the restart-safe weekly delta runner; cron does not
also enqueue an API job.

```text
Sunday cron ──> scripts/run_weekly_sync.sh
                       │ restart-safe quote delta; full history on action change
                       ▼
             EODHD → lake → PostgreSQL pipeline

Optional API submissions ──> xdl-api REST routes
                                  │ committed INSERT + NOTIFY
                                  ▼
                        xetra_loader.loader_jobs
                                  │ LISTEN/NOTIFY
                                  ▼
                     in-process weekly job worker
```

The API exposes `GET /healthz` (bounded database readiness plus worker state),
authenticated `POST /v1/jobs` with
`{"type":"weekly_sync"}`, and authenticated `GET /v1/jobs/{job_id}`. The
database enforces one active weekly sync at a time. The worker acquires a
PostgreSQL advisory lock, requeues any interrupted `running` job on startup,
and blocks on PostgreSQL `LISTEN/NOTIFY` while idle; it does not issue periodic
queue queries. Install `deploy/systemd/xetra-loader-api.service` to keep the
API and worker resident. The service file is a deployment artifact; it must be
installed and enabled separately by the host administrator.

The scheduled runner behind `scripts/run_weekly_sync.sh` is `.venv/bin/xdl-weekly`
with no extra command-line flags; it uses `weekly.cores` or the default of six.
It is invoked Sunday at 09:00 Europe/Vienna by `deploy/cron/xetra-loader.cron`.

## PostgreSQL schema inventory

The raw quote table `xetra_loader.eod_quotes` has **14 columns**: four identity
columns (`isin`, `exchange`, `code`, `trade_date`), one EOD timestamp, six raw
market fields (`open`, `high`, `low`, `close`, `adjusted_close`, `volume`), two
publication-audit timestamps, and the generated `available_at_utc` timestamp.
The same generated availability column exists in `listings`, `dividends`, and
`splits`: it uses the UTC publication date for listings and each row's
`trade_date`/`event_date` for market observations and corporate actions. The
date maps to the next Monday–Friday at 00:00 UTC (Friday/Saturday to Monday;
exchange holidays are not modeled). These tables contain raw OHLCV data and
metadata, not derived features.

## Schedule and resource limits

The repository cron artifact schedules the restart-safe weekly delta runner
for Sunday `09:00` in `Europe/Vienna` and the Gold lake copy at `22:00`. Both
wrappers write per-run stdout/stderr logs below `.logs/`; their cron output is
not redirected to `artifacts/`. These operational logs older than 90 days are
pruned by the wrappers. The `22:00` job copies the Gold lake to
`/volume1/Temp/Quotes`. Keep the REST enqueue out of the Sunday schedule while
the direct weekly runner is active; running both at the same time could race.
Weekly quote downloads are deltas from the latest stored date (with overlap),
unless a full dividend or split snapshot differs from the previous Silver
snapshot for that listing, in which case the complete quote history is fetched
to capture adjusted-price revisions. New listings without quote history get
an initial full snapshot, so newly listed ISINs are not skipped. Full refresh
is a separate operational recovery that must be explicitly requested, not the
scheduled mode. A provider edit to an old quote
unrelated to a corporate-action change and outside the overlap is not
automatically detected by the weekly delta policy. The full-refresh wrapper
keeps timestamped recovery backups under `/home/dev_xetra/.xdl-full-backups`.
After a verified `PASS` report is written, the wrapper retains the four newest
full-sync backup directories and the four newest archived weekly checkpoints,
pruning older matching artifacts; failed runs never trigger pruning. Unrelated
files in that directory are left untouched. `weekly.cores` defaults to **6** and can be
overridden with
`xdl-weekly --cores N`, `xdl-api --cores N`,
`xdl-bootstrap --cores N`, `xdl-migrate --cores N`,
`xdl-verify-production-sync --cores N`,
`xdl-repair-quote-quarantines --cores N`, or `XDL_CORES`.
The weekly, API, bootstrap, verification, migration, and repair entry points set
`POLARS_MAX_THREADS` before importing Polars-backed modules. The weekly startup
log records the actual native Polars pool size. The same budget bounds
concurrent provider fetches and bounded independent Silver/Gold Parquet
partition writes. Provider fetch pools are closed before the next Polars-heavy stage;
PostgreSQL publication stays serialized except for the
independent dividend/split writers, whose per-query PostgreSQL worker budgets
are divided so their combined leader-plus-worker budget does not exceed
`weekly.cores`. API
and all loader-module logs are written at DEBUG level to ignored `.logs/` files
named for their entrypoint (API, weekly, bootstrap, migration, verifier, and
enqueue client). They rotate at UTC midnight; files older than 90 days are
removed at startup and rollover. `XDL_LOG_DIR` can override the default log
directory. Log records include module names, and credentials/tokens must never
be written to logs.

Full refresh builds in `xetra_loader_build` and
`xetra_loader_sync_build`, then promotes both schemas in one PostgreSQL
transaction only after Gold and serving-state verification pass.
The old schemas remain available until the independent acceptance report is
written. Cleanup first checks PostgreSQL dependencies from outside each old
schema; any external dependency blocks cleanup and preserves both old schemas.
Only after that preflight passes is the old schema object graph removed.
Every full-sync backup is created with private directory/file permissions and
a SHA-256 inventory. Before any manually authorized restore, verify the
complete backup without opening PostgreSQL:

```bash
xdl-verify-backup /path/to/xetra-loader-YYYYMMDDTHHMMSSZ
```

The verifier fails if any file is missing, added, changed, or linked outside
the backup. It does not perform a restore.
Weekly runs, full refreshes, lake migration, and recovery tools coordinate via
`authoritative-rewrite.lock` in the hash-keyed `.logs/lake-locks/` directory;
writers that also need the weekly checkpoint take `weekly.lock` second. The
full-refresh wrapper archives any existing checkpoint only after acquiring the
authoritative lock, so a concurrent weekly run cannot
lose or race its restart state.

Every data/runtime session opened through `connect_postgres` applies PostgreSQL
parallel query and maintenance worker limits from the configured core budget.

## Validation

Run local quality gates with the repository's pinned interpreter only after
implementation is complete for every PR in the delivery batch:

```bash
.venv/bin/ruff check --no-cache src tests scripts
.venv/bin/mypy --cache-dir=/tmp/xdl-mypy-cache
.venv/bin/python -m pytest -p no:cacheprovider --import-mode=importlib
.venv/bin/python scripts/quality/benchmark_gold_transform.py \
  --rows 600000 --rounds 3 --cores 6
```

Large Gold snapshots use Polars' configured native thread pool to sort domain
records deterministically, then build canonical semantic fingerprints with a
bounded process pool using the same `--cores` budget. Both paths keep original
record objects intact and preserve the established SHA-256 payload exactly;
the process pool streams ordered chunks with bounded in-flight work. The Gold
benchmark compares serial and configured-core fingerprints, reports whether
the configured Polars pool enabled parallel sorting, and fails on divergence.
By default it reverses its deterministic synthetic inputs to exercise the
actual sort path; `--input-order sorted` measures the already-ordered fast path.
Silver partitions store a semantic fingerprint in their Parquet manifest and
are reused on replay only when the fingerprint, Parquet schema, and row count
match. Gold symbol partitions are content-addressed and likewise reused when
their schema and stored row count match; missing or mismatched artifacts are
rewritten before the replacement manifest is published.

PostgreSQL integration tests require `XDL_TEST_POSTGRES_DSN` and fail closed
unless it names an explicit test database on loopback or a Unix socket; use a
disposable database such as `xetra_loader_test`, never the production DSN. No
GitHub Actions workflow is used to run these checks. `origin/main` still
requires a `merge-gate` status check, while the workflow was retired to satisfy
the no-Actions goal. The maintainer chose to keep the no-Actions policy and
defer remote merging; do not weaken branch protection or restore an Actions
dependency implicitly.
