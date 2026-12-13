#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Re-encode every dataset's current manifest in today's manifest layout.

Why. A commit appends its new entries to the parent manifest's row groups
without decoding them (`append_manifest_entries`) - but only when the parent is
in the layout the encoder writes today. When the encoder gains a column
(`sums_hi`/`sums_lo`) or a column's leaf type changes, every older manifest
falls back to a whole decode and re-encode on its next commit, in whichever
service commits. For pypi_large or github_events that is gigabytes of memory in
a fleet worker. This script does that re-encode once per dataset, on a machine
sized for it (`SimpleDataset.migrate_manifest_schema`).

What it changes. One new snapshot per dataset that needs it: operation
`statistics-refresh`, same files, same rows, same statistics; columns the old
layout lacked read as "not computed". No data file is read. Triggers do not
fire. Datasets already in the current layout are skipped, so a re-run is a
no-op for everything finished - the run can be stopped and restarted.

Excluded. benchmarks:clickbench.hits is never touched - it is deliberately
unoptimized (ALWAYS_EXCLUDED). `--exclude` adds others.

Order. Datasets are migrated largest first (by `total-data-files` on their
current snapshot), so the ones that would choke the fleet are done before the
long tail.

Deploy order matters. Run this AFTER the new catalog is deployed to every
committing service: an older catalog appending to a migrated manifest would
find it in a layout IT does not write, and re-encode it back. Between the
deploy and this script reaching a dataset, that dataset's next commit does the
re-encode itself - so start with the big ones (`--dataset`) straight after the
deploy, or pause their writers for the window.

Usage:

    python scripts/migrate_manifest_schema.py                        # dry run, every workspace
    python scripts/migrate_manifest_schema.py --workspace public     # dry run, one workspace
    python scripts/migrate_manifest_schema.py --dataset public:pypi.large --apply
    python scripts/migrate_manifest_schema.py --apply                # everything, largest first

Needs GOOGLE_APPLICATION_CREDENTIALS, plus --project/--database/--bucket (or
GCP_PROJECT_ID / FIRESTORE_DATABASE / GCS_BUCKET).
"""

from __future__ import annotations

import argparse
import gc
import os
import resource
import sys
import time

AGENT = "scripts/migrate_manifest_schema"
RACE_ATTEMPTS = 5

# Never migrated, whatever the arguments: datasets kept as they are on purpose.
# benchmarks:clickbench.hits is the ClickBench table, deliberately left
# unoptimized - a new snapshot on it, even one over the same files, is a change
# to a benchmark fixture.
ALWAYS_EXCLUDED = frozenset({("benchmarks", "clickbench.hits")})


def _peak_rss_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # bytes on macOS, KiB on Linux
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024


def _clear_caches() -> None:
    """Drop every cached manifest: a run over hundreds of datasets must not keep
    each one's decoded manifest alive after it is done with it."""
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    try:
        from opteryx_catalog.catalog.manifest_arrow import clear_arrow_manifest_cache

        clear_arrow_manifest_cache()
    except ImportError:
        pass
    gc.collect()


def _datasets(client, catalogs, workspaces, only, excluded=ALWAYS_EXCLUDED):
    """(workspace, identifier, total_files) for every dataset in scope."""
    from opteryx_catalog.exceptions import WorkspaceNotFound

    found = []
    for workspace in workspaces:
        try:
            catalog = catalogs(workspace)
        except WorkspaceNotFound:
            # A top-level Firestore collection that is not a workspace (no
            # `$properties`): service data such as telemetry_ingest_keys.
            print(f"  - {workspace}: not a workspace, skipped")
            continue
        for collection in catalog.list_collections():
            for name in catalog.list_datasets(collection):
                identifier = f"{collection}.{name}"
                if only and (workspace, identifier) not in only:
                    continue
                if (workspace, identifier) in excluded:
                    print(f"  - {workspace}:{identifier}: excluded, skipped")
                    continue
                found.append((workspace, identifier))
    sized = []
    for workspace, identifier in found:
        try:
            dataset = catalogs(workspace).load_dataset(identifier)
            snap = dataset.snapshot(None)
        except Exception as exc:
            print(f"  ! {workspace}:{identifier}: cannot load ({exc})")
            continue
        if snap is None:
            continue
        total = int((getattr(snap, "summary", None) or {}).get("total-data-files") or 0)
        sized.append((workspace, identifier, total))
    sized.sort(key=lambda item: item[2], reverse=True)
    return sized


def _migrate_one(catalog, identifier, apply):
    """('current' | 'would-migrate' | the new snapshot id, manifest bytes or None)."""
    from opteryx_catalog.catalog.manifest import manifest_needs_migration
    from opteryx_catalog.exceptions import SnapshotRaceError

    for attempt in range(1, RACE_ATTEMPTS + 1):
        dataset = catalog.load_dataset(identifier)
        snap = dataset.snapshot(None)
        if snap is None or not getattr(snap, "manifest_list", None):
            return "current", None
        if not apply:
            with dataset.io.new_input(snap.manifest_list).open() as f:
                data = f.read()
            return ("would-migrate" if manifest_needs_migration(data) else "current"), len(data)
        try:
            snapshot_id = dataset.migrate_manifest_schema(agent=AGENT)
        except SnapshotRaceError:
            # Another writer committed first: nothing was published. Its commit
            # may itself have re-encoded the manifest; the reload will say.
            print(f"      lost a race to another commit (attempt {attempt}); reloading")
            continue
        return ("current" if snapshot_id is None else snapshot_id), None
    raise RuntimeError(f"{identifier}: lost {RACE_ATTEMPTS} races in a row; try it again later")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--project", default=os.environ.get("GCP_PROJECT_ID"))
    parser.add_argument("--database", default=os.environ.get("FIRESTORE_DATABASE"))
    parser.add_argument("--bucket", default=os.environ.get("GCS_BUCKET"))
    parser.add_argument("--workspace", action="append", help="limit to a workspace (repeatable)")
    parser.add_argument(
        "--dataset",
        action="append",
        metavar="WORKSPACE:COLLECTION.NAME",
        help="limit to a dataset (repeatable)",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        metavar="WORKSPACE:COLLECTION.NAME",
        help="never touch this dataset (repeatable; benchmarks:clickbench.hits always is)",
    )
    parser.add_argument("--apply", action="store_true", help="commit the migrations")
    args = parser.parse_args()

    if not (args.project and args.database and args.bucket):
        parser.error("--project/--database/--bucket (or their environment variables) required")

    from google.cloud import firestore

    from opteryx_catalog.opteryx_catalog import OpteryxCatalog

    client = firestore.Client(project=args.project, database=args.database)
    handles: dict = {}

    def catalogs(workspace):
        if workspace not in handles:
            handles[workspace] = OpteryxCatalog(
                workspace,
                firestore_project=args.project,
                firestore_database=args.database,
                gcs_bucket=args.bucket,
                firestore_client=client,
            )
        return handles[workspace]

    only = set()
    for spec in args.dataset or ():
        workspace, _, identifier = spec.partition(":")
        if not identifier:
            parser.error(f"--dataset {spec!r}: expected WORKSPACE:COLLECTION.NAME")
        only.add((workspace, identifier))
    excluded = set(ALWAYS_EXCLUDED)
    for spec in args.exclude or ():
        workspace, _, identifier = spec.partition(":")
        if not identifier:
            parser.error(f"--exclude {spec!r}: expected WORKSPACE:COLLECTION.NAME")
        excluded.add((workspace, identifier))
    workspaces = sorted(
        set(args.workspace or ()) | {workspace for workspace, _ in only}
        or {c.id for c in client.collections() if not c.id.startswith("$")}
    )

    print(f"listing datasets in {len(workspaces)} workspace(s)...")
    datasets = _datasets(client, catalogs, workspaces, only, excluded)
    print(f"{len(datasets)} dataset(s), largest first\n")

    tally = {"current": 0, "would-migrate": 0, "migrated": 0, "failed": 0}
    for workspace, identifier, total_files in datasets:
        started = time.monotonic()
        try:
            outcome, manifest_bytes = _migrate_one(catalogs(workspace), identifier, args.apply)
        except Exception as exc:
            tally["failed"] += 1
            print(f"  FAILED {workspace}:{identifier} ({total_files} files): {exc}")
            _clear_caches()
            continue
        elapsed = time.monotonic() - started
        if outcome in ("current", "would-migrate"):
            tally[outcome] += 1
            if outcome == "would-migrate":
                print(
                    f"  needs migration  {workspace}:{identifier}  ({total_files} files, "
                    f"manifest {manifest_bytes / 1e6:.1f} MB compressed)"
                )
        else:
            tally["migrated"] += 1
            print(
                f"  migrated         {workspace}:{identifier}  ({total_files} files) "
                f"snapshot {outcome}, {elapsed:.1f}s, peak rss {_peak_rss_mb():.0f} MB"
            )
        _clear_caches()

    print(
        f"\n{tally['current']} current, {tally['would-migrate']} need migration, "
        f"{tally['migrated']} migrated, {tally['failed']} failed"
    )
    if not args.apply and tally["would-migrate"]:
        print("DRY RUN - nothing written. Re-run with --apply.")
    return 1 if tally["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
