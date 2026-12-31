#!/usr/bin/env python3
"""Register locally generated sample bundles as datasets in the `samples` workspace.

docs/design/FORKS_DESIGN.md S9. This is the step that makes the bundles CATALOG
DATASETS, which is what `CREATE TABLE ... CLONE` needs: a fork borrows its
upstream's manifest, so the upstream has to have one.

STORED LIKE EVERY OTHER WORKSPACE. Each file is uploaded into its dataset's own
location, in the workspace data bucket, so the commit passes the same foreign-path
check (`catalog/ownership.py`) as anyone's.

STATISTICS ARE BUILT HERE, FROM THE LOCAL BYTES, before upload. Nothing is read
back from storage, and every fork of every sample afterwards is a manifest write.
The script goes smallest first and is resumable: a table that already has data is
skipped, and one an interrupted run left empty is completed.

The files are `<source>/sf<label>/<table>/part-*.parquet`, the layout
`generate_tpch_samples.py --keep` leaves in its work directory.

Usage:
    python scripts/stage_sample_workspace.py --source /tmp/tpch_staging --dry-run
    python scripts/stage_sample_workspace.py --source /tmp/tpch_staging --scale 001 01
    python scripts/stage_sample_workspace.py --source /tmp/tpch_staging   # every scale
"""

from __future__ import annotations

import argparse
import os
import secrets
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(1, os.path.join(os.path.dirname(__file__), "../../opteryx-core"))

WORKSPACE = "samples"

TABLES = (
    "region",
    "nation",
    "supplier",
    "customer",
    "part",
    "partsupp",
    "orders",
    "lineitem",
)

# Scale-factor labels, smallest first. The label is what appears in the
# path and in the collection name; `sf001` is scale factor 0.01.
SCALES = ("001", "01", "1", "5", "10", "100")

AUTHOR = "xb500"  # a platform identity - the only principal that may write here


def collection_for(label: str) -> str:
    return f"tpch_sf{label}"


def _catalog():
    from opteryx_catalog import OpteryxCatalog

    return OpteryxCatalog(
        workspace=WORKSPACE,
        firestore_project=os.environ.get("GCP_PROJECT_ID"),
        firestore_database=os.environ.get("FIRESTORE_DATABASE"),
        gcs_bucket=os.environ.get("GCS_BUCKET"),
    )


def _schema_from(data: bytes, table: str):
    """The relation schema of a parquet file, in the platform's type vocabulary."""
    from opteryx.connectors._rugo_schema import rugo_to_relation_schema
    from rugo.parquet import read_metadata_from_memoryview

    return rugo_to_relation_schema(
        read_metadata_from_memoryview(memoryview(data)), schema_name=table
    )


def ensure_workspace(catalog, dry_run: bool) -> None:
    """Turn the reserved name into a real workspace, with the right posture.

    `egress_protection` OFF, because a fork out of `samples` into somebody's
    own workspace is the entire point and the guard would refuse every one of
    them. `listed` OFF, because five scale factors is forty datasets that would
    otherwise sit in the catalog tree of every account on the platform forever
    to be forked once - see LISTED_PROPERTY. Neither changes who may READ it:
    that is opteryx-access's implicit `reader` on `samples.*`, and nothing
    here can grant or revoke it.
    """
    properties = {
        "egress_protection": False,
        "listed": False,
        "owner": None,
        "billing-account-id": "opteryx",  # the platform's own account, as `public` has
        # `timestamp-ms` is NOT set here: it is a reserved lifecycle field that
        # `set_workspace_properties` refuses, and rightly - it is written by the
        # methods that own a workspace's lifecycle, not by a settings write.
        #
        # The reservation marker goes: the name is no longer merely held.
        "reserved": None,
        "status": None,
        "reserved_at": None,
    }
    print(f"workspace {WORKSPACE}: egress_protection=OFF listed=OFF")
    if dry_run:
        return
    catalog.set_workspace_properties(properties, author=AUTHOR)


def stage_table(catalog, source: Path, label: str, table: str, dry_run: bool) -> str:
    """Upload and register one table at one scale factor. Returns a one-word outcome."""
    from opteryx_catalog.catalog.manifest import build_parquet_manifest_entry_from_bytes
    from opteryx_catalog.exceptions import DatasetNotFound

    identifier = f"{collection_for(label)}.{table}"

    # `load_dataset` RAISES for an unknown name rather than returning None.
    try:
        dataset = catalog.load_dataset(identifier)
    except DatasetNotFound:
        dataset = None
    if dataset is not None and dataset.snapshot() is not None:
        return "exists"

    files = sorted((source / f"sf{label}" / table).glob("*.parquet"))
    if not files:
        return "missing"
    if dry_run:
        return f"would-register({len(files)})"

    if dataset is None:
        schema = _schema_from(files[0].read_bytes(), table)
        dataset = catalog.create_dataset(identifier, schema, author=AUTHOR)

    entries = []
    for file in files:
        data = file.read_bytes()
        # The suffix keeps a re-run from overwriting what an interrupted one uploaded.
        path = f"{dataset.metadata.location}/data/{file.stem}-{secrets.token_hex(6)}.parquet"
        entry = build_parquet_manifest_entry_from_bytes(
            data, path, len(data), field_id_by_name=dataset.field_id_by_name()
        )
        out = dataset.io.new_output(path).create()
        out.write(data)
        out.close()
        entries.append(entry.to_dict())

    dataset.add_files(
        entries=entries,
        author=AUTHOR,
        commit_message=f"stage TPC-H sf{label} {table}",
        # Read no catalog relation: these bytes were generated, not queried.
        read_sources=[],
    )
    return f"registered({len(files)})"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="Directory holding sf<label>/")
    parser.add_argument("--scale", nargs="*", default=list(SCALES), choices=list(SCALES))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    catalog = _catalog()
    ensure_workspace(catalog, args.dry_run)

    failures = 0
    for label in sorted(args.scale, key=lambda x: SCALES.index(x)):
        collection = collection_for(label)
        print(f"\n{WORKSPACE}.{collection}")
        for table in TABLES:
            started = time.monotonic()
            try:
                outcome = stage_table(catalog, args.source, label, table, args.dry_run)
            except Exception as exc:
                failures += 1
                print(f"  {table:<10} FAILED  {type(exc).__name__}: {exc}")
                continue
            print(f"  {table:<10} {outcome:<18} {time.monotonic() - started:6.1f}s")

    print("\nfailures:", failures)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
