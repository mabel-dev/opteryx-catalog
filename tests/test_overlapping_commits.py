"""Two commits to one dataset that overlap must both survive - including in the same millisecond.

The pointer write was already a compare-and-swap (`SnapshotRaceError`) and `add_files` already
rebased over an append, but every commit path wrote its snapshot DOCUMENT before the swap. Two
writers that built on the same head in the same millisecond allocate the same snapshot id
(`max(now_ms, head + 1)`), so the loser's early `save_snapshot` overwrote the winner's document:
the pointer still named the winner's id, but the document behind it now held the loser's
manifest - the parent's files plus the loser's, never the winner's. The loser then rebased onto
that overwritten document and committed, so the winner's files left the dataset for good, and
both writers reported success. (Found 2026-12-07 from upload.opteryx's telemetry ingest, where
every fleet node commits to one metrics dataset every 300 s.)

A commit now writes nothing until its swap has won, and the swap itself writes the head
snapshot document and refuses an id that is already taken.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

import pytest
from test_add_files_rebase import _dataset_with_one_file
from test_add_files_summary import _make_parquet_file

from opteryx_catalog.catalog import dataset as dataset_module
from opteryx_catalog.catalog.manifest import read_manifest_rows
from opteryx_catalog.exceptions import SnapshotRaceError


def _files_at_head(catalog, mapping):
    head = catalog.snapshots[catalog.stored.current_snapshot_id]
    return sorted(r["file_path"] for r in read_manifest_rows(mapping[head.manifest_list]))


@pytest.fixture
def frozen_clock(monkeypatch):
    """Both writers allocate their snapshot id in the same millisecond."""
    monkeypatch.setattr(dataset_module.time, "time", lambda: 1_700_000_000.0)


def test_two_overlapping_add_files_both_survive(frozen_clock):
    _, catalog, mapping = _dataset_with_one_file()
    _make_parquet_file(mapping, "mem://data/f3.parquet", [(6, 60)])

    # Two writers read the same head before either commits.
    first = catalog.load_dataset("tests_temp.add_files_rebase")
    second = catalog.load_dataset("tests_temp.add_files_rebase")

    first.add_files(["mem://data/f2.parquet"], author="node-a")
    second.add_files(["mem://data/f3.parquet"], author="node-b")

    assert _files_at_head(catalog, mapping) == [
        "mem://data/f1.parquet",
        "mem://data/f2.parquet",
        "mem://data/f3.parquet",
    ]
    head = catalog.snapshots[catalog.stored.current_snapshot_id]
    assert head.summary["total-records"] == 6
    # The winner's snapshot is still the winner's, and is the rebased commit's parent.
    winner = catalog.snapshots[head.parent_snapshot_id]
    assert winner.author == "node-a"
    assert head.snapshot_id != winner.snapshot_id


def test_a_lost_race_writes_no_snapshot_document(frozen_clock):
    """The loser of the swap must leave the store as the winner left it."""
    _, catalog, mapping = _dataset_with_one_file()
    _make_parquet_file(mapping, "mem://data/f3.parquet", [(6, 60)])
    first = catalog.load_dataset("tests_temp.add_files_rebase")
    second = catalog.load_dataset("tests_temp.add_files_rebase")
    first.add_files(["mem://data/f2.parquet"], author="node-a")
    before = dict(catalog.snapshots)

    second.metadata.current_schema_id = "not-what-is-stored"  # rebase refused: the race stands
    with pytest.raises(SnapshotRaceError):
        second.add_files(["mem://data/f3.parquet"], author="node-b")

    assert catalog.snapshots == before


def test_overlapping_truncate_is_a_conflict_not_a_silent_fork(frozen_clock):
    """`truncate(commit_truncation=True)` used to write the pointer unconditionally: a commit
    that landed after the truncate read the head dropped out of the dataset's ancestry."""
    _, catalog, _ = _dataset_with_one_file()
    truncating = catalog.load_dataset("tests_temp.add_files_rebase")
    appending = catalog.load_dataset("tests_temp.add_files_rebase")
    appending.add_files(["mem://data/f2.parquet"], author="node-a")
    landed = catalog.stored.current_snapshot_id

    with pytest.raises(SnapshotRaceError):
        truncating.truncate(author="tester", commit_truncation=True)

    assert catalog.stored.current_snapshot_id == landed
