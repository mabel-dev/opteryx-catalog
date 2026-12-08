"""`compaction_commit` commits over appends that landed while it ran, and only those.

A compaction is planned against one snapshot and commits seconds or minutes later. On a
streaming table an append lands in that window on most passes, and refusing any moved head
meant the table was almost never compacted (opteryx.fleet.metrics, 2026-12-08). Now a moved
head is committed over when every commit since the baseline added rows or changed none -
the same list an append rebases over - and refused otherwise. A lost pointer swap is
rebuilt on the new head once. The retired files must still be in the current manifest and
the row count must balance against it either way.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

import pytest
from test_add_files_rebase import _dataset_with_one_file
from test_add_files_rebase import _land
from test_add_files_summary import _make_parquet_file

from opteryx_catalog.exceptions import CompactionInvariantError
from opteryx_catalog.exceptions import SnapshotRaceError

F1 = "mem://data/f1.parquet"
F2 = "mem://data/f2.parquet"
OUT = "mem://data/compacted.parquet"


def _setup():
    """A dataset holding f1 (two rows), the snapshot a pass planned against, and that
    pass's output: f1's two rows rewritten."""
    ds, catalog, mapping = _dataset_with_one_file()
    baseline = catalog.stored.current_snapshot_id
    _make_parquet_file(mapping, OUT, [(1, 10), (2, 20)])
    return catalog, mapping, baseline


def _compact(catalog, baseline):
    ds = catalog.load_dataset(catalog.stored.dataset_identifier)
    return ds.compaction_commit(
        files=[OUT], retired_files=[F1], author="federator", baseline_snapshot_id=baseline
    )


def _head(catalog):
    return catalog.snapshots[catalog.stored.current_snapshot_id]


def _head_files(catalog):
    ds = catalog.load_dataset(catalog.stored.dataset_identifier)
    return {e["file_path"] for e in ds._parent_manifest_entries(_head(catalog))}


def test_an_unmoved_head_commits_as_before():
    catalog, _, baseline = _setup()

    _compact(catalog, baseline)

    head = _head(catalog)
    assert head.operation_type == "compact"
    assert head.parent_snapshot_id == baseline
    assert _head_files(catalog) == {OUT}


def test_a_real_append_in_the_window_is_carried_forward():
    catalog, _, baseline = _setup()
    catalog.load_dataset(catalog.stored.dataset_identifier).add_files([F2], author="upload")
    appended = catalog.stored.current_snapshot_id

    _compact(catalog, baseline)

    head = _head(catalog)
    assert head.operation_type == "compact"
    assert head.parent_snapshot_id == appended
    assert _head_files(catalog) == {OUT, F2}
    assert head.summary["total-records"] == 5
    assert head.summary["deleted-data-files"] == 1


@pytest.mark.parametrize("operation", ["append", "add-files", "compact", "statistics-refresh"])
def test_a_head_moved_by_a_commit_that_adds_or_changes_no_rows_is_committed_over(operation):
    catalog, _, baseline = _setup()
    _land(operation)(catalog)
    _land("append")(catalog)

    _compact(catalog, baseline)

    assert _head(catalog).operation_type == "compact"
    assert _head(catalog).parent_snapshot_id == baseline + 2


@pytest.mark.parametrize(
    "operation",
    ["overwrite", "truncate", "truncate-and-add-files", "delete", "merge", "something-new"],
)
def test_a_head_moved_by_anything_that_may_remove_rows_is_refused(operation):
    catalog, _, baseline = _setup()
    _land("append")(catalog)
    _land(operation)(catalog)

    with pytest.raises(CompactionInvariantError, match="dataset changed during compaction"):
        _compact(catalog, baseline)

    assert _head(catalog).operation_type == operation


def test_a_compaction_in_between_that_took_a_retired_file_is_refused():
    catalog, mapping, baseline = _setup()
    other = "mem://data/other.parquet"
    _make_parquet_file(mapping, other, [(1, 10), (2, 20)])
    catalog.load_dataset(catalog.stored.dataset_identifier).compaction_commit(
        files=[other], retired_files=[F1], author="federator"
    )

    with pytest.raises(CompactionInvariantError, match="not in the current manifest"):
        _compact(catalog, baseline)

    assert _head_files(catalog) == {other}


def test_a_schema_that_moved_other_than_by_adding_columns_is_refused():
    catalog, _, baseline = _setup()
    _land("schema")(catalog)
    catalog.stored.current_schema_id = "a-schema-that-is-not-an-extension"

    with pytest.raises(CompactionInvariantError, match="dataset changed during compaction"):
        _compact(catalog, baseline)


def test_a_lost_pointer_swap_is_rebuilt_once_on_the_new_head():
    catalog, mapping, baseline = _setup()
    # The interloper also takes the output away: a rebuild that read it again would fail.
    catalog.interlopers = [lambda c: (_land("append")(c), mapping.pop(OUT))]

    _compact(catalog, baseline)

    head = _head(catalog)
    assert head.operation_type == "compact"
    assert catalog.snapshots[head.parent_snapshot_id].operation_type == "append"
    assert _head_files(catalog) == {OUT}


def test_a_second_lost_pointer_swap_is_raised():
    catalog, _, baseline = _setup()
    catalog.interlopers = [_land("append"), _land("append")]

    with pytest.raises(SnapshotRaceError):
        _compact(catalog, baseline)


def test_a_lost_pointer_swap_to_a_delete_is_refused_not_rebuilt():
    catalog, _, baseline = _setup()
    catalog.interlopers = [_land("delete")]

    with pytest.raises(CompactionInvariantError, match="dataset changed during compaction"):
        _compact(catalog, baseline)

    assert _head(catalog).operation_type == "delete"
