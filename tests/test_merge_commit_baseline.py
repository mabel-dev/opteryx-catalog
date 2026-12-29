"""`merge_commit` refuses when the head moved, since the statement read it, by a commit that
may have changed or removed rows. It commits over one that only added rows or changed none.

Before this, the loser of UPDATE vs UPDATE, and of two MERGEs inserting the same new row,
left the row in the table twice (2026-12-29).
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

import pytest
from test_add_files_rebase import _land
from test_compaction_commit_rebase import F1
from test_compaction_commit_rebase import F2
from test_compaction_commit_rebase import OUT
from test_compaction_commit_rebase import _head
from test_compaction_commit_rebase import _head_files
from test_compaction_commit_rebase import _setup

from opteryx_catalog.exceptions import SnapshotRaceError


def _merge(catalog, baseline, files=(F2,), positions=None, **kwargs):
    ds = catalog.load_dataset(catalog.stored.dataset_identifier)
    return ds.merge_commit(
        list(files), positions, author="a", baseline_snapshot_id=baseline, **kwargs
    )


def test_an_unmoved_head_commits():
    catalog, _, baseline = _setup()
    _merge(catalog, baseline, positions={F1: [0]})
    assert _head(catalog).parent_snapshot_id == baseline


@pytest.mark.parametrize("operation", ["append", "add-files", "compact", "statistics-refresh"])
def test_a_commit_that_adds_or_changes_no_rows_is_committed_over(operation):
    catalog, _, baseline = _setup()
    _land(operation)(catalog)
    _merge(catalog, baseline, positions={F1: [0]})
    assert _head(catalog).operation_type == "merge"
    assert _head_files(catalog) == {F1, F2}


@pytest.mark.parametrize("statement", ["merge", "update", "delete"])
@pytest.mark.parametrize(
    "operation", ["merge", "update", "delete", "overwrite", "truncate", "something-new"]
)
def test_a_commit_that_may_change_rows_is_refused(statement, operation):
    """Even followed by a harmless one, and even when no position is named."""
    catalog, _, baseline = _setup()
    _land(operation)(catalog)
    _land("append")(catalog)
    head = _head(catalog)
    with pytest.raises(SnapshotRaceError, match=f"during this {statement}"):
        _merge(catalog, baseline, operation=statement)
    assert _head(catalog) is head


def test_a_compaction_that_took_a_file_the_statement_read_is_refused():
    catalog, _, baseline = _setup()
    catalog.load_dataset(catalog.stored.dataset_identifier).compaction_commit(
        files=[OUT], retired_files=[F1], author="federator"
    )
    with pytest.raises(SnapshotRaceError, match="removed file"):
        _merge(catalog, baseline, positions={F1: [0]})
    assert _head_files(catalog) == {OUT}


def test_a_schema_that_moved_other_than_by_adding_columns_is_refused():
    catalog, _, baseline = _setup()
    _land("schema")(catalog)
    catalog.stored.current_schema_id = "a-schema-that-is-not-an-extension"
    with pytest.raises(SnapshotRaceError):
        _merge(catalog, baseline)


def test_a_first_commit_since_the_read_is_refused():
    """None is a baseline ("there was no snapshot"), not an absent one."""
    catalog, _, _ = _setup()
    with pytest.raises(SnapshotRaceError):
        _merge(catalog, None)
