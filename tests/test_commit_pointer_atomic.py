"""The conditional pointer write is ONE transaction: check, compare and write together.

`save_dataset_metadata(expected_current_snapshot_id=...)` used to check the pointer in its
own transaction and then `set()` the document outside any transaction, so two writers built
on the same parent could both pass the check and the later write silently replaced the
earlier commit. The write is now staged on the same transaction as the read, so Firestore's
optimistic concurrency covers both.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

import pytest
import test_rollback as fake
from test_rollback import IDENTIFIER
from test_rollback import _catalog
from test_rollback import _dataset
from test_rollback import _stored

from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.exceptions import SnapshotRaceError


class _AtomicTransaction(fake._Transaction):
    """The rollback fake plus `set`. Staged writes land at commit by storing the document
    directly — never through the reference's own `set()`, which the tests forbid."""

    def set(self, ref, data, merge=False):
        self.writes.append((ref, ("set", data)))

    def _commit(self):
        for ref, data in self.writes:
            if type(data) is tuple:
                ref._data = dict(data[1])
                ref._exists = True
            else:
                ref.update(data)
        self.committed = True
        return []


def _atomic_catalog():
    catalog = _catalog()
    catalog.firestore_client.transaction = lambda: _AtomicTransaction()
    return catalog


def _metadata(head):
    meta = DatasetMetadata(dataset_identifier=IDENTIFIER, location="mem://ws/reports/monthly")
    meta.current_snapshot_id = head
    return meta


def _forbid_direct_set(catalog):
    """A conditional commit must not write the dataset document outside its transaction."""
    coll, name = IDENTIFIER.split(".", 1)

    def set_outside_transaction(data, merge=False):
        raise AssertionError("conditional commit wrote outside its transaction")

    catalog._dataset_doc_ref(coll, name).set = set_outside_transaction


def test_unmoved_pointer_commits_through_the_transaction():
    catalog = _atomic_catalog()
    _dataset(catalog, head=100)
    _forbid_direct_set(catalog)
    catalog.save_dataset_metadata(IDENTIFIER, _metadata(200), expected_current_snapshot_id=100)
    assert _stored(catalog)["current-snapshot-id"] == 200


def test_moved_pointer_writes_nothing():
    catalog = _atomic_catalog()
    _dataset(catalog, head=150)  # another writer already moved it
    before = _stored(catalog)
    _forbid_direct_set(catalog)
    with pytest.raises(SnapshotRaceError, match="moved while this commit was being built"):
        catalog.save_dataset_metadata(IDENTIFIER, _metadata(200), expected_current_snapshot_id=100)
    assert _stored(catalog) == before


def test_unconditional_save_still_writes_directly():
    """No expectation (an annotation, a description) is not a commit: plain set, no read."""
    catalog = _atomic_catalog()
    _dataset(catalog, head=100)
    catalog.save_dataset_metadata(IDENTIFIER, _metadata(100))
    assert _stored(catalog)["current-snapshot-id"] == 100


def _metadata_with_head(head_id, parent_id, manifest):
    from opteryx_catalog.catalog.metadata import Snapshot

    meta = _metadata(head_id)
    meta.snapshots = [
        Snapshot(
            snapshot_id=head_id,
            timestamp_ms=head_id,
            author="writer",
            sequence_number=2,
            operation_type="add-files",
            parent_snapshot_id=parent_id,
            manifest_list=manifest,
        )
    ]
    return meta


def _snapshot_doc(catalog, snapshot_id):
    coll, name = IDENTIFIER.split(".", 1)
    ref = catalog._snapshots_collection(coll, name).document(str(snapshot_id))
    return ref.get().to_dict() if ref._exists else None


def test_the_head_snapshot_document_is_written_inside_the_transaction():
    """The pointer and the document it names land together, never one without the other."""
    catalog = _atomic_catalog()
    _dataset(catalog, head=100)
    coll, name = IDENTIFIER.split(".", 1)

    def set_outside_transaction(data, merge=False):
        raise AssertionError("head snapshot document written outside the transaction")

    catalog._snapshots_collection(coll, name).document("200").set = set_outside_transaction
    meta = _metadata_with_head(200, 100, "mem://manifest-200-a.parquet")
    with pytest.raises(AssertionError, match="outside the transaction"):
        # The post-transaction upsert of every snapshot still runs after the commit, which
        # is how we know the transaction got there first: it already holds the document.
        catalog.save_dataset_metadata(IDENTIFIER, meta, expected_current_snapshot_id=100)
    assert _stored(catalog)["current-snapshot-id"] == 200
    assert _snapshot_doc(catalog, 200)["manifest"] == "mem://manifest-200-a.parquet"


def test_a_snapshot_id_another_writer_already_claimed_is_refused():
    """Two writers on one head in the same millisecond draw the same id. The pointer swap is
    not enough on its own: the id's document must not be replaced by a second writer."""
    catalog = _atomic_catalog()
    _dataset(catalog, head=100)
    fake._snapshot(catalog, 200, manifest="mem://manifest-200-winner.parquet")
    before = _stored(catalog)

    with pytest.raises(SnapshotRaceError, match="already taken"):
        catalog.save_dataset_metadata(
            IDENTIFIER,
            _metadata_with_head(200, 100, "mem://manifest-200-loser.parquet"),
            expected_current_snapshot_id=100,
        )

    assert _stored(catalog) == before
    assert _snapshot_doc(catalog, 200)["manifest"] == "mem://manifest-200-winner.parquet"
