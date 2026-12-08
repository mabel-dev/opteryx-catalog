"""`add_dataset_columns`: ALTER TABLE ... ADD COLUMN as a SCHEMA UPDATE (architect,
2026-12-07).

A new schema, published by a snapshot over the SAME manifest - no data file and no
manifest written. The field-id counter advances (a schema-only commit carries the
stored counter, so it must be written before), a lost pointer race is retried on
the new head, and a moved schema is not.

Firestore is stood in for by the doubles `test_embedding_column.py` uses.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))

import pytest
from test_embedding_column import _SEED
from test_embedding_column import _catalog
from test_embedding_column import _loaded
from test_embedding_column import _Store

from opteryx_catalog.exceptions import SnapshotRaceError


def _add(catalog, *columns):
    return catalog.add_dataset_columns(
        "coll.tbl", [{"name": n, "type": t} for n, t in columns], author="alice"
    )


def test_add_publishes_a_schema_snapshot_over_the_same_manifest():
    catalog, dataset_ref, schemas = _catalog(with_snapshot=True)
    store = catalog.loaded.catalog

    sid = _add(catalog, ("flag", "BOOLEAN"), ("note", "VARCHAR"))

    [snap] = store.snapshots
    [saved] = store.saved
    assert saved["current-schema-id"] == sid
    assert saved["current-snapshot-id"] == snap.snapshot_id
    assert saved["expected"] == 1
    assert snap.manifest_list == _SEED.manifest_list
    assert snap.schema_id == sid
    assert snap.operation_type == "schema"
    assert snap.summary["added-data-files"] == 0
    assert snap.summary["total-records"] == 10

    columns = schemas.document(sid).get().to_dict()["columns"]
    assert [(c["id"], c["name"], c["type"]) for c in columns] == [
        (1, "id", "INT64"),
        (2, "body", "VARCHAR"),
        (3, "flag", "BOOLEAN"),
        (4, "note", "VARCHAR"),
    ]
    # F0: the counter is advanced past the ids handed out, by its own update - the
    # commit carries the STORED counter and never writes one.
    assert dataset_ref.updated == {"next-field-id": 5}
    assert dataset_ref.get().to_dict()["current-schema-id"] == "sc1"  # pointer moved only by the commit


def test_a_second_add_never_reuses_the_first_ones_field_id():
    catalog, dataset_ref, schemas = _catalog(with_snapshot=True)
    first = _add(catalog, ("flag", "BOOLEAN"))
    # What the commit published, as the next load would see it.
    dataset_ref._doc._data["current-schema-id"] = first
    catalog.loaded = _loaded(True, schema_id=first)

    second = _add(catalog, ("note", "VARCHAR"))

    ids = [c["id"] for c in schemas.document(second).get().to_dict()["columns"]]
    assert ids == [1, 2, 3, 4]


def test_add_on_a_dataset_with_no_snapshot_moves_the_pointer_by_update():
    catalog, dataset_ref, schemas = _catalog()

    sid = _add(catalog, ("flag", "BOOLEAN"))

    assert dataset_ref.updated == {"current-schema-id": sid, "next-field-id": 4}
    assert catalog.loaded.catalog.snapshots == []


def test_add_refuses_a_name_already_in_the_schema():
    catalog, dataset_ref, _ = _catalog(with_snapshot=True)

    with pytest.raises(ValueError, match="already has a column called 'body'"):
        _add(catalog, ("body", "VARCHAR"))
    assert dataset_ref.updated is None


def test_add_retries_a_lost_pointer_race_on_the_new_head():
    catalog, _, _ = _catalog(with_snapshot=True)
    store = _Store()
    races = [True]
    original = store.save_dataset_metadata

    def save(identifier, metadata, **kwargs):
        if races:
            races.pop()
            raise SnapshotRaceError("an append landed first")
        original(identifier, metadata, **kwargs)

    store.save_dataset_metadata = save

    def fresh(identifier):
        dataset = _loaded(True)
        dataset.catalog = store
        return dataset

    catalog.load_dataset = fresh

    sid = _add(catalog, ("flag", "BOOLEAN"))

    assert [s["current-schema-id"] for s in store.saved] == [sid]


def test_add_does_not_retry_over_a_moved_schema():
    catalog, _, _ = _catalog(with_snapshot=True, loaded_schema_id="someone-elses")

    with pytest.raises(SnapshotRaceError, match="schema moved"):
        _add(catalog, ("flag", "BOOLEAN"))
    assert catalog.loaded.catalog.saved == []


def test_add_gives_up_after_three_lost_races():
    catalog, _, _ = _catalog(with_snapshot=True)
    store = _Store()

    def save(identifier, metadata, **kwargs):
        raise SnapshotRaceError("always beaten")

    store.save_dataset_metadata = save

    def fresh(identifier):
        dataset = _loaded(True)
        dataset.catalog = store
        return dataset

    catalog.load_dataset = fresh

    with pytest.raises(SnapshotRaceError, match="always beaten"):
        _add(catalog, ("flag", "BOOLEAN"))
