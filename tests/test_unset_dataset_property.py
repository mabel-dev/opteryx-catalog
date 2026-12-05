"""`unset_dataset_property` removes one key of a dataset's properties map.

It is a field-level DELETE_FIELD on `properties.<name>`, never a whole-document
write. The key must be ABSENT afterwards, not null, because readers distinguish
"not set" from "set to nothing". A commit that loaded the dataset before the
unset must not bring the key back: commits carry the stored properties rather
than writing their loaded copy.
"""

from __future__ import annotations

import json
import types

import pytest
from google.cloud import firestore

from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.exceptions import DatasetNotFound
from opteryx_catalog.opteryx_catalog import OpteryxCatalog


class _Doc:
    def __init__(self, data=None, exists=True):
        self.exists = exists
        self._data = data or {}

    def to_dict(self):
        return self._data


class _DocRef:
    def __init__(self, data=None, exists=True):
        self._doc = _Doc(data, exists)
        self._subcollections = {}
        self.sets = 0

    def get(self, transaction=None):
        return self._doc

    def set(self, data):
        self.sets += 1
        self._doc = _Doc(dict(data), exists=True)

    def update(self, data):
        # Dotted keys are field PATHS, and DELETE_FIELD removes the field - as
        # Firestore applies them.
        stored = dict(self._doc._data)
        for key, value in data.items():
            if "." in key:
                parent, child = key.split(".", 1)
                inner = dict(stored.get(parent) or {})
                if value is firestore.DELETE_FIELD:
                    inner.pop(child, None)
                else:
                    inner[child] = value
                stored[parent] = inner
            elif value is firestore.DELETE_FIELD:
                stored.pop(key, None)
            else:
                stored[key] = value
        self._doc._data = stored

    def collection(self, name):
        if name not in self._subcollections:
            self._subcollections[name] = _Collection()
        return self._subcollections[name]


class _Collection:
    def __init__(self):
        self._docs = {}

    def document(self, doc_id):
        if doc_id not in self._docs:
            self._docs[doc_id] = _DocRef(exists=False)
        return self._docs[doc_id]

    def stream(self):
        return [r.get() for r in self._docs.values() if r.get().exists]


class _Transaction:
    """Enough of a Firestore transaction for `@firestore.transactional`."""

    _read_only = False
    _max_attempts = 1
    _id = b"fake-txn"

    def __init__(self):
        self.writes = []

    def _clean_up(self):
        self.writes = []

    def _begin(self, retry_id=None):
        return None

    def _rollback(self):
        self.writes = []

    def set(self, ref, data, merge=False):
        self.writes.append((ref, "set", data))

    def update(self, ref, data):
        self.writes.append((ref, "update", data))

    def _commit(self):
        for ref, kind, data in self.writes:
            getattr(ref, kind)(data)
        return []


_PURPOSE = {"type": "vector_index", "describes": "body"}


def _catalog(document=None, exists=True, columns=None):
    dataset_ref = _DocRef(data=document, exists=exists)
    if columns is not None:
        dataset_ref.collection("schemas").document("sc1").set({"columns": columns})
        dataset_ref.sets = 0
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace = "ws"
    catalog._dataset_doc_ref = lambda c, n: dataset_ref
    catalog.firestore_client = types.SimpleNamespace(transaction=_Transaction)
    catalog._snapshots_collection = lambda c, n: _Collection()
    return catalog, dataset_ref


def _properties(dataset_ref):
    return dataset_ref.get().to_dict()["properties"]


def test_removes_the_key_and_leaves_the_others(capsys):
    catalog, dataset_ref = _catalog({"properties": {"search_column": "body", "other": "kept"}})

    assert catalog.unset_dataset_property("coll.tbl", "search_column", author="alice") is True

    # Absent, not null - and nothing else in the map moved.
    assert _properties(dataset_ref) == {"other": "kept"}
    assert "search_column" not in _properties(dataset_ref)
    assert dataset_ref.sets == 0


def test_emits_audit_record(capsys):
    catalog, _ = _catalog({"properties": {"search_column": "body"}})

    catalog.unset_dataset_property(("coll", "tbl"), "search_column", author="alice")

    record = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert record["action"] == "unset_property"
    assert record["collection"] == "coll"
    assert record["resource"] == "tbl"
    assert record["author"] == "alice"
    assert record["detail"] == {"property": "search_column"}


def test_unsetting_a_key_that_is_not_set_is_a_no_op(capsys):
    catalog, dataset_ref = _catalog({"properties": {"other": "kept"}})

    assert catalog.unset_dataset_property("coll.tbl", "search_column", author="alice") is False

    assert _properties(dataset_ref) == {"other": "kept"}
    # Nothing changed, so nothing is audited.
    assert capsys.readouterr().out == ""


def test_a_commit_loaded_before_the_unset_does_not_bring_the_key_back():
    catalog, dataset_ref = _catalog(
        {"current-snapshot-id": 1, "properties": {"search_column": "body", "other": "kept"}}
    )
    # A writer loads the dataset while the key is still set...
    loaded = DatasetMetadata(
        dataset_identifier="coll.tbl",
        location="mem://ws/tbl",
        schema=None,
        properties={"search_column": "body", "other": "kept"},
    )
    loaded.current_snapshot_id = 2

    # ...the key is unset...
    catalog.unset_dataset_property("coll.tbl", "search_column", author="alice")
    # ...and then the writer commits its stale copy.
    catalog.save_dataset_metadata("coll.tbl", loaded, expected_current_snapshot_id=1)

    assert dataset_ref.get().to_dict()["current-snapshot-id"] == 2
    assert _properties(dataset_ref) == {"other": "kept"}


@pytest.mark.parametrize("name", ["embedding_column", "embedding_identity"])
def test_an_embedding_property_is_refused_while_the_embedding_column_exists(name, capsys):
    properties = {"embedding_column": "body", "embedding_identity": "e@1"}
    catalog, dataset_ref = _catalog(
        {"current-schema-id": "sc1", "properties": dict(properties)},
        columns=[
            {"id": 1, "name": "body", "type": "VARCHAR"},
            {"id": 2, "name": "body_embedding", "type": "VECTOR(384)", "purpose": _PURPOSE},
        ],
    )

    with pytest.raises(ValueError, match="drop_embedding_column removes the column"):
        catalog.unset_dataset_property("coll.tbl", name, author="alice")

    assert _properties(dataset_ref) == properties
    assert capsys.readouterr().out == ""


def test_an_embedding_property_with_no_embedding_column_can_be_unset():
    """A leftover property describing no column is just a property."""
    catalog, dataset_ref = _catalog(
        {"current-schema-id": "sc1", "properties": {"embedding_identity": "e@1"}},
        columns=[{"id": 1, "name": "body", "type": "VARCHAR"}],
    )

    assert catalog.unset_dataset_property("coll.tbl", "embedding_identity") is True
    assert _properties(dataset_ref) == {}


def test_missing_dataset_is_refused(capsys):
    catalog, _ = _catalog(exists=False)

    with pytest.raises(DatasetNotFound):
        catalog.unset_dataset_property("coll.tbl", "search_column")
    assert capsys.readouterr().out == ""
