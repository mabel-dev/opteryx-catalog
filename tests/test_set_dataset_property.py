"""set_dataset_property writes one key of the dataset's properties map and audits it."""

from __future__ import annotations

import json

import pytest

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
        self.updated = None

    def get(self):
        return self._doc

    def update(self, data):
        self.updated = data


def _catalog(exists=True):
    dataset_ref = _DocRef(data={"properties": {"other": "kept"}}, exists=exists)
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace = "ws"
    catalog._dataset_doc_ref = lambda c, n: dataset_ref
    return catalog, dataset_ref


def test_writes_only_the_named_key(capsys):
    catalog, dataset_ref = _catalog()

    catalog.set_dataset_property("coll.tbl", "search_column", "body", author="alice")

    # A dotted field path: Firestore updates that one map entry and leaves `other` alone.
    assert dataset_ref.updated == {"properties.search_column": "body"}


def test_emits_audit_record(capsys):
    catalog, _ = _catalog()

    catalog.set_dataset_property("coll.tbl", "search_column", "body", author="alice")

    record = json.loads(capsys.readouterr().out.strip().splitlines()[0])
    assert record["action"] == "set_property"
    assert record["collection"] == "coll"
    assert record["resource"] == "tbl"
    assert record["author"] == "alice"
    assert record["detail"] == {"property": "search_column", "value": "body"}


def test_missing_dataset_is_refused(capsys):
    catalog, dataset_ref = _catalog(exists=False)

    with pytest.raises(DatasetNotFound):
        catalog.set_dataset_property("coll.tbl", "search_column", "body")
    assert dataset_ref.updated is None
