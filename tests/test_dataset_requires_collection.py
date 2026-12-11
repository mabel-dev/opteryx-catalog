"""A dataset is created only in a collection that already exists.

Firestore writes a child document without its parent, so nothing in storage
stops `ws.typo.tbl` being created under a collection nobody made. A
CREATE TABLE ... AS into a missing collection used to do exactly that: the
dataset appeared, and the collection with it, without CREATE COLLECTION and
without anyone's grant on it. Both create paths - the CTAS one
(`create_dataset_with_files`) and plain CREATE TABLE (`create_dataset`) -
refuse it now, before writing anything.

A collection founded that way before the check (no document, but members)
still takes new datasets: `list_collections` lists it, and it is in use.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))

import pytest
from test_rename_dataset import _Client
from test_rename_dataset import _NoStorage

from opteryx_catalog.exceptions import CollectionNotFound
from opteryx_catalog.opteryx_catalog import OpteryxCatalog


@pytest.fixture
def catalog(monkeypatch):
    monkeypatch.setattr("opteryx_catalog.opteryx_catalog.send_webhook", lambda **k: None)
    monkeypatch.setattr("opteryx_catalog.opteryx_catalog.emit_audit", lambda *a, **k: None)
    client = _Client()
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace = "ws"
    catalog.gcs_bucket = "bucket"
    catalog.firestore_client = client
    catalog._catalog_ref = client.collection("ws")
    catalog.io = _NoStorage()
    catalog._snapshot_cache = {}
    catalog._schema_cache = {}
    catalog.write_manifest_bytes = lambda snapshot_id, data, location: "mem://manifest"
    return catalog


def _paths(catalog):
    return sorted(catalog.firestore_client.docs)


def test_ctas_into_a_missing_collection_is_refused_and_writes_nothing(catalog):
    with pytest.raises(CollectionNotFound, match="fleet"):
        catalog.create_dataset_with_files(
            "fleet.metrics", None, manifest=b"", author="alice", read_sources=[]
        )

    assert _paths(catalog) == []
    assert not catalog.collection_exists("fleet")
    assert list(catalog.list_collections()) == []


def test_create_table_into_a_missing_collection_is_refused_and_writes_nothing(catalog):
    with pytest.raises(CollectionNotFound, match="fleet"):
        catalog.create_dataset("fleet.metrics", None, author="alice")

    assert _paths(catalog) == []
    assert list(catalog.list_collections()) == []


def test_a_created_collection_takes_datasets(catalog):
    catalog.create_collection("fleet", author="alice")

    catalog.create_dataset("fleet.metrics", None, author="alice")
    catalog.create_dataset_with_files(
        "fleet.logs", None, manifest=b"", author="alice", read_sources=[]
    )

    assert catalog.dataset_exists("fleet.metrics")
    assert catalog.dataset_exists("fleet.logs")


def test_a_collection_founded_before_the_check_still_takes_datasets(catalog):
    # No collection document, only a member: how a CTAS used to found one.
    catalog.firestore_client.docs[("ws", "legacy", "datasets", "old")] = {"name": "old"}

    catalog.create_dataset("legacy.new", None, author="alice")

    assert catalog.dataset_exists("legacy.new")


def test_collection_exists_propagates_lookup_errors(catalog):
    def boom(_):
        raise RuntimeError("permission denied")

    catalog._collection_ref = boom
    with pytest.raises(RuntimeError, match="permission denied"):
        catalog.collection_exists("fleet")
