"""DROP WORKSPACE finds what would refuse it before it deletes anything.

Each blocker here used to be raised by the per-kind drop that met it, after
other tables had gone and before their storage was reclaimed. A re-run then
found no dataset documents to read the locations from, and reported success with
the files left behind. So every refusal is held to the same standard: not one
document or file changed. As in `test_drop_workspace_graphs_tasks.py`, whose
fixtures these are, the real per-kind drops run.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from test_drop_workspace_graphs_tasks import GRAPH
from test_drop_workspace_graphs_tasks import _drop
from test_drop_workspace_graphs_tasks import _survivors
from test_drop_workspace_graphs_tasks import _workspace
from test_materialized_views import _add_dataset
from test_materialized_views import _register_mv

from opteryx_catalog.exceptions import CollectionLocked
from opteryx_catalog.exceptions import DatasetLocked
from opteryx_catalog.exceptions import ForkError
from opteryx_catalog.exceptions import MaterializedViewError
from opteryx_catalog.exceptions import WorkspaceStorageReclaimFailed
from opteryx_catalog.iops import fileio
from opteryx_catalog.iops import gcs
from opteryx_catalog.iops import s3


def _contents(collection, path="ws"):
    """Every document under a collection, by path, with what it holds."""
    found = {}
    for ref in collection._docs.values():
        here = f"{path}/{ref.id}"
        if ref.get().exists:
            found[here] = ref.get().to_dict()
        for name, sub in ref._subcollections.items():
            found.update(_contents(sub, f"{here}/{name}"))
    return found


def _fork(catalog, upstream, fork):
    """`fork`, holding what `clone_dataset` records on both sides."""
    _add_dataset(
        catalog,
        fork,
        fork={
            "source": {"dataset": f"ws.{upstream}", "snapshot-id": 1, "sequence-number": 1},
            "target": {"sequence-number": 1, "last-sync-ms": 1},
            "forked-at-ms": 1,
            "forked-by": "alice",
        },
    )
    catalog.register_fork(f"ws.{upstream}", f"ws.{fork}", 1, author="alice")


def _lock_collection(catalog):
    catalog._collection_ref("zoo").update({"locked-by": "bob"})


def _lock_dataset(catalog):
    catalog._dataset_doc_ref("zoo", "last").update({"locked-by": "bob"})


def _lock_materialized_view(catalog):
    catalog._dataset_doc_ref("mart", "daily").update({"locked-by": "bob"})


def _foreign_fork(catalog):
    catalog.register_fork("ws.zoo.last", "elsewhere.c.f", 1, author="bob")


def _unreadable_fork_registry(catalog):
    real = catalog.list_forks

    def _list_forks(identifier):
        if identifier == "zoo.last":
            raise OSError("firestore unavailable")
        return real(identifier)

    catalog.list_forks = _list_forks


def _foreign_view(catalog):
    catalog.create_trigger("zoo.last", "t", target_view="elsewhere.c.mv", author="bob")


def _foreign_source(catalog):
    catalog._dataset_doc_ref("mart", "daily").update({"source-tables": ["elsewhere.c.t"]})


def _view_and_fork_loop(catalog):
    _fork(catalog, "mart.daily", "src.f")
    _register_mv(catalog, "mart.daily", ["src.a", "src.f"], update_if_exists=True)


@pytest.mark.parametrize(
    ("block", "error", "names"),
    [
        (_lock_collection, CollectionLocked, "zoo"),
        (_lock_dataset, DatasetLocked, "zoo.last"),
        (_lock_materialized_view, DatasetLocked, "mart.daily"),
        (_foreign_fork, ForkError, "elsewhere.c.f"),
        (_unreadable_fork_registry, ForkError, "firestore unavailable"),
        (_foreign_view, MaterializedViewError, "elsewhere.c.mv"),
        (_foreign_source, MaterializedViewError, "elsewhere.c.t"),
        (_view_and_fork_loop, MaterializedViewError, "loop"),
    ],
)
def test_a_blocker_leaves_the_workspace_untouched(block, error, names):
    # The blocker is on the last collection, or on what the drop reaches last,
    # so anything not looked for up front would already have cost the rest.
    catalog = _workspace("src", "mart", "zoo")
    _add_dataset(catalog, "src.a")
    _register_mv(catalog, "mart.daily", ["src.a"])
    _add_dataset(catalog, "zoo.last")
    catalog.create_view("src.v", "SELECT 1", author="alice")
    catalog.create_property_graph("src.g", GRAPH, author="alice")
    catalog.create_task("src.k", sql="SELECT 1", author="alice")
    block(catalog)
    before = _contents(catalog._catalog_ref)

    with pytest.raises(error, match=names):
        _drop(catalog)

    assert _contents(catalog._catalog_ref) == before
    assert catalog.io.deleted == []


@pytest.mark.parametrize("collections", [("a", "b", "c"), ("c", "b", "a")])
def test_forks_in_the_workspace_go_before_their_upstream(collections):
    """A fork of a fork, whichever way round the collections are listed."""
    catalog = _workspace(*collections)
    _add_dataset(catalog, "a.up")
    _fork(catalog, "a.up", "b.mid")
    _fork(catalog, "b.mid", "c.leaf")

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []
    assert len(catalog.io.deleted) == 3


@pytest.mark.parametrize("collections", [("a", "b"), ("b", "a")])
def test_views_and_forks_that_depend_on_each_other_go_in_one_order(collections):
    """A view reads a fork of another view, so neither kind can go first."""
    catalog = _workspace(*collections)
    _add_dataset(catalog, "a.src")
    _register_mv(catalog, "a.first", ["a.src"])
    _fork(catalog, "a.first", "b.fork")
    _register_mv(catalog, "b.second", ["b.fork"])

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []


def test_a_chain_of_materialized_views_drops_whatever_order_it_is_listed_in():
    catalog = _workspace("a")
    _add_dataset(catalog, "a.src")
    _register_mv(catalog, "a.first", ["a.src"])
    _register_mv(catalog, "a.second", ["a.first"])

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []


def test_records_of_local_forks_and_views_that_do_not_exist_do_not_stop_the_drop():
    """`clone_dataset` registers the fork before creating it, so a clone that
    fails there leaves a registration nothing else removes."""
    catalog = _workspace("a")
    _add_dataset(catalog, "a.t")
    catalog.register_fork("ws.a.t", "ws.a.never_made", 1, author="alice")
    catalog.create_trigger("a.t", "old", target_view="a.gone", author="alice")

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []


def test_a_fork_of_another_workspaces_dataset_releases_its_pin():
    catalog = _workspace("a")
    _fork(catalog, "a.x", "a.f")
    block = catalog._dataset_doc_ref("a", "f").get().to_dict()["fork"]
    block["source"]["dataset"] = "elsewhere.c.up"
    catalog._dataset_doc_ref("a", "f").update({"fork": block})
    catalog.deregister_fork("ws.a.x", "ws.a.f")
    catalog.register_fork("elsewhere.c.up", "ws.a.f", 1, author="alice")

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []
    assert catalog.list_forks("elsewhere.c.up") == []


def test_a_rerun_after_a_failed_reclaim_finishes_the_drop_but_not_the_storage():
    """The locations went with the dataset documents, so the leftover files are
    the orphan sweep's - which is what the error tells the caller."""
    catalog = _workspace("a")
    _add_dataset(catalog, "a.t")
    delete = catalog.io.delete

    def _refuse(path):
        raise OSError("storage unavailable")

    catalog.io.delete = _refuse
    with pytest.raises(WorkspaceStorageReclaimFailed) as raised:
        _drop(catalog)
    assert "gs://bucket/ws/a/t" in str(raised.value)
    assert "orphan sweep" in str(raised.value)
    assert "does not retry" in str(raised.value)
    assert _survivors(catalog._catalog_ref) == ["ws/$properties"]

    catalog.io.delete = delete
    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []
    assert catalog.io.deleted == []


def _failing(*_args, **_kwargs):
    raise RuntimeError("storage down")


def _gcs_io():
    io = object.__new__(gcs.GcsFileIO)
    return io, "gs://bucket/ws/a/t"


def _wrapped_gcs_io():
    io = object.__new__(fileio.GcsFileIO)
    io._impl = object.__new__(gcs.GcsFileIO)
    return io, "gs://bucket/ws/a/t"


def _s3_io():
    io = object.__new__(s3.S3FileIO)
    io._client = type("Client", (), {"get_paginator": _failing})()
    return io, "s3://bucket/ws/a/t"


def _io_that_cannot_list():
    return fileio.FileIO(), "gs://bucket/ws/a/t"


@pytest.mark.parametrize("make_io", [_gcs_io, _wrapped_gcs_io, _s3_io, _io_that_cannot_list])
def test_storage_that_cannot_be_listed_is_not_reported_as_reclaimed(make_io):
    """`list_files` answers a failure with an empty list, which reads here as
    "nothing left to delete". The real FileIOs and the real lister run."""
    catalog = _workspace("a")
    catalog.io, location = make_io()
    _add_dataset(catalog, "a.t", location=location)

    with (
        patch("opteryx_catalog.clients.shared_storage_client", _failing),
        patch("opteryx_catalog.opteryx_catalog.send_webhook") as hook,
        pytest.raises(WorkspaceStorageReclaimFailed, match="list-failed"),
    ):
        catalog.drop_workspace(author="alice")

    assert "ws/$properties" in _survivors(catalog._catalog_ref)
    assert all(call.kwargs["resource_type"] != "workspace" for call in hook.call_args_list)
    # The sweeps still get their empty, ambiguous answer.
    with patch("opteryx_catalog.clients.shared_storage_client", _failing):
        assert catalog.io.list_files(location) == []


def test_a_location_with_no_files_in_it_is_reclaimed():
    """An empty listing that did not fail is a clean drop, not a failure."""
    catalog = _workspace("a")
    catalog.io, location = _gcs_io()
    _add_dataset(catalog, "a.t", location=location)
    client = type("Client", (), {"list_blobs": lambda self, bucket, prefix: []})()

    with (
        patch("opteryx_catalog.clients.shared_storage_client", lambda: client),
        patch("opteryx_catalog.opteryx_catalog.send_webhook"),
    ):
        catalog.drop_workspace(author="alice")

    assert _survivors(catalog._catalog_ref) == []
