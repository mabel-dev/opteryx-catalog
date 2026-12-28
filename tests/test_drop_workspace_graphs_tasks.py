"""DROP WORKSPACE with property graphs and tasks, over the real per-kind drops.

`test_workspace_lifecycle.py` stubs every enumeration and drop method, which is
right for ordering and wrong for this: `drop_workspace` never dropped graphs or
tasks, and only the real `drop_collection` refuses a collection holding one.
Found live on 2026-12-28 - every table gone, then `CollectionNotEmpty`, with
the storage never reclaimed. So nothing here is stubbed but storage.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from test_materialized_views import _add_dataset
from test_materialized_views import _catalog

from opteryx_catalog.exceptions import WorkspaceDeletionProtected
from opteryx_catalog.opteryx_catalog import SCHEDULE_EVENT_KIND
from opteryx_catalog.opteryx_catalog import TASK_HOLDER
from opteryx_catalog.opteryx_catalog import TRIGGERS_SUBCOLLECTION

GRAPH = "CREATE PROPERTY GRAPH ws.ops.g VERTEX TABLES (ws.ops.t AS t KEY (id))"


class _RecordingIO:
    def __init__(self):
        self.deleted = []

    def delete(self, path):
        self.deleted.append(path)


class _OneFilePerLocation:
    """`DatasetDeepClean`, finding one data file under whatever it is asked for."""

    def __init__(self, catalog, author=None, agent=None):
        pass

    def get_all_physical_files(self, location, strict=False):
        return {f"{location}/data/a.parquet"}


def _workspace(*collections, protected=False):
    """A catalog whose documents all hang off one fake `ws` root collection."""
    catalog = _catalog()
    # `_catalog` keeps datasets in a separate tree; here everything must be
    # under the root, or a survivor there would go unseen.
    for override in ("_datasets_collection", "_dataset_doc_ref", "_snapshots_collection"):
        delattr(catalog, override)
    catalog.gcs_bucket = "bucket"
    catalog.io = _RecordingIO()
    catalog.list_collections = lambda: list(collections)
    catalog._catalog_ref.document("$properties").set({"deletion_protection": protected})
    for collection in collections:
        catalog._collection_ref(collection).set({"name": collection})
    return catalog


def _schedule(catalog, task):
    catalog.create_trigger(
        task,
        "hourly",
        target_task=task,
        kind="task",
        author="alice",
        holder_kind=TASK_HOLDER,
        event_kind=SCHEDULE_EVENT_KIND,
        schedule="0 * * * *",
    )


def _survivors(collection, path="ws"):
    """Paths of every document still under a collection, ghosts' children included."""
    found = []
    for ref in collection._docs.values():
        here = f"{path}/{ref.id}"
        if ref.get().exists:
            found.append(here)
        for name, sub in ref._subcollections.items():
            found.extend(_survivors(sub, f"{here}/{name}"))
    return found


def _drop(catalog):
    with (
        patch("opteryx_catalog.catalog.deep_clean.DatasetDeepClean", _OneFilePerLocation),
        patch("opteryx_catalog.opteryx_catalog.send_webhook"),
    ):
        catalog.drop_workspace(author="alice")


def test_a_workspace_with_a_graph_and_tasks_drops_fully_and_reclaims_its_storage():
    catalog = _workspace("ops", "mart")
    _add_dataset(catalog, "ops.t")
    _add_dataset(catalog, "mart.u")
    catalog.create_view("ops.v", "SELECT 1", author="alice")
    catalog.create_property_graph("ops.g", GRAPH, author="alice")
    # A task on a schedule, which holds its own trigger, and one fired by a
    # commit to a dataset in the other collection, which holds it.
    catalog.create_task("ops.scheduled", sql="SELECT 1", author="alice")
    _schedule(catalog, "ops.scheduled")
    catalog.create_task("mart.on_commit", sql="SELECT 1", author="alice")
    catalog.create_trigger(
        "ops.t", "fires", target_task="mart.on_commit", kind="task", author="alice"
    )
    assert len(_survivors(catalog._catalog_ref)) > 10  # the walk does see them

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []
    assert sorted(catalog.io.deleted) == [
        "gs://bucket/ws/mart/u/data/a.parquet",
        "gs://bucket/ws/ops/t/data/a.parquet",
    ]


@pytest.mark.parametrize("kind", ["property graph", "task"])
def test_a_collection_holding_only_a_graph_or_a_task_does_not_stop_the_drop(kind):
    catalog = _workspace("ops")
    if kind == "task":
        catalog.create_task("ops.k", sql="SELECT 1", author="alice")
    else:
        catalog.create_property_graph("ops.g", GRAPH, author="alice")

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []


def test_graphs_and_tasks_go_before_any_dataset_in_any_collection():
    catalog = _workspace("ops", "mart")
    _add_dataset(catalog, "ops.t")
    catalog.create_property_graph("mart.g", GRAPH, author="alice")
    catalog.create_task("mart.k", sql="SELECT 1", author="alice")
    order = []
    for method in ("drop_property_graph", "drop_task", "drop_dataset"):
        real = getattr(catalog, method)

        def _record(identifier, author=None, method=method, real=real):
            order.append(method)
            real(identifier, author=author)

        setattr(catalog, method, _record)

    _drop(catalog)

    assert order == ["drop_property_graph", "drop_task", "drop_dataset"]


def test_a_protected_workspace_keeps_its_graphs_and_tasks():
    catalog = _workspace("ops", protected=True)
    catalog.create_property_graph("ops.g", GRAPH, author="alice")
    catalog.create_task("ops.k", sql="SELECT 1", author="alice")

    with pytest.raises(WorkspaceDeletionProtected):
        _drop(catalog)

    assert catalog.list_property_graphs("ops") == ["g"]
    assert catalog.list_tasks("ops") == ["k"]


@pytest.mark.parametrize("bound", [False, True])
def test_the_secrets_go_with_the_workspace(bound):
    """Sealed to the workspace's name: left behind, they open again for whatever
    the same billing account next creates under it."""
    catalog = _workspace()
    if bound:
        catalog._catalog_ref.list_documents = list
        catalog._catalog_ref.document("$properties").set(
            {"deletion_protection": False, "catalog": {"type": "iceberg"}}
        )
    catalog._secret_doc_ref("lake").set({"name": "lake", "type": "gcs"})

    _drop(catalog)

    assert _survivors(catalog._catalog_ref) == []


def test_drop_task_takes_the_schedule_it_holds():
    """The clock finds due triggers by collection group, so one left under a
    dropped task would keep coming up due with nothing to run."""
    catalog = _workspace("ops")
    catalog.create_task("ops.k", sql="SELECT 1", author="alice")
    _schedule(catalog, "ops.k")
    held = catalog._task_doc_ref("ops", "k").collection(TRIGGERS_SUBCOLLECTION)
    assert len(held.stream()) == 1

    catalog.drop_task("ops.k", author="alice")

    assert held.stream() == []
