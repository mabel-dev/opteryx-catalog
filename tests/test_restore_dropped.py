"""scripts/restore_snapshot.py restore-dropped: a real drop, then the way back."""

from __future__ import annotations

import copy
import importlib.util
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_drop_workspace_graphs_tasks import GRAPH
from test_drop_workspace_graphs_tasks import _drop
from test_drop_workspace_graphs_tasks import _workspace
from test_materialized_views import _add_dataset
from test_materialized_views import _Collection
from test_materialized_views import _register_mv

from opteryx_catalog.catalog.manifest import encode_parquet_manifest

_spec = importlib.util.spec_from_file_location(
    "restore_snapshot", Path(__file__).parent.parent / "scripts" / "restore_snapshot.py"
)
tool = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tool)

AT = datetime(2027, 1, 5, 9, tzinfo=UTC)
BEFORE, AFTER = AT - timedelta(days=1), AT + timedelta(hours=1)


@pytest.fixture(autouse=True)
def listable(monkeypatch):
    """The parts of a Firestore collection the shared fakes do not have."""
    monkeypatch.setattr(
        _Collection,
        "list_documents",
        lambda self: [r for r in self._docs.values() if r._exists or r.collections()],
        raising=False,
    )


def _name_collections(collection):
    for ref in collection._docs.values():
        for name, sub in ref._subcollections.items():
            sub.id = name
            _name_collections(sub)


class _Storage:
    """A bucket with soft delete: `objects` are live, `deleted` are held."""

    def __init__(self):
        self.objects, self.deleted, self.content = {}, [], {}

    def put(self, name, content=b"x", created=BEFORE):
        self.content[name] = content
        self.objects[name] = SimpleNamespace(
            name=name, time_created=created, crc32c=hash(content), generation=len(self.content)
        )

    def delete(self, name, when=AFTER):
        blob = self.objects.pop(name)
        blob.soft_delete_time = when
        self.deleted.append(blob)

    def list_blobs(self, bucket, prefix, soft_deleted=False):
        source = self.deleted if soft_deleted else list(self.objects.values())
        return [b for b in source if b.name.startswith(prefix)]

    def bucket(self, name):
        def restore_blob(blob_name, generation):
            blob = next(b for b in self.deleted if b.generation == generation)
            # As in GCS: a restore is a new generation, created now.
            self.objects[blob_name] = SimpleNamespace(
                name=blob_name, time_created=AFTER, crc32c=blob.crc32c, generation=99
            )

        return SimpleNamespace(
            name=name,
            restore_blob=restore_blob,
            blob=lambda n: SimpleNamespace(
                exists=lambda: n in self.objects, download_as_bytes=lambda: self.content[n]
            ),
        )


def _add_table(catalog, storage, identifier, **fields):
    """A table with two retained snapshots and one data file in each."""
    ref = _add_dataset(catalog, identifier, **{"current-snapshot-id": 2, **fields})
    root = f"ws/{identifier.replace('.', '/')}"
    paths = []
    for snapshot_id in (1, 2):
        data = f"{root}/data/{snapshot_id}.parquet"
        paths.append(f"gs://bucket/{data}")
        manifest = f"{root}/metadata/manifest-{snapshot_id}.parquet"
        storage.put(data)
        rows = [{"file_path": path, "file_size_in_bytes": 1} for path in paths]
        storage.put(manifest, encode_parquet_manifest(rows))
        ref.collection("snapshots").document(str(snapshot_id)).set(
            {"snapshot-id": snapshot_id, "manifest": f"gs://bucket/{manifest}"}
        )
    return ref


def _contents(collection):
    return {
        ref.id: (ref._data, {n: _contents(c) for n, c in ref._subcollections.items()})
        for ref in collection._docs.values()
        if ref._exists or ref.collections()
    }


def _pruned(tree):
    """Without the empty subcollections a fake leaves behind."""
    return {k: (d, {n: _pruned(c) for n, c in subs.items() if c}) for k, (d, subs) in tree.items()}


def _backup(catalog):
    recovered = copy.deepcopy(catalog._catalog_ref)
    _name_collections(recovered)
    return recovered


def _restore(catalog, recovered, storage, **kwargs):
    kwargs.setdefault("execute", True)
    tool.restore_dropped(recovered, catalog._catalog_ref, storage, "ws", AT, **kwargs)


def _delete_all(storage):
    for name in list(storage.objects):
        storage.delete(name)


def test_a_dropped_workspace_comes_back_whole():
    catalog, storage = _workspace("ops", "mart"), _Storage()
    _add_table(catalog, storage, "ops.t")
    _add_table(catalog, storage, "mart.u")
    catalog.create_property_graph("ops.g", GRAPH, author="alice")
    catalog._catalog_ref.document("$policies").collection("access").document("bob").set({"r": 1})
    before = _pruned(_contents(catalog._catalog_ref))
    files = set(storage.objects)
    recovered = _backup(catalog)
    _drop(catalog)
    _delete_all(storage)
    assert _pruned(_contents(catalog._catalog_ref)) == {}

    _restore(catalog, recovered, storage)

    assert _pruned(_contents(catalog._catalog_ref)) == before
    assert set(storage.objects) == files


def test_a_plan_changes_nothing():
    catalog, storage = _workspace("ops"), _Storage()
    _add_table(catalog, storage, "ops.t")
    recovered = _backup(catalog)
    _drop(catalog)
    _delete_all(storage)

    _restore(catalog, recovered, storage, execute=False)

    assert storage.objects == {}
    assert _pruned(_contents(catalog._catalog_ref)) == {}


def test_only_files_live_at_that_moment_come_back_and_a_rerun_is_safe():
    catalog, storage = _workspace("ops"), _Storage()
    _add_table(catalog, storage, "ops.t")
    storage.put("ws/ops/t/data/earlier.parquet")
    storage.delete("ws/ops/t/data/earlier.parquet", when=AT - timedelta(minutes=1))
    storage.put("ws/ops/t/data/later.parquet", created=AT + timedelta(minutes=1))
    recovered = _backup(catalog)
    catalog.drop_dataset("ops.t", author="alice")
    _delete_all(storage)
    # A first attempt that stopped after one file.
    storage.bucket("bucket").restore_blob("ws/ops/t/data/1.parquet", generation=1)

    _restore(catalog, recovered, storage, dataset="ops.t")

    assert catalog._dataset_doc_ref("ops", "t").get().exists
    assert not any("later" in name or "earlier" in name for name in storage.objects)
    assert len(storage.objects) == 4


def test_a_restored_view_refreshes_again():
    catalog, storage = _workspace("src", "mart"), _Storage()
    _add_table(catalog, storage, "src.a")
    _add_table(catalog, storage, "mart.daily")
    _register_mv(catalog)
    triggers = catalog.list_triggers("src.a")
    recovered = _backup(catalog)
    catalog.drop_materialized_view("mart.daily", author="alice")
    assert catalog.list_triggers("src.a") == []

    _restore(catalog, recovered, storage, dataset="mart.daily")

    assert triggers and catalog.list_triggers("src.a") == triggers


def test_missing_current_data_is_refused_before_the_catalog_is_touched():
    catalog, storage = _workspace("ops"), _Storage()
    _add_table(catalog, storage, "ops.t")
    recovered = _backup(catalog)
    catalog.drop_dataset("ops.t", author="alice")
    del storage.objects["ws/ops/t/data/2.parquet"]

    with pytest.raises(tool.RestoreRefused, match="current data is incomplete"):
        _restore(catalog, recovered, storage, dataset="ops.t", allow_partial=True)

    assert not catalog._dataset_doc_ref("ops", "t").get().exists


def test_a_missing_older_version_needs_allow_partial():
    catalog, storage = _workspace("ops"), _Storage()
    _add_table(catalog, storage, "ops.t")
    recovered = _backup(catalog)
    catalog.drop_dataset("ops.t", author="alice")
    del storage.objects["ws/ops/t/metadata/manifest-1.parquet"]

    with pytest.raises(tool.RestoreRefused, match="older versions"):
        _restore(catalog, recovered, storage, dataset="ops.t")
    _restore(catalog, recovered, storage, dataset="ops.t", allow_partial=True)

    assert catalog._dataset_doc_ref("ops", "t").get().exists


def test_refuses_to_overwrite():
    catalog, storage = _workspace("ops"), _Storage()
    _add_table(catalog, storage, "ops.t")
    recovered = _backup(catalog)

    with pytest.raises(tool.RestoreRefused, match="exists now"):
        _restore(catalog, recovered, storage)
    with pytest.raises(tool.RestoreRefused, match="exists now"):
        _restore(catalog, recovered, storage, dataset="ops.t")

    # Renamed, not dropped: the files belong to the new name.
    catalog._dataset_doc_ref("ops", "t").delete()
    _add_dataset(catalog, "ops.new", location="gs://bucket/ws/ops/t")
    with pytest.raises(tool.RestoreRefused, match="belongs to ops.new"):
        _restore(catalog, recovered, storage, dataset="ops.t")


def test_a_file_written_again_since_is_not_overwritten():
    catalog, storage = _workspace("ops"), _Storage()
    _add_table(catalog, storage, "ops.t")
    recovered = _backup(catalog)
    catalog.drop_dataset("ops.t", author="alice")
    storage.delete("ws/ops/t/data/1.parquet")
    storage.put("ws/ops/t/data/1.parquet", b"new", created=AFTER)

    with pytest.raises(tool.RestoreRefused, match="written again"):
        _restore(catalog, recovered, storage, dataset="ops.t")


def test_a_fork_of_another_workspace_is_never_restored():
    catalog, storage = _workspace("ops"), _Storage()
    _add_table(catalog, storage, "ops.t")
    _add_table(catalog, storage, "ops.f", fork={"source": {"dataset": "other.ops.t"}})
    recovered = _backup(catalog)
    for name in ("t", "f"):
        catalog._dataset_doc_ref("ops", name).delete()
    catalog._catalog_ref.document("$properties").delete()

    with pytest.raises(tool.RestoreRefused, match="ops.f"):
        _restore(catalog, recovered, storage)
    _restore(catalog, recovered, storage, allow_partial=True)

    assert catalog._dataset_doc_ref("ops", "t").get().exists
    assert not catalog._dataset_doc_ref("ops", "f").get().exists


def test_the_pause_is_written_where_the_services_read_it(monkeypatch):
    """The 2026-12-30 drill: it went to `(default)`, and clean-up carried on."""
    written = {}

    class _Client:
        def __init__(self, project, database=None):
            self.path = [database]

        def collection(self, name):
            self.path.append(name)
            return self

        document = collection

        def get(self):
            return SimpleNamespace(exists=True)

        def update(self, values):
            written[tuple(self.path)] = values

    monkeypatch.setattr("google.cloud.firestore.Client", _Client)
    monkeypatch.setenv("GCP_PROJECT_ID", "proj")
    tool.cmd_pause_maintenance(SimpleNamespace(reason="drill"))

    assert written.keys() == {("config", "config", "proj")}
    assert written["config", "config", "proj"][tool.MAINTENANCE_FIELD]["reason"] == "drill"
