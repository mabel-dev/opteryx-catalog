"""A commit must not erase dataset-document keys that it does not own.

`save_dataset_metadata` writes the dataset document with a whole-document
`set()` built from a DatasetMetadata loaded earlier (`_dataset_document`). That
document never carried `next-field-id`, `locked-by` or `locked-at-ms`, so every
commit erased them:

- a lock was silently lifted by the next INSERT;
- `next-field-id` vanished, so the next schema change fell back to "highest id
  + 1" - and after dropping the highest-id column that is the dropped column's
  id, handed to a new column. Manifest statistics are keyed by field id, so the
  new column would inherit the old one's bounds from older manifests.

The commit now carries those keys forward from the copy it reads in the same
transaction (`_COMMIT_CARRIED_DATASET_KEYS`).
"""

from __future__ import annotations

import types

from opteryx_catalog.catalog.metadata import DatasetMetadata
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

    def get(self, transaction=None):
        return self._doc

    def set(self, data):
        # A REPLACE, as Firestore's set() without merge is.
        self._doc = _Doc(dict(data), exists=True)

    def update(self, data):
        # Firestore reads a dotted key as a field PATH: `properties.x` sets one
        # entry of the `properties` map and leaves the rest of it alone.
        stored = dict(self._doc._data)
        for key, value in data.items():
            if "." in key:
                parent, child = key.split(".", 1)
                stored[parent] = {**(stored.get(parent) or {}), child: value}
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


class _SetTransaction:
    """Enough of a Firestore transaction for the document write: reads live and
    applies its staged `set()` at commit."""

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


def _column(field_id, name):
    return {"id": field_id, "name": name, "type": "VARCHAR"}


def _catalog(document):
    dataset_ref = _DocRef(data=document)
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace = "ws"
    catalog._external_tables = False
    catalog._dataset_doc_ref = lambda c, n: dataset_ref
    catalog.firestore_client = types.SimpleNamespace(transaction=_SetTransaction)
    catalog._snapshots_collection = lambda c, n: _Collection()
    return catalog, dataset_ref


def _metadata(current_schema_id=None, current_snapshot_id=None):
    meta = DatasetMetadata(
        dataset_identifier="coll.tbl", location="mem://ws/tbl", schema=None, properties={}
    )
    meta.current_schema_id = current_schema_id
    meta.current_snapshot_id = current_snapshot_id
    return meta


# --- the lock -------------------------------------------------------------------


def test_a_commit_keeps_a_dataset_lock():
    catalog, dataset_ref = _catalog(
        {"name": "tbl", "locked-by": "bob", "locked-at-ms": 1234, "next-field-id": 5}
    )

    catalog.save_dataset_metadata("coll.tbl", _metadata())

    stored = dataset_ref.get().to_dict()
    assert stored["locked-by"] == "bob"
    assert stored["locked-at-ms"] == 1234
    assert stored["next-field-id"] == 5


def test_a_pointer_moving_commit_keeps_a_dataset_lock():
    """The conditional write every data commit uses (`_set_if_pointer_unmoved`)."""
    catalog, dataset_ref = _catalog(
        {"name": "tbl", "current-snapshot-id": 1, "locked-by": "bob", "locked-at-ms": 1234}
    )

    catalog.save_dataset_metadata(
        "coll.tbl", _metadata(current_snapshot_id=2), expected_current_snapshot_id=1
    )

    stored = dataset_ref.get().to_dict()
    assert stored["current-snapshot-id"] == 2
    assert stored["locked-by"] == "bob"
    assert stored["locked-at-ms"] == 1234


def test_an_unlocked_dataset_stays_unlocked():
    """Carrying forward must not invent keys a document never had."""
    catalog, dataset_ref = _catalog({"name": "tbl"})

    catalog.save_dataset_metadata("coll.tbl", _metadata())

    stored = dataset_ref.get().to_dict()
    assert "locked-by" not in stored
    assert "next-field-id" not in stored


def test_a_key_the_commit_does_own_is_still_cleared():
    """Carrying is a fixed list, not a merge: detaching a fork clears `fork` by
    leaving it out of the document, and that must keep working."""
    catalog, dataset_ref = _catalog(
        {"name": "tbl", "fork": {"parent": "coll.base", "anchor": 1}, "locked-by": "bob"}
    )
    meta = _metadata()
    meta.fork = None

    catalog.save_dataset_metadata("coll.tbl", meta)

    stored = dataset_ref.get().to_dict()
    assert "fork" not in stored
    assert stored["locked-by"] == "bob"


# --- next-field-id --------------------------------------------------------------


def test_dropping_the_highest_id_then_committing_then_adding_never_reuses_the_id():
    catalog, dataset_ref = _catalog({"name": "tbl", "current-schema-id": "sc1", "next-field-id": 4})
    dataset_ref.collection("schemas").document("sc1").set(
        {"columns": [_column(1, "a"), _column(2, "b"), _column(3, "c")]}
    )

    # Drop the highest-id column.
    sid = catalog.alter_dataset_schema("coll.tbl", drop=["c"], author="alice")

    # A commit by a writer holding the dataset as it was loaded after the drop.
    catalog.save_dataset_metadata("coll.tbl", _metadata(current_schema_id=sid))
    assert dataset_ref.get().to_dict()["next-field-id"] == 4

    # Add a column: it takes the stored counter, never "highest + 1" (= 3).
    sid = catalog.alter_dataset_schema(
        "coll.tbl", add=[{"name": "d", "type": "VARCHAR"}], author="alice"
    )
    columns = dataset_ref.collection("schemas").document(sid).get().to_dict()["columns"]
    assert [(c["name"], c["id"]) for c in columns] == [("a", 1), ("b", 2), ("d", 4)]
    assert dataset_ref.get().to_dict()["next-field-id"] == 5


# --- fields owned by field-level setters ---------------------------------------


def test_setter_calls_between_load_and_commit_survive_the_commit():
    catalog, dataset_ref = _catalog(
        {
            "name": "tbl",
            "current-schema-id": "sc1",
            "current-snapshot-id": 1,
            "sort-orders": [],
            "maintenance-policy": {
                "retained-snapshot-age-days": 7,
                "compaction-policy": "performance",
            },
        }
    )
    dataset_ref.collection("schemas").document("sc1").set(
        {"columns": [_column(1, "region"), _column(2, "day")]}
    )

    # A writer loads the dataset: its copy holds the policy and sort order as
    # they are NOW.
    loaded = _metadata(current_schema_id="sc1", current_snapshot_id=2)
    loaded.sort_orders = []
    loaded.maintenance_policy = {
        "retained-snapshot-age-days": 7,
        "compaction-policy": "performance",
    }

    # Before it commits, someone uses the setters.
    catalog.update_dataset_sort_order("coll.tbl", ["region"], author="bob")
    catalog.update_dataset_maintenance_policy(
        "coll.tbl", {"retained-snapshot-age-days": 30}, author="bob"
    )

    # The writer commits its stale copy.
    catalog.save_dataset_metadata("coll.tbl", loaded, expected_current_snapshot_id=1)

    stored = dataset_ref.get().to_dict()
    assert stored["current-snapshot-id"] == 2
    assert stored["sort-orders"] == [
        {"order-id": 1, "fields": [{"name": "region", "direction": "asc"}]}
    ]
    assert stored["maintenance-policy"] == {
        "retained-snapshot-age-days": 30,
        "compaction-policy": "performance",
    }


def test_a_commit_never_writes_its_in_memory_sort_order_or_policy():
    """Changing them in memory and committing is not a way to set them - the
    setters are. A document that has neither keeps having neither."""
    catalog, dataset_ref = _catalog({"name": "tbl"})
    meta = _metadata()
    meta.sort_orders = [0]
    meta.maintenance_policy = {"retained-snapshot-age-days": -1}

    catalog.save_dataset_metadata("coll.tbl", meta)

    stored = dataset_ref.get().to_dict()
    assert "sort-orders" not in stored
    assert "maintenance-policy" not in stored


def _stale(**fields):
    """A writer's loaded copy, taken before the setter call under test."""
    meta = _metadata(current_snapshot_id=2)
    meta.properties = {"kept": "old"}
    meta.description = "old description"
    meta.describer = "old-describer"
    meta.suspended_at_ms = None
    meta.suspended_by = None
    for name, value in fields.items():
        setattr(meta, name, value)
    return meta


_BEFORE = {
    "name": "tbl",
    "current-snapshot-id": 1,
    "dataset-type": "materialized_view",
    "properties": {"kept": "old"},
    "description": "old description",
    "describer": "old-describer",
    "suspended-at-ms": None,
    "suspended-by": None,
}


def test_a_property_set_between_load_and_commit_survives_the_commit():
    catalog, dataset_ref = _catalog(dict(_BEFORE))
    loaded = _stale()

    catalog.set_dataset_property("coll.tbl", "search_column", "body", author="bob")
    catalog.save_dataset_metadata("coll.tbl", loaded, expected_current_snapshot_id=1)

    stored = dataset_ref.get().to_dict()
    assert stored["current-snapshot-id"] == 2
    assert stored["properties"] == {"kept": "old", "search_column": "body"}


def test_a_description_set_between_load_and_commit_survives_the_commit():
    catalog, dataset_ref = _catalog(dict(_BEFORE))
    loaded = _stale()

    catalog.update_dataset_description("coll.tbl", "new description", describer="bob")
    catalog.save_dataset_metadata("coll.tbl", loaded, expected_current_snapshot_id=1)

    stored = dataset_ref.get().to_dict()
    assert stored["description"] == "new description"
    assert stored["describer"] == "bob"


def test_a_suspension_set_between_load_and_commit_survives_the_commit():
    catalog, dataset_ref = _catalog(dict(_BEFORE))
    loaded = _stale()

    catalog.set_materialized_view_suspended("coll.tbl", True, author="bob")
    catalog.save_dataset_metadata("coll.tbl", loaded, expected_current_snapshot_id=1)

    stored = dataset_ref.get().to_dict()
    assert stored["suspended-by"] == "bob"
    assert isinstance(stored["suspended-at-ms"], int)


def test_a_commit_that_sets_properties_merges_them_onto_the_stored_map():
    """`commit_schema_only` (declaring an embedding column) sets two properties
    in its commit. They go on top of what is STORED - a property another writer
    set after this one loaded the dataset is not dropped."""
    catalog, dataset_ref = _catalog(dict(_BEFORE))
    loaded = _stale()

    catalog.set_dataset_property("coll.tbl", "search_column", "body", author="bob")
    catalog.save_dataset_metadata(
        "coll.tbl",
        loaded,
        expected_current_snapshot_id=1,
        set_properties={"embedding_column": "body", "embedding_identity": "e@1"},
    )

    assert dataset_ref.get().to_dict()["properties"] == {
        "kept": "old",
        "search_column": "body",
        "embedding_column": "body",
        "embedding_identity": "e@1",
    }


def test_a_commit_never_writes_its_loaded_properties_description_or_suspension():
    """Changing them in memory is not a way to set them; the stored values stand."""
    catalog, dataset_ref = _catalog(dict(_BEFORE))
    loaded = _stale(
        properties={"injected": "x"},
        description="in-memory",
        describer="nobody",
        suspended_at_ms=5,
        suspended_by="nobody",
    )

    catalog.save_dataset_metadata("coll.tbl", loaded, expected_current_snapshot_id=1)

    stored = dataset_ref.get().to_dict()
    for key in ("properties", "description", "describer", "suspended-at-ms", "suspended-by"):
        assert stored[key] == _BEFORE[key]
