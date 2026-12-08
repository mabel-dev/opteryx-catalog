"""A column's `purpose`, and `declare_embedding_column`.

opteryx-core declares an embedding column (`ALTER TABLE t SET TBLPROPERTIES
('embedding_column'='body')`) as a VECTOR(n) column whose `purpose` is
``{"type": "vector_index", "describes": "body"}``. The engine leaves that column
out of `SELECT *` BECAUSE of the purpose - so a catalog that drops the key turns
it into an ordinary, visible VECTOR that no write fills. The properties under
test are that `purpose` survives every path a stored column takes, and that
declaring is one schema-only change with its two properties - published by a
snapshot over the SAME manifest when the dataset has one, since readers resolve
columns from the head snapshot's schema.

Firestore is stood in for by the same minimal doubles `test_alter_dataset_schema.py`
uses.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from opteryx_catalog.catalog.dataset import SimpleDataset
from opteryx_catalog.catalog.dataset import relation_schema_from_stored
from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.catalog.metadata import Snapshot
from opteryx_catalog.exceptions import DatasetNotFound
from opteryx_catalog.exceptions import SnapshotRaceError
from opteryx_catalog.opteryx_catalog import OpteryxCatalog


class _Doc:
    def __init__(self, data=None, exists=True):
        self.exists = exists
        self._data = data or {}

    def to_dict(self):
        return self._data


class _Collection:
    def __init__(self, docs=None):
        self._docs = docs or {}

    def document(self, doc_id):
        if doc_id not in self._docs:
            self._docs[doc_id] = _DocRef(exists=False)
        return self._docs[doc_id]

    def stream(self):
        return [ref.get() for ref in self._docs.values() if ref.get().exists]


class _DocRef:
    def __init__(self, data=None, exists=True, subcollections=None):
        self._doc = _Doc(data, exists)
        self._subcollections = subcollections or {}
        self.updated = None

    def get(self):
        return self._doc

    def set(self, data):
        self._doc = _Doc(data, exists=True)

    def update(self, data):
        self.updated = data
        self._doc._data = {**self._doc._data, **data}

    def collection(self, name):
        if name not in self._subcollections:
            self._subcollections[name] = _Collection()
        return self._subcollections[name]


def _column(field_id, name, type_name, **extra):
    return {
        "id": field_id,
        "name": name,
        "type": type_name,
        "element-type": None,
        "scale": None,
        "precision": None,
        "expectation-policies": [],
        "annotations": [],
        **extra,
    }


_INITIAL = [_column(1, "id", "INT64"), _column(2, "body", "VARCHAR")]


class _Store:
    """The two writes a commit makes, recorded: `save_snapshot` (the snapshot
    document) and `save_dataset_metadata` (the ONE conditional write of the
    dataset document - pointer, schema id and properties together)."""

    workspace = "ws"

    def __init__(self):
        self.snapshots = []
        self.saved = []

    def save_snapshot(self, identifier, snapshot):
        self.snapshots.append(snapshot)

    def save_dataset_metadata(self, identifier, metadata, **kwargs):
        self.saved.append(
            {
                "current-snapshot-id": metadata.current_snapshot_id,
                "current-schema-id": metadata.current_schema_id,
                "properties": dict(metadata.properties),
                "expected": kwargs.get("expected_current_snapshot_id"),
                "set_properties": kwargs.get("set_properties"),
            }
        )


_SEED = Snapshot(
    snapshot_id=1,
    timestamp_ms=1,
    author="seed",
    sequence_number=1,
    user_created=True,
    operation_type="append",
    manifest_list="mem://ws/coll/tbl/metadata/manifest-1-abc.parquet",
    schema_id="sc1",
    summary={
        "added-data-files": 2,
        "added-records": 10,
        "total-data-files": 2,
        "total-records": 10,
        "total-files-size": 999,
    },
)


def _loaded(with_snapshot, schema_id="sc1"):
    meta = DatasetMetadata(
        dataset_identifier="coll.tbl",
        location="mem://ws/coll/tbl",
        schema=None,
        properties={"other": "kept"},
    )
    meta.current_schema_id = schema_id
    if with_snapshot:
        meta.snapshots.append(_SEED)
        meta.current_snapshot_id = 1
    dataset = SimpleDataset(identifier="coll.tbl", _metadata=meta)
    dataset.catalog = _Store()
    return dataset


def _catalog(columns=None, exists=True, with_snapshot=False, loaded_schema_id="sc1"):
    columns = [dict(c) for c in (columns if columns is not None else _INITIAL)]
    schemas = _Collection(docs={"sc1": _DocRef(data={"columns": columns})})
    dataset_ref = _DocRef(
        data={"current-schema-id": "sc1", "next-field-id": 3, "properties": {"other": "kept"}},
        exists=exists,
        subcollections={"schemas": schemas},
    )
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace = "ws"
    catalog._dataset_doc_ref = lambda c, n: dataset_ref
    catalog.loaded = _loaded(with_snapshot, loaded_schema_id)
    catalog.load_dataset = lambda identifier: catalog.loaded
    return catalog, dataset_ref, schemas


def _declare(catalog, **overrides):
    arguments = {
        "source_column": "body",
        "column_name": "body_embedding",
        "column_type": "VECTOR(384)",
        "identity": "embedder/minilm-l6@1",
        "author": "alice",
    }
    arguments.update(overrides)
    return catalog.declare_embedding_column("coll.tbl", **arguments)


_PURPOSE = {"type": "vector_index", "describes": "body"}


# --- the stored key round-trips -------------------------------------------------


def test_reader_hands_back_a_stored_purpose():
    schema = relation_schema_from_stored(
        "coll.tbl",
        [
            _column(1, "body", "VARCHAR"),
            _column(2, "body_embedding", "VECTOR(384)", purpose=_PURPOSE),
        ],
    )

    assert schema.columns[0].purpose is None
    assert schema.columns[1].purpose == _PURPOSE
    assert schema.columns[1].type == "VECTOR(384)"


def test_writer_keeps_purpose_from_stored_dicts_and_omits_it_when_absent():
    catalog = object.__new__(OpteryxCatalog)

    cols = catalog._schema_to_columns(
        {
            "columns": [
                {"name": "body", "type": "VARCHAR"},
                {"name": "body_embedding", "type": "VECTOR(384)", "purpose": _PURPOSE},
            ]
        }
    )

    # Absent, not null: an ordinary column carries no `purpose` key at all.
    assert "purpose" not in cols[0]
    assert cols[1]["purpose"] == _PURPOSE
    assert cols[1]["type"] == "VECTOR(384)"


def test_writer_keeps_purpose_from_relation_schema_columns():
    catalog = object.__new__(OpteryxCatalog)

    # Duck-typed like an engine RelationSchema: `.columns` with `.name`,
    # `.column_type` and (for a ColumnDescriptor) `.purpose`.
    class _VectorType:
        category = SimpleNamespace(name="VECTOR")

        def __str__(self):
            return "VECTOR(384)"

    schema = SimpleNamespace(
        columns=[
            SimpleNamespace(name="body_embedding", column_type=_VectorType(), purpose=_PURPOSE),
            SimpleNamespace(name="title", column_type=None),
        ]
    )

    cols = catalog._schema_to_columns(schema)

    assert cols[0]["purpose"] == _PURPOSE
    assert cols[0]["type"] == "VECTOR(384)"
    assert "purpose" not in cols[1]


def test_alter_carries_an_existing_purpose_through_an_unrelated_change():
    catalog, dataset_ref, schemas = _catalog(
        _INITIAL + [_column(3, "body_embedding", "VECTOR(384)", purpose=_PURPOSE)]
    )
    dataset_ref._doc._data["next-field-id"] = 4

    sid = catalog.alter_dataset_schema("coll.tbl", rename={"id": "key"}, author="alice")

    columns = schemas.document(sid).get().to_dict()["columns"]
    assert columns[2]["purpose"] == _PURPOSE


# --- declare_embedding_column ---------------------------------------------------


def test_declare_on_a_written_dataset_takes_a_schema_snapshot_over_the_same_manifest():
    catalog, dataset_ref, schemas = _catalog(with_snapshot=True)
    store = catalog.loaded.catalog

    sid = _declare(catalog)

    # The pointer is NOT moved by a bare update: the commit's own document write
    # carries it, with the new snapshot and both properties, conditional on the
    # head snapshot the declaration was built against. The only bare update is the
    # field-id counter, advanced before the commit (which carries the stored one).
    assert dataset_ref.updated == {"next-field-id": 4}
    [snap] = store.snapshots
    [saved] = store.saved
    assert saved == {
        "current-snapshot-id": snap.snapshot_id,
        "current-schema-id": sid,
        "properties": {
            "other": "kept",
            "embedding_column": "body",
            "embedding_identity": "embedder/minilm-l6@1",
        },
        "expected": 1,
        # Named for the catalog to merge onto the STORED properties in the same
        # transaction - not written as the loaded map.
        "set_properties": {
            "embedding_column": "body",
            "embedding_identity": "embedder/minilm-l6@1",
        },
    }

    # Same files: the parent's manifest, reused - nothing written.
    assert snap.manifest_list == _SEED.manifest_list
    assert snap.schema_id == sid
    assert snap.parent_snapshot_id == 1
    assert snap.sequence_number == 2
    assert snap.operation_type == "schema"
    assert snap.user_created is False
    assert snap.author == "alice"
    assert snap.summary["total-records"] == 10
    assert snap.summary["total-data-files"] == 2
    assert snap.summary["total-files-size"] == 999
    assert snap.summary["added-records"] == 0
    assert snap.summary["added-data-files"] == 0
    assert snap.summary["deleted-records"] == 0
    # A schema change reads nothing: an empty receipt.
    assert snap.read_sources == []

    columns = schemas.document(sid).get().to_dict()["columns"]
    assert columns[-1]["purpose"] == _PURPOSE


def test_declare_refuses_when_the_schema_moved_underneath_it():
    catalog, dataset_ref, _ = _catalog(with_snapshot=True, loaded_schema_id="someone-elses")

    with pytest.raises(SnapshotRaceError):
        _declare(catalog)
    # Nothing published; the counter alone advanced (skipping an id is harmless).
    assert dataset_ref.updated == {"next-field-id": 4}
    assert catalog.loaded.catalog.saved == []


def test_declare_appends_the_column_and_sets_both_properties_in_one_update(capsys):
    catalog, dataset_ref, schemas = _catalog()

    sid = _declare(catalog)

    # No snapshot yet, so nothing to re-point: ONE update moves the schema
    # pointer and sets both properties - a reader never sees the column without
    # the identity it is pinned to.
    assert dataset_ref.updated == {
        "current-schema-id": sid,
        "next-field-id": 4,
        "properties.embedding_column": "body",
        "properties.embedding_identity": "embedder/minilm-l6@1",
    }

    columns = schemas.document(sid).get().to_dict()["columns"]
    assert [c["name"] for c in columns] == ["id", "body", "body_embedding"]
    # Existing columns keep their ids; the new one takes next-field-id.
    assert [c["id"] for c in columns] == [1, 2, 3]
    added = columns[2]
    assert added["type"] == "VECTOR(384)"
    assert added["purpose"] == _PURPOSE

    schema = relation_schema_from_stored("coll.tbl", columns)
    assert schema.columns[2].purpose == _PURPOSE
    assert schema.columns[2].nullable is True
    assert schema.columns[2].type == "VECTOR(384)"


def test_declare_accepts_a_column_type_object():
    catalog, _, schemas = _catalog()

    class _VectorType:
        category = SimpleNamespace(name="VECTOR")

        def __str__(self):
            return "VECTOR(768)"

    sid = _declare(catalog, column_type=_VectorType())

    assert schemas.document(sid).get().to_dict()["columns"][2]["type"] == "VECTOR(768)"


def test_declare_emits_audit_record(capsys):
    catalog, _, _ = _catalog()

    _declare(catalog)

    records = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert records[-1]["action"] == "declare_embedding_column"
    assert records[-1]["author"] == "alice"
    assert records[-1]["detail"] == {
        "column": "body_embedding",
        "source_column": "body",
        "column_type": "VECTOR(384)",
        "identity": "embedder/minilm-l6@1",
        "snapshot_id": None,
    }


@pytest.mark.parametrize(
    "column_type", ["VECTOR", "VARCHAR", "VECTOR(0)", "VECTOR(x)", "ARRAY<FLOAT32>"]
)
def test_declare_refuses_anything_but_a_vector_with_a_dimension(column_type):
    catalog, dataset_ref, _ = _catalog()

    with pytest.raises(ValueError, match="VECTOR"):
        _declare(catalog, column_type=column_type)
    assert dataset_ref.updated is None


def test_declare_refuses_a_second_embedding_column():
    catalog, dataset_ref, schemas = _catalog(
        _INITIAL + [_column(3, "body_embedding", "VECTOR(384)", purpose=_PURPOSE)]
    )

    with pytest.raises(ValueError, match="already has an embedding column"):
        _declare(catalog, column_name="other_embedding")
    assert dataset_ref.updated is None
    assert len(schemas.stream()) == 1


def test_declare_refuses_a_name_already_taken():
    catalog, dataset_ref, _ = _catalog(_INITIAL + [_column(3, "body_embedding", "VARCHAR")])

    with pytest.raises(ValueError, match="already has a column of that name"):
        _declare(catalog)
    assert dataset_ref.updated is None


def test_declare_refuses_a_source_column_that_does_not_exist():
    catalog, dataset_ref, _ = _catalog()

    with pytest.raises(ValueError, match="no column named 'summary'"):
        _declare(catalog, source_column="summary")
    assert dataset_ref.updated is None


def test_declare_refuses_an_empty_identity():
    catalog, dataset_ref, _ = _catalog()

    with pytest.raises(ValueError, match="identity"):
        _declare(catalog, identity="")
    assert dataset_ref.updated is None


def test_declare_on_a_missing_dataset_is_refused():
    catalog, dataset_ref, _ = _catalog(exists=False)

    with pytest.raises(DatasetNotFound):
        _declare(catalog)
    assert dataset_ref.updated is None
