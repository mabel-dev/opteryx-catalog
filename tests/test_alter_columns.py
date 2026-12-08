"""`SimpleDataset.alter_columns` - the file half of ALTER TABLE ... ADD/DROP/
RENAME/ALTER COLUMN.

`test_alter_dataset_schema.py` covers the schema document. This covers what
happens to the DATA: every current file is rewritten to the new shape and
committed as a new snapshot, and - the property the whole design exists for -
the columns that are not changing are copied byte-for-byte rather than decoded
and re-encoded.

Real parquet files are used throughout, written and patched by rugo, with an
in-memory FileIO standing in for GCS. A test that patched a fabricated byte
string would prove nothing about the operation that matters.
"""

from __future__ import annotations

import pytest

from opteryx_catalog.catalog.dataset import SimpleDataset
from opteryx_catalog.catalog.metadata import DatasetMetadata

# The rewrite is rugo's `patch_columns`; without it the capability genuinely is
# not present, and `alter_columns` says so rather than degrading. Skipping is
# the honest report for that environment - these tests would be asserting the
# behaviour of a dependency that is not installed.
pytest.importorskip("rugo.parquet")
if not hasattr(__import__("rugo.parquet", fromlist=["parquet"]), "patch_columns"):
    pytest.skip(
        "this rugo has no parquet.patch_columns - column DDL needs a newer rugo",
        allow_module_level=True,
    )


# --- in-memory storage --------------------------------------------------------


class _Input:
    def __init__(self, store, path):
        self._store = store
        self._path = path

    def open(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self):
        return self._store[self._path]


class _Output:
    def __init__(self, store, path):
        self._store = store
        self._path = path

    def create(self):
        return self

    def write(self, data):
        self._store[self._path] = data

    def close(self):
        pass


class _MemoryIO:
    def __init__(self, store):
        self.store = store

    def new_input(self, path):
        if path not in self.store:
            raise FileNotFoundError(path)
        return _Input(self.store, path)

    def new_output(self, path):
        return _Output(self.store, path)


class _FakeCatalog:
    """Records the schema call and stands in for the manifest/snapshot writes."""

    workspace = "ws"

    def __init__(self):
        self.altered = None
        self.manifests = []

    def alter_dataset_schema(
        self, identifier, add=None, drop=None, rename=None, retype=None, author=None
    ):
        self.altered = {
            "identifier": identifier,
            "add": add,
            "drop": drop,
            "rename": rename,
            "retype": retype,
            "author": author,
        }
        return "schema-2"

    def add_dataset_columns(self, identifier, add, author=None, commit_message=None):
        self.added = {"identifier": identifier, "add": add, "author": author}
        return "schema-added"

    def write_parquet_manifest(self, snapshot_id, entries, dataset_location):
        self.manifests.append(entries)
        return f"{dataset_location}/metadata/manifest-{snapshot_id}.parquet"

    def write_manifest_bytes(self, snapshot_id, data, dataset_location):
        from opteryx_catalog.catalog.manifest import read_manifest_rows

        self.manifests.append(read_manifest_rows(data))
        return f"{dataset_location}/metadata/manifest-{snapshot_id}.parquet"

    def save_snapshot(self, identifier, snapshot):
        pass

    def save_dataset_metadata(self, identifier, metadata, **kwargs):
        pass


# --- fixtures -----------------------------------------------------------------


def _write_source(rows=200, bloom_filters=True):
    """A real multi-column parquet file, written by rugo's own writer."""
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    morsel = Morsel.from_vectors(
        ["id", "small", "label"],
        [
            vector_from_sequence(list(range(rows)), dtype="INT64"),
            vector_from_sequence([(i % 600) - 300 for i in range(rows)], dtype="INT16"),
            vector_from_sequence([f"r{i % 7}" for i in range(rows)], dtype="VARCHAR"),
        ],
    )
    return write_parquet(morsel, compression="zstd", bloom_filters=bloom_filters)


def _donor(name, value, sql_type):
    """A one-column, one-row donor, exactly as the query engine builds one."""
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    morsel = Morsel.from_vectors([name], [vector_from_sequence([value], dtype=sql_type)])
    return write_parquet(morsel, compression="none", bloom_filters=False, dictionary=False)


def _pages(raw):
    """The encoded pages of a parquet file, and nothing else."""
    assert raw[:4] == b"PAR1" and raw[-4:] == b"PAR1"
    footer_len = int.from_bytes(raw[-8:-4], "little")
    return raw[4 : len(raw) - 8 - footer_len]


def _read(raw):
    """Column values, read the way the catalog itself reads parquet - through
    draken vectors, not arrow. The catalog has no pyarrow dependency and its
    tests must not introduce one."""
    from rugo.parquet import read_parquet

    out = {}
    with read_parquet(raw) as reader:
        for morsel in reader:
            for name in morsel.column_names:
                key = name.decode("utf-8") if isinstance(name, (bytes, bytearray)) else name
                out.setdefault(key, []).extend(morsel.column(name).to_pylist())
    return out


@pytest.fixture
def dataset():
    """A dataset with two real data files, over in-memory storage."""
    store = {}
    catalog = _FakeCatalog()
    location = "mem://ws/coll/tbl"
    paths = []
    for i in range(2):
        path = f"{location}/data/seed-{i}.parquet"
        store[path] = _write_source()
        paths.append(path)

    meta = DatasetMetadata(
        dataset_identifier="coll.tbl", location=location, schema=None, properties={}
    )
    ds = SimpleDataset(identifier="coll.tbl", _metadata=meta)
    ds.catalog = catalog
    ds.io = _MemoryIO(store)
    # The manifest lookup is what alter_columns reads the current file list
    # from; the surrounding snapshot machinery is exercised by its own tests.
    ds._parent_manifest_entries = lambda snap: [{"file_path": p} for p in paths]
    ds.snapshot = lambda *a, **k: type("S", (), {"manifest_list": "m", "summary": {}})()
    committed = {}

    # The commit is stubbed, but its PROVENANCE arguments are captured rather
    # than swallowed: `alter_columns` has to send an empty receipt (it read
    # this dataset's own files and nothing in the catalog) and
    # `preserves_sources` (a column change is not a change of origin), and a
    # stub that quietly accepted anything would let either regress unseen.
    def _commit(files, author=None, commit_message=None, **provenance):
        committed.update(files=files, author=author, **provenance)

    ds.truncate_and_add_files = _commit
    return ds, store, catalog, paths, committed


# --- the load-bearing property ------------------------------------------------


def test_rename_does_not_touch_a_single_data_byte(dataset):
    """A rename implemented by decode-and-rewrite would return equal VALUES and
    different BYTES, and would pass every value test in this file."""
    ds, store, _catalog, paths, committed = dataset
    before = _pages(store[paths[0]])

    ds.alter_columns(rename={"label": "name"}, author="alice")

    patched = store[committed["files"][0]]
    assert _pages(patched) == before
    assert set(_read(patched)) == {"id", "small", "name"}


def test_drop_does_not_carry_the_dropped_columns_pages(dataset):
    """Dropping the LAST column leaves the earlier chunks exactly where they
    were, so the new page region is a byte-for-byte PREFIX of the old."""
    ds, store, _catalog, paths, committed = dataset
    # Bloom filters are written AFTER the column chunks, one per column, so
    # dropping a column also drops its bloom filter from the middle of that
    # tail and the region is no longer a prefix. The prefix property is about
    # the chunks, so the source is written without them.
    store[paths[0]] = _write_source(bloom_filters=False)
    before = _pages(store[paths[0]])

    ds.alter_columns(drop=["label"], author="alice")

    after = _pages(store[committed["files"][0]])
    assert len(after) < len(before)
    assert before.startswith(after)


def test_add_backfills_and_leaves_existing_pages_alone(dataset):
    ds, store, _catalog, paths, committed = dataset
    before = _pages(store[paths[0]])

    ds.alter_columns(
        add=[{"name": "flag", "type": "BOOL", "donor": _donor("flag", True, "BOOL")}],
        author="alice",
    )

    patched = store[committed["files"][0]]
    assert _pages(patched).startswith(before), "existing pages were re-encoded"
    values = _read(patched)
    assert set(values["flag"]) == {True}
    assert len(values["flag"]) == 200


def test_add_without_a_value_backfills_null(dataset):
    ds, store, _catalog, _paths, committed = dataset

    ds.alter_columns(
        add=[{"name": "note", "type": "VARCHAR", "donor": _donor("note", None, "VARCHAR")}],
        author="alice",
    )

    values = _read(store[committed["files"][0]])
    assert values["note"] == [None] * 200


def test_retype_preserves_the_values(dataset):
    ds, store, _catalog, paths, committed = dataset
    before = _read(store[paths[0]])

    ds.alter_columns(
        retype={"small": {"type": "INT64", "donor": _donor("small", 1, "INT64")}},
        author="alice",
    )

    after = _read(store[committed["files"][0]])
    assert after["small"] == before["small"]
    assert after["id"] == before["id"] and after["label"] == before["label"]


# --- every file, new paths, correct sequencing --------------------------------


def test_every_current_file_is_rewritten(dataset):
    """A single-file implementation passes the tests above and fails here."""
    ds, _store, _catalog, paths, committed = dataset

    ds.alter_columns(drop=["label"], author="alice")

    assert len(committed["files"]) == len(paths) == 2


def test_the_source_files_are_left_byte_for_byte_alone(dataset):
    """Older snapshots still point at them. Mutating one in place would make a
    snapshot start answering with a shape it was never written under."""
    ds, store, _catalog, paths, committed = dataset
    frozen = {p: store[p] for p in paths}

    ds.alter_columns(drop=["label"], rename={"id": "key"}, author="alice")

    for path, contents in frozen.items():
        assert store[path] == contents
    assert not set(committed["files"]) & set(paths), "a patched file reused a source path"


def test_the_schema_is_recorded_with_the_donors_stripped(dataset):
    """Donors describe the files; the catalog stores columns. A donor reaching
    the schema document would put a parquet file in Firestore."""
    ds, _store, catalog, _paths, _committed = dataset

    ds.alter_columns(
        drop=["label"],
        rename={"id": "key"},
        add=[{"name": "flag", "type": "BOOL", "donor": _donor("flag", True, "BOOL")}],
        author="alice",
    )

    assert catalog.altered["drop"] == ["label"]
    assert catalog.altered["rename"] == {"id": "key"}
    assert catalog.altered["add"] == [{"name": "flag", "type": "BOOL"}]
    assert catalog.altered["author"] == "alice"


def test_the_schema_lands_before_the_snapshot(dataset):
    """Manifest entries are keyed by field id, resolved against the CURRENT
    schema - so the schema has to be the new one by the time files are added."""
    ds, _store, catalog, _paths, _committed = dataset
    order = []
    real_alter = catalog.alter_dataset_schema
    ds.truncate_and_add_files = lambda files, author=None, commit_message=None, **provenance: (
        order.append("snapshot")
    )

    def _record(*args, **kwargs):
        order.append("schema")
        return real_alter(*args, **kwargs)

    catalog.alter_dataset_schema = _record

    ds.alter_columns(drop=["label"], author="alice")

    assert order == ["schema", "snapshot"]
    assert ds.metadata.current_schema_id == "schema-2"


def test_all_four_operations_compose(dataset):
    ds, store, _catalog, paths, committed = dataset
    before = _read(store[paths[0]])

    ds.alter_columns(
        drop=["label"],
        rename={"id": "key"},
        retype={"small": {"type": "INT64", "donor": _donor("small", 1, "INT64")}},
        add=[{"name": "flag", "type": "BOOL", "donor": _donor("flag", True, "BOOL")}],
        author="alice",
    )

    values = _read(store[committed["files"][0]])
    assert set(values) == {"key", "small", "flag"}
    assert values["key"] == before["id"]
    assert values["small"] == before["small"]
    assert set(values["flag"]) == {True}


# --- refusals -----------------------------------------------------------------


def test_an_author_is_required(dataset):
    ds, _store, _catalog, _paths, _committed = dataset

    with pytest.raises(ValueError, match="author"):
        ds.alter_columns(drop=["label"], author=None)


def test_a_call_with_no_changes_is_refused(dataset):
    ds, _store, _catalog, _paths, _committed = dataset

    with pytest.raises(ValueError, match="no changes"):
        ds.alter_columns(author="alice")


def test_an_add_without_a_donor_is_a_schema_update(dataset):
    """No donor means nothing to write into the files: the catalog publishes a new
    schema over the same files and NO file is read or written (architect,
    2026-12-07)."""
    ds, store, catalog, _paths, committed = dataset
    before = dict(store)

    sid = ds.alter_columns(add=[{"name": "flag", "type": "BOOL"}], author="alice")

    assert sid == "schema-added"
    assert catalog.added == {
        "identifier": "coll.tbl",
        "add": [{"name": "flag", "type": "BOOL"}],
        "author": "alice",
    }
    assert catalog.altered is None
    assert committed == {}
    assert store == before


def test_an_add_without_a_donor_alongside_another_change_is_refused(dataset):
    """Only a pure ADD is a schema update; mixed with a change that rewrites the
    files, the added column still needs its donor to be written into them."""
    ds, _store, _catalog, _paths, _committed = dataset

    with pytest.raises(ValueError, match="no donor"):
        ds.alter_columns(add=[{"name": "flag", "type": "BOOL"}], drop=["label"], author="alice")


def test_a_retype_without_a_donor_is_refused(dataset):
    ds, _store, _catalog, _paths, _committed = dataset

    with pytest.raises(ValueError, match="no donor"):
        ds.alter_columns(retype={"small": {"type": "INT64"}}, author="alice")


def test_an_unreadable_file_stops_the_whole_operation(dataset):
    """Committing a schema whose files were never rewritten would leave the
    dataset describing a shape its data does not have."""
    ds, store, catalog, paths, _committed = dataset
    del store[paths[1]]

    from opteryx_catalog.exceptions import AddFilesReadError

    with pytest.raises(AddFilesReadError, match="Refusing"):
        ds.alter_columns(drop=["label"], author="alice")

    assert catalog.altered is None, "the schema was changed despite the failure"


def test_a_bad_column_name_is_refused_before_any_file_is_rewritten(dataset):
    """The catalog validates the change too, but only after the files are
    written. Catching it here means a typo costs nothing and reports the COLUMN,
    not a parquet-level message, and leaves no rewritten files behind."""
    ds, store, catalog, _paths, committed = dataset
    ds.schema = lambda *a, **k: type(
        "S", (), {"columns": [type("C", (), {"name": n})() for n in ("id", "small", "label")]}
    )()
    before = dict(store)

    with pytest.raises(ValueError, match="no column named 'nope'"):
        ds.alter_columns(drop=["nope"], author="alice")

    assert store == before, "files were rewritten despite the refusal"
    assert catalog.altered is None
    assert not committed


def test_a_colliding_rename_is_refused_before_any_file_is_rewritten(dataset):
    ds, store, catalog, _paths, _committed = dataset
    ds.schema = lambda *a, **k: type(
        "S", (), {"columns": [type("C", (), {"name": n})() for n in ("id", "small", "label")]}
    )()
    before = dict(store)

    with pytest.raises(ValueError, match="two columns called 'small'"):
        ds.alter_columns(rename={"label": "small"}, author="alice")

    assert store == before
    assert catalog.altered is None


def test_a_column_change_keeps_the_datasets_provenance(dataset):
    """A shape change is not a change of origin. `truncate_and_add_files` is a
    REWRITE, and a rewrite replaces the standing source list - so without
    `preserves_sources` a rename would delete a true record of what the data
    was built from. The empty receipt is the other half: this read the
    dataset's own files and no catalog relation, which is a fact worth
    stating rather than leaving unreported."""
    ds, _store, _catalog, _paths, committed = dataset

    ds.alter_columns(rename={"label": "name"}, author="alice")

    assert committed["read_sources"] == []
    assert committed["preserves_sources"] is True


# --- files that predate a column the schema has -------------------------------
#
# `declare_embedding_column` adds a column to the SCHEMA and rewrites no file, so
# files written before it lack the column (readers NULL-fill it). Dropping,
# renaming or retyping that column changes nothing in such a file; the patcher
# refuses a name it cannot find, so each file is handed only the changes to
# columns it holds.


def _write_with_embedding(rows=200):
    """A file written AFTER the declaration: it carries the embedding column."""
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    morsel = Morsel.from_vectors(
        ["id", "small", "label", "label_embedding"],
        [
            vector_from_sequence(list(range(rows)), dtype="INT64"),
            vector_from_sequence([(i % 600) - 300 for i in range(rows)], dtype="INT16"),
            vector_from_sequence([f"r{i % 7}" for i in range(rows)], dtype="VARCHAR"),
            vector_from_sequence([i % 5 for i in range(rows)], dtype="INT32"),
        ],
    )
    return write_parquet(morsel, compression="zstd")


def _declared(dataset, with_post_declaration_file=True):
    """`dataset` whose schema has `label_embedding`; file 0 predates it."""
    from opteryx_catalog.catalog.dataset import RelationSchema
    from opteryx_catalog.catalog.dataset import SchemaColumn

    ds, store, catalog, paths, committed = dataset
    if with_post_declaration_file:
        store[paths[1]] = _write_with_embedding()
    names = ["id", "small", "label", "label_embedding"]
    ds.schema = lambda *a, **k: RelationSchema(
        name="coll.tbl", columns=[SchemaColumn(name=n, type="VARCHAR") for n in names]
    )
    return ds, store, catalog, paths, committed


def test_drop_of_a_column_an_older_file_lacks_carries_that_file_unchanged(dataset):
    ds, store, catalog, paths, committed = _declared(dataset)
    before = store[paths[0]]

    ds.alter_columns(drop=["label_embedding"], author="alice")

    assert catalog.altered["drop"] == ["label_embedding"]
    old, new = (store[p] for p in committed["files"])
    # The file that never had the column: same bytes, at a NEW path.
    assert old == before
    assert not set(committed["files"]) & set(paths)
    # The file that had it: dropped.
    assert set(_read(new)) == {"id", "small", "label"}


def test_drop_when_no_file_has_the_column_yet(dataset):
    """The opteryx-core repro: declare on a table written before, then drop -
    every file predates the column."""
    ds, store, catalog, paths, committed = _declared(dataset, with_post_declaration_file=False)
    frozen = [store[p] for p in paths]

    ds.alter_columns(drop=["label_embedding"], author="alice")

    assert [store[p] for p in committed["files"]] == frozen
    assert catalog.altered["drop"] == ["label_embedding"]


def test_rename_of_a_column_an_older_file_lacks(dataset):
    ds, store, _catalog, paths, committed = _declared(dataset)
    before = store[paths[0]]

    ds.alter_columns(rename={"label_embedding": "vec"}, author="alice")

    old, new = (store[p] for p in committed["files"])
    assert old == before
    assert set(_read(new)) == {"id", "small", "label", "vec"}


def test_retype_of_a_column_an_older_file_lacks(dataset):
    ds, store, _catalog, paths, committed = _declared(dataset)
    before = store[paths[0]]

    ds.alter_columns(
        retype={
            "label_embedding": {"type": "INT64", "donor": _donor("label_embedding", 1, "INT64")}
        },
        author="alice",
    )

    old, new = (store[p] for p in committed["files"])
    assert old == before
    assert _read(new)["label_embedding"] == [i % 5 for i in range(200)]


def test_other_changes_still_apply_to_a_file_lacking_one_column(dataset):
    """Only the changes to the missing column are skipped for that file."""
    ds, store, _catalog, _paths, committed = _declared(dataset)

    ds.alter_columns(drop=["label_embedding", "label"], rename={"id": "key"}, author="alice")

    for path in committed["files"]:
        assert set(_read(store[path])) == {"key", "small"}


def test_a_column_missing_from_the_schema_is_still_refused(dataset):
    ds, store, catalog, _paths, committed = _declared(dataset)
    files_before = dict(store)

    with pytest.raises(ValueError, match="no column named 'nothing'"):
        ds.alter_columns(drop=["nothing"], author="alice")

    assert store == files_before
    assert catalog.altered is None
    assert committed == {}


def test_unset_properties_ride_the_commit(dataset):
    """`drop_embedding_column`: the properties go in the same commit as the column."""
    ds, _store, _catalog, _paths, committed = _declared(dataset)

    ds.alter_columns(
        drop=["label_embedding"],
        author="alice",
        unset_properties=("embedding_column", "embedding_identity"),
    )

    assert committed["unset_properties"] == ("embedding_column", "embedding_identity")
