"""`SimpleDataset.migrate_manifest_schema`: one deliberate re-encode of a manifest
in an older encoder's layout, so the next commit can append to it instead of
decoding it whole in whichever service commits (scripts/migrate_manifest_schema.py)."""

import io

import pytest

from opteryx_catalog.catalog.dataset import SimpleDataset
from opteryx_catalog.catalog.manifest import ParquetManifestEntryAccumulator
from opteryx_catalog.catalog.manifest import _manifest_schema
from opteryx_catalog.catalog.manifest import append_manifest_entries
from opteryx_catalog.catalog.manifest import current_manifest_schema
from opteryx_catalog.catalog.manifest import encode_parquet_manifest
from opteryx_catalog.catalog.manifest import manifest_needs_migration
from opteryx_catalog.catalog.manifest import read_manifest_rows
from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.catalog.metadata import Snapshot
from opteryx_catalog.opteryx_catalog import OpteryxCatalog


class _MemInput:
    def __init__(self, data):
        self._data = data

    def open(self):
        return io.BytesIO(self._data)


class _MemIO:
    def __init__(self, mapping):
        self.mapping = mapping

    def new_input(self, path):
        return _MemInput(self.mapping[path])

    def new_output(self, path):
        mapping = self.mapping

        class _Out:
            def __init__(self):
                self._buf = io.BytesIO()

            def create(self):
                return self

            def write(self, data):
                self._buf.write(data)

            def close(self):
                mapping[path] = self._buf.getvalue()

        return _Out()


class _Catalog:
    def __init__(self, io):
        self.io = io
        self.saved = 0

    write_manifest_bytes = OpteryxCatalog.write_manifest_bytes
    write_parquet_manifest = OpteryxCatalog.write_parquet_manifest

    def save_dataset_metadata(self, identifier, metadata, **kwargs):
        self.saved += 1


def _entries(n=3):
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    out = []
    for i in range(n):
        morsel = Morsel()
        morsel.append_vector("id", vector_from_sequence([i, i + 1, i + 2], dtype="INTEGER"))
        morsel.append_vector("s", vector_from_sequence([f"v{i}", None, "x"], dtype="VARCHAR"))
        acc = ParquetManifestEntryAccumulator(field_id_by_name={"id": 1, "s": 2})
        acc.add(morsel)
        entry = acc.finish(f"mem://data/f{i}.parquet", 100 + i).to_dict()
        if i == 1:
            entry["delete_file_path"] = "mem://metadata/deletes-1.parquet"
            entry["deleted_record_count"] = 1
        out.append(entry)
    return out


def _old_layout(entries) -> bytes:
    """`entries` as the encoder wrote them before sums_hi / sums_lo existed."""
    from rugo.parquet import read_parquet
    from rugo.parquet import write_parquet

    from opteryx_catalog.iops.fileio import WRITE_PARQUET_OPTIONS

    with read_parquet(encode_parquet_manifest(entries)) as reader:
        (morsel,) = list(reader)
    keep = [
        n for n in morsel.column_names if n not in (b"sums_hi", b"sums_lo", "sums_hi", "sums_lo")
    ]
    return write_parquet(morsel.select(keep), **WRITE_PARQUET_OPTIONS)


def _dataset(manifest: bytes):
    mapping = {"mem://metadata/manifest-old.parquet": manifest}
    meta = DatasetMetadata(
        dataset_identifier="tests_temp.migrate", location="mem://", schema=None, properties={}
    )
    meta.schemas.append({"schema_id": "s1", "columns": [{"name": "id"}, {"name": "s"}]})
    meta.current_schema_id = "s1"
    parent = Snapshot(
        snapshot_id=1,
        timestamp_ms=1234,
        author="loader",
        manifest_list="mem://metadata/manifest-old.parquet",
        summary={"total-data-files": 3, "total-records": 9, "added-records": 3},
    )
    meta.snapshots.append(parent)
    meta.current_snapshot_id = 1
    dataset = SimpleDataset(identifier="tests_temp.migrate", _metadata=meta)
    dataset.io = _MemIO(mapping)
    dataset.catalog = _Catalog(dataset.io)
    return dataset, mapping


def test_the_probe_layout_is_the_layout_real_entries_encode():
    assert current_manifest_schema() == _manifest_schema(encode_parquet_manifest(_entries()))


def test_an_old_layout_manifest_cannot_be_appended_to():
    old = _old_layout(_entries())
    assert manifest_needs_migration(old)
    assert append_manifest_entries(old, _entries(1)) is None


def test_migration_carries_every_row_and_makes_the_manifest_appendable():
    entries = _entries()
    dataset, mapping = _dataset(_old_layout(entries))
    before = read_manifest_rows(mapping["mem://metadata/manifest-old.parquet"])

    snapshot_id = dataset.migrate_manifest_schema(agent="test")

    assert snapshot_id is not None
    snap = dataset.snapshot(None)
    assert snap.snapshot_id == snapshot_id
    assert snap.operation_type == "statistics-refresh"
    assert snap.user_created is False
    assert snap.timestamp_ms == 1234  # time travel answers as before
    assert snap.summary["total-records"] == 9
    assert snap.summary["added-records"] == 0
    assert snap.summary["agent-committer"]["action"] == "manifest-schema-migration"
    assert dataset.catalog.saved == 1

    migrated = mapping[snap.manifest_list]
    assert not manifest_needs_migration(migrated)
    after = read_manifest_rows(migrated)
    assert len(after) == len(before)
    for old_row, new_row in zip(before, after):
        for field, value in old_row.items():
            assert new_row[field] == value, field
        # what the old layout lacked reads as "not computed"
        assert not new_row["sums_hi"]
    assert after[1]["delete_file_path"] == "mem://metadata/deletes-1.parquet"
    assert append_manifest_entries(migrated, _entries(1)) is not None


def test_a_current_manifest_is_left_alone():
    dataset, mapping = _dataset(encode_parquet_manifest(_entries()))
    assert dataset.migrate_manifest_schema(agent="test") is None
    assert dataset.metadata.current_snapshot_id == 1
    assert dataset.catalog.saved == 0
    assert len(mapping) == 1


def test_a_lost_race_publishes_nothing():
    from opteryx_catalog.exceptions import SnapshotRaceError

    dataset, _ = _dataset(_old_layout(_entries()))

    def _race(*args, **kwargs):
        raise SnapshotRaceError("another writer moved the pointer")

    dataset.catalog.save_dataset_metadata = _race
    with pytest.raises(SnapshotRaceError):
        dataset.migrate_manifest_schema(agent="test")


def _script():
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).parent.parent / "scripts" / "migrate_manifest_schema.py"
    spec = importlib.util.spec_from_file_location("migrate_manifest_schema", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Loader:
    """A catalog whose load_dataset hands back the same dataset, and loses the
    first `races` pointer swaps to another writer."""

    def __init__(self, dataset, races=0):
        from opteryx_catalog.exceptions import SnapshotRaceError

        self.dataset = dataset
        self.loads = 0
        saved = dataset.catalog.save_dataset_metadata
        remaining = [races]

        def _save(*args, **kwargs):
            if remaining[0]:
                remaining[0] -= 1
                dataset.metadata.snapshots.pop()  # the losing commit's snapshot
                dataset.metadata.current_snapshot_id = 1
                raise SnapshotRaceError("lost")
            return saved(*args, **kwargs)

        dataset.catalog.save_dataset_metadata = _save

    def load_dataset(self, identifier):
        self.loads += 1
        return self.dataset


def test_the_script_dry_run_writes_nothing_and_reports_the_size():
    dataset, mapping = _dataset(_old_layout(_entries()))
    outcome, size = _script()._migrate_one(_Loader(dataset), "tests_temp.migrate", apply=False)
    assert outcome == "would-migrate"
    assert size == len(mapping["mem://metadata/manifest-old.parquet"])
    assert dataset.metadata.current_snapshot_id == 1


def test_the_script_retries_a_lost_race_then_migrates():
    dataset, _ = _dataset(_old_layout(_entries()))
    loader = _Loader(dataset, races=1)
    outcome, _ = _script()._migrate_one(loader, "tests_temp.migrate", apply=True)
    assert isinstance(outcome, int)
    assert loader.loads == 2
    assert not manifest_needs_migration(dataset.io.mapping[dataset.snapshot(None).manifest_list])
    # a re-run is a no-op
    assert _script()._migrate_one(loader, "tests_temp.migrate", apply=True)[0] == "current"


def test_the_script_never_lists_clickbench_hits():
    script = _script()

    class _Catalog:
        def list_collections(self):
            return ["clickbench"]

        def list_datasets(self, collection):
            return ["hits", "hits_rugo"]

    found = script._datasets(None, lambda ws: _Catalog(), ["benchmarks"], set())
    assert found == []
