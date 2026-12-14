"""`SimpleDataset.refresh_stale_statistics`: ANALYZE for only the files whose
manifest entries lack a statistic today's builders write (content profiles on
string columns, exact sums on integer ones), committed onto whatever the head
is when the reads finish (scripts/migrate_manifest_schema.py --refresh-statistics)."""

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))

from test_migrate_manifest_schema import _dataset
from test_migrate_manifest_schema import _old_layout

from opteryx_catalog.catalog import content_types
from opteryx_catalog.catalog.dataset import _entry_lacks_statistics
from opteryx_catalog.catalog.manifest import ParquetManifestEntryAccumulator
from opteryx_catalog.catalog.manifest import encode_parquet_manifest
from opteryx_catalog.catalog.manifest import manifest_needs_migration
from opteryx_catalog.catalog.manifest import read_manifest_rows
from opteryx_catalog.exceptions import ManifestRefreshError
from opteryx_catalog.exceptions import SnapshotRaceError

FIELD_IDS = {"id": 1, "s": 2}

needs_profiles = pytest.mark.skipif(
    content_types.profile_config() is None,
    reason="no tyran pattern set in this environment (put opteryx-core on PYTHONPATH)",
)


def _data_files(n=3):
    """(path -> parquet bytes, the current-builder entries for them)."""
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    files, entries = {}, []
    for i in range(n):
        morsel = Morsel()
        morsel.append_vector("id", vector_from_sequence([i, i + 1, i + 2], dtype="INTEGER"))
        morsel.append_vector(
            "s", vector_from_sequence([f"user{i}@example.com", None, "x"], dtype="VARCHAR")
        )
        data = write_parquet(morsel)
        path = f"mem://data/f{i}.parquet"
        files[path] = data
        acc = ParquetManifestEntryAccumulator(field_id_by_name=FIELD_IDS)
        acc.add(morsel)
        entries.append(acc.finish(path, len(data)).to_dict())
    return files, entries


def _stale(entry):
    """`entry` as a builder from before profiles and sums wrote it."""
    entry = dict(entry)
    entry["content_profiles"] = []
    entry["sums_hi"] = []
    entry["sums_lo"] = []
    return entry


def _typed_dataset(entries, files, old_layout=False):
    manifest = _old_layout(entries) if old_layout else encode_parquet_manifest(entries)
    dataset, mapping = _dataset(manifest)
    mapping.update(files)
    dataset.metadata.schemas[-1]["columns"] = [
        {"name": "id", "type": "INTEGER", "id": 1},
        {"name": "s", "type": "VARCHAR", "id": 2},
    ]
    return dataset, mapping


def _counting_reads(dataset):
    reads = []
    real = dataset.io.new_input

    def new_input(path):
        reads.append(path)
        return real(path)

    dataset.io.new_input = new_input
    return reads


def test_an_entry_missing_a_profile_or_a_sum_is_stale():
    _, (entry, *_) = _data_files(1)
    wanted = [(1, 0, "sum"), (2, 1, "profile")]
    assert not _entry_lacks_statistics(entry, wanted) or content_types.profile_config() is None
    assert _entry_lacks_statistics(_stale(entry), wanted)
    no_sum = dict(entry, sums_hi=[None, None])
    assert _entry_lacks_statistics(no_sum, [(1, 0, "sum")])
    unread = dict(entry, content_profiles=[[], [1, 0, 0, 0, 0]])
    assert _entry_lacks_statistics(unread, [(2, 1, "profile")])
    # An older readable version lacks only newer patterns: not re-read for them.
    older = dict(entry, content_profiles=[[], [2, 0, 0, 0, 0, 0, 1]])
    assert not _entry_lacks_statistics(older, [(2, 1, "profile")])
    # A column the file does not carry needs nothing; nor does an empty file.
    assert not _entry_lacks_statistics(dict(_stale(entry), field_ids=[1]), [(2, 1, "profile")])
    assert not _entry_lacks_statistics(dict(_stale(entry), record_count=0), wanted)


@needs_profiles
def test_only_stale_files_are_read_and_their_statistics_land():
    files, entries = _data_files()
    entries[0], entries[2] = _stale(entries[0]), _stale(entries[2])
    entries[2]["delete_file_path"] = "mem://metadata/deletes-2.parquet"
    entries[2]["deleted_record_count"] = 1
    dataset, mapping = _typed_dataset(entries, files)

    rows, stale = dataset.statistics_to_refresh()
    assert [r["file_path"] for r in stale] == ["mem://data/f0.parquet", "mem://data/f2.parquet"]

    reads = _counting_reads(dataset)
    snapshot_id = dataset.refresh_stale_statistics(agent="test", workers=2)
    assert snapshot_id is not None
    assert "mem://data/f1.parquet" not in reads

    snap = dataset.snapshot(None)
    assert snap.operation_type == "statistics-refresh"
    assert snap.timestamp_ms == 1234
    assert snap.summary["agent-committer"]["refreshed-files"] == 2
    after = read_manifest_rows(mapping[snap.manifest_list])
    assert [r["file_path"] for r in after] == [r["file_path"] for r in rows]
    for row in after:
        assert row["content_profiles"][1][0] == content_types.VERSION
        assert row["sums_hi"][0] is not None
    # Merge-on-read deletes come from the head's entry, never the data file.
    assert after[2]["delete_file_path"] == "mem://metadata/deletes-2.parquet"
    assert after[2]["deleted_record_count"] == 1
    assert dataset.statistics_to_refresh()[1] == []


@needs_profiles
def test_an_old_layout_with_stale_files_comes_out_current():
    files, entries = _data_files()
    entries = [_stale(e) for e in entries]
    dataset, mapping = _typed_dataset(entries, files, old_layout=True)
    dataset.refresh_stale_statistics(agent="test", workers=1)
    assert not manifest_needs_migration(mapping[dataset.snapshot(None).manifest_list])


def test_nothing_stale_falls_back_to_the_layout_migration():
    files, entries = _data_files()
    dataset, _ = _typed_dataset(entries, files)
    if dataset.statistics_to_refresh()[1]:
        pytest.skip("no tyran: every string column reads as stale here")
    assert dataset.refresh_stale_statistics(agent="test") is None
    assert dataset.catalog.saved == 0


@needs_profiles
def test_an_unreadable_file_commits_nothing():
    files, entries = _data_files()
    entries = [_stale(e) for e in entries]
    del files["mem://data/f1.parquet"]
    dataset, _ = _typed_dataset(entries, files)
    with pytest.raises(ManifestRefreshError, match="1 of 3"):
        dataset.refresh_stale_statistics(agent="test", workers=2)
    assert dataset.catalog.saved == 0
    assert dataset.snapshot(None).snapshot_id == 1


@needs_profiles
def test_a_lost_race_recommits_on_the_new_head_without_rereading(monkeypatch):
    files, entries = _data_files()
    stale_entries = [_stale(entries[0]), entries[1], entries[2]]
    dataset, mapping = _typed_dataset(stale_entries, files)

    # The winner of the race: another commit that dropped f2 and added f3.
    extra_files, extra = _data_files(4)
    mapping["mem://data/f3.parquet"] = extra_files["mem://data/f3.parquet"]
    mapping["mem://metadata/manifest-winner.parquet"] = encode_parquet_manifest(
        [stale_entries[0], entries[1], extra[3]]
    )
    winner = dataset.snapshot(None).__class__(
        snapshot_id=2,
        timestamp_ms=5678,
        author="writer",
        operation_type="append",
        parent_snapshot_id=1,
        manifest_list="mem://metadata/manifest-winner.parquet",
        summary={},
    )

    from opteryx_catalog.catalog.dataset import SimpleDataset

    published = []
    real_publish = SimpleDataset._publish

    def _publish(self, snap):
        if not published:
            published.append("lost")
            raise SnapshotRaceError("lost")
        published.append(snap.snapshot_id)
        return real_publish(self, snap)

    def load_dataset(identifier):
        fresh, _ = _typed_dataset([], {})
        fresh.io = dataset.io
        fresh.catalog = dataset.catalog
        fresh.metadata.snapshots.append(winner)
        fresh.metadata.current_snapshot_id = 2
        return fresh

    monkeypatch.setattr(SimpleDataset, "_publish", _publish)
    dataset.catalog.load_dataset = load_dataset
    reads = _counting_reads(dataset)

    snapshot_id = dataset.refresh_stale_statistics(agent="test", workers=1)
    assert published[0] == "lost" and published[1] == snapshot_id
    assert [p for p in reads if p.startswith("mem://data/")] == ["mem://data/f0.parquet"]

    snap = next(s for s in dataset.metadata.snapshots if s.snapshot_id == snapshot_id)
    assert snap.parent_snapshot_id == 2
    after = read_manifest_rows(mapping[snap.manifest_list])
    assert [r["file_path"] for r in after] == [
        "mem://data/f0.parquet",
        "mem://data/f1.parquet",
        "mem://data/f3.parquet",
    ]
    assert after[0]["content_profiles"][1][0] == content_types.VERSION


class _DiskIO:
    """A no-argument IO over local paths: what a process-pool worker builds for
    itself from `type(dataset.io)`, as it builds `GcsFileIO()` in production."""

    def new_input(self, path):
        class _In:
            def open(self_inner):
                return open(path, "rb")

        return _In()


@needs_profiles
def test_the_process_pool_reads_through_its_own_io(tmp_path):
    files, entries = _data_files()
    moved = []
    for entry in entries:
        local = tmp_path / entry["file_path"].rsplit("/", 1)[1]
        local.write_bytes(files[entry["file_path"]])
        moved.append(dict(_stale(entry), file_path=str(local)))
    dataset, mapping = _typed_dataset(moved, {})

    snapshot_id = dataset.refresh_stale_statistics(
        agent="test", workers=2, processes=True, worker_io=_DiskIO
    )
    assert snapshot_id is not None
    after = read_manifest_rows(mapping[dataset.snapshot(None).manifest_list])
    assert [r["file_path"] for r in after] == [e["file_path"] for e in moved]
    assert all(r["content_profiles"][1][0] == content_types.VERSION for r in after)


@needs_profiles
def test_the_byte_budget_bounds_files_in_flight():
    import threading

    files, entries = _data_files(4)
    dataset, _ = _typed_dataset([_stale(e) for e in entries], files)
    lock = threading.Lock()
    state = {"now": 0, "peak": 0}
    real = dataset.io.new_input

    def new_input(path):
        if path.startswith("mem://data/"):
            with lock:
                state["now"] += 1
                state["peak"] = max(state["peak"], state["now"])
            import time

            time.sleep(0.05)
            with lock:
                state["now"] -= 1
        return real(path)

    dataset.io.new_input = new_input
    one_file = max(int(e["file_size_in_bytes"]) for e in entries)
    assert dataset.refresh_stale_statistics(agent="test", workers=4, max_inflight_bytes=one_file)
    assert state["peak"] == 1


def test_a_binary_column_without_a_profile_is_not_stale():
    """The builder yields no profile for most binary values, so a refreshed
    file still has none; counting it stale re-reads it on every run."""
    files, (entry,) = _data_files(1)
    dataset, _ = _typed_dataset([dict(entry, content_profiles=[[], []])], files)
    dataset.metadata.schemas[-1]["columns"][1]["type"] = "VARBINARY"
    assert dataset.statistics_to_refresh()[1] == []
