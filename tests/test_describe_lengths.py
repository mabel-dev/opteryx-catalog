"""`describe()` merges the manifest's per-file value lengths for text columns.

Every data file's manifest entry records the shortest and longest value of each
string column (`min_lengths`/`max_lengths`, bytes, from the writer's
`char_class_stats()` pass). `describe()` used to drop them; these tests pin how
they merge across files and when the answer has to be "unknown" instead.
"""

import io
from itertools import count

from opteryx_catalog.catalog.dataset import SimpleDataset
from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.catalog.metadata import Snapshot

_manifest_paths = count()


class _MemInput:
    def __init__(self, data: bytes):
        self._data = data

    def open(self):
        return io.BytesIO(self._data)


class _MemIO:
    def __init__(self, mapping: dict):
        self._mapping = mapping

    def new_input(self, path: str):
        return _MemInput(self._mapping[path])


def _manifest_bytes(columns: dict) -> bytes:
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    morsel = Morsel()
    for name, (values, dtype) in columns.items():
        morsel.append_vector(name, vector_from_sequence(values, dtype=dtype))
    return write_parquet(morsel)


def _describe(columns: dict, schema: list[tuple[str, str]]) -> dict:
    manifest_path = f"mem://lengths-{next(_manifest_paths)}"
    meta = DatasetMetadata(
        dataset_identifier="tests_temp.test",
        location="mem://",
        schema=None,
        properties={},
    )
    meta.schemas.append({"schema_id": "s1", "columns": [{"name": n, "type": t} for n, t in schema]})
    meta.current_schema_id = "s1"
    meta.snapshots.append(Snapshot(snapshot_id=1, timestamp_ms=1, manifest_list=manifest_path))
    meta.current_snapshot_id = 1

    dataset = SimpleDataset(identifier="tests_temp.test", _metadata=meta)
    dataset.io = _MemIO({manifest_path: _manifest_bytes(columns)})
    return dataset.describe()


def _entries(**overrides) -> dict:
    """Two files, columns `name` (VARCHAR) and `n` (INTEGER)."""
    columns = {
        "file_path": (["f1.parquet", "f2.parquet"], "VARCHAR"),
        "file_format": (["parquet", "parquet"], "VARCHAR"),
        "record_count": ([10, 20], "INTEGER"),
        "file_size_in_bytes": ([100, 200], "INTEGER"),
        "uncompressed_size_in_bytes": ([1000, 2000], "INTEGER"),
        "column_uncompressed_sizes_in_bytes": ([[100, 40], [300, 80]], "ARRAY"),
        "null_counts": ([[0, 0], [2, 0]], "ARRAY"),
        "min_k_hashes": ([[1, 2], [3]], "ARRAY"),
        "histogram_counts": ([[], []], "ARRAY"),
        "histogram_bins": ([0, 0], "INTEGER"),
        "min_values": ([[10, 1], [5, 2]], "ARRAY"),
        "max_values": ([[100, 9], [300, 8]], "ARRAY"),
        "min_lengths": ([[3, 0], [1, 0]], "ARRAY"),
        "max_lengths": ([[40, 0], [117, 0]], "ARRAY"),
    }
    columns.update(overrides)
    return columns


SCHEMA = [("name", "VARCHAR"), ("n", "INTEGER")]


def test_lengths_merge_across_files():
    desc = _describe(_entries(), SCHEMA)
    assert desc["name"]["min_length"] == 1
    assert desc["name"]["max_length"] == 117


def test_non_text_columns_report_no_lengths():
    desc = _describe(_entries(), SCHEMA)
    assert "min_length" not in desc["n"]
    assert "max_length" not in desc["n"]


def test_a_file_without_lengths_makes_the_range_unknown():
    """A footer-only entry has empty length lists; its longest value is unknown."""
    desc = _describe(
        _entries(
            min_lengths=([[3, 0], []], "ARRAY"),
            max_lengths=([[40, 0], []], "ARRAY"),
        ),
        SCHEMA,
    )
    assert "max_length" not in desc["name"]
    assert "min_length" not in desc["name"]


def test_an_all_null_file_does_not_contribute_zero():
    """The writer records (0, 0) for a column with no values in a file."""
    desc = _describe(
        _entries(
            null_counts=([[0, 0], [20, 0]], "ARRAY"),
            min_lengths=([[3, 0], [0, 0]], "ARRAY"),
            max_lengths=([[40, 0], [0, 0]], "ARRAY"),
        ),
        SCHEMA,
    )
    assert desc["name"]["min_length"] == 3
    assert desc["name"]["max_length"] == 40


def test_a_column_that_is_null_everywhere_has_no_lengths():
    desc = _describe(
        _entries(
            null_counts=([[10, 0], [20, 0]], "ARRAY"),
            min_lengths=([[0, 0], [0, 0]], "ARRAY"),
            max_lengths=([[0, 0], [0, 0]], "ARRAY"),
        ),
        SCHEMA,
    )
    assert "max_length" not in desc["name"]


def test_a_file_from_before_the_column_existed_is_skipped():
    """Schema evolution: the older file's lists end before the new column."""
    schema = [("n", "INTEGER"), ("name", "VARCHAR")]
    desc = _describe(
        _entries(
            null_counts=([[0], [0, 0]], "ARRAY"),
            min_lengths=([[0], [0, 5]], "ARRAY"),
            max_lengths=([[0], [0, 60]], "ARRAY"),
        ),
        schema,
    )
    assert desc["name"]["min_length"] == 5
    assert desc["name"]["max_length"] == 60
