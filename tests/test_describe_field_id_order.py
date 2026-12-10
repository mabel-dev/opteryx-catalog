"""`describe()` must line manifest statistics up by FIELD ID, not position.

A manifest entry's per-column lists follow the column order of the file that
produced it, and `field_ids[i]` names the column behind `min_values[i]`. A file
whose columns arrive in another order than the schema's is written as it
arrived. Reading those lists by schema position gave public.github.events a
`created_at` maximum that was the text ordinal of a URL column ("https:/",
year 121226 when read as microseconds) and an `actor_id` maximum that was the
`payload` column's ("{}"). The engine's pruning already maps by field id; this
pins describe() to the same rule.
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


def _describe(columns: dict, schema_columns: list[dict]) -> dict:
    manifest_path = f"mem://field-id-order-{next(_manifest_paths)}"
    meta = DatasetMetadata(
        dataset_identifier="tests_temp.test",
        location="mem://",
        schema=None,
        properties={},
    )
    meta.schemas.append({"schema_id": "s1", "columns": schema_columns})
    meta.current_schema_id = "s1"
    meta.snapshots.append(Snapshot(snapshot_id=1, timestamp_ms=1, manifest_list=manifest_path))
    meta.current_snapshot_id = 1

    dataset = SimpleDataset(identifier="tests_temp.test", _metadata=meta)
    dataset.io = _MemIO({manifest_path: _manifest_bytes(columns)})
    return dataset.describe()


# Schema order: a (id 1), b (id 2), c (id 3).
SCHEMA = [{"name": "a", "id": 1}, {"name": "b", "id": 2}, {"name": "c", "id": 3}]


def _entries(field_ids, min_values, max_values, null_counts, sizes) -> dict:
    return {
        "file_path": (["f1.parquet", "f2.parquet"], "VARCHAR"),
        "file_format": (["parquet", "parquet"], "VARCHAR"),
        "record_count": ([10, 20], "INTEGER"),
        "file_size_in_bytes": ([100, 200], "INTEGER"),
        "uncompressed_size_in_bytes": ([1000, 2000], "INTEGER"),
        "column_uncompressed_sizes_in_bytes": (sizes, "ARRAY"),
        "null_counts": (null_counts, "ARRAY"),
        "min_values": (min_values, "ARRAY"),
        "max_values": (max_values, "ARRAY"),
        "field_ids": (field_ids, "ARRAY"),
    }


def test_entry_in_another_column_order_is_read_by_field_id():
    # f1 is in schema order; f2's file had its columns as c, a, b.
    desc = _describe(
        _entries(
            field_ids=[[1, 2, 3], [3, 1, 2]],
            min_values=[[10, 100, 1000], [5000, 20, 200]],
            max_values=[[19, 199, 1999], [9000, 29, 299]],
            null_counts=[[1, 2, 3], [6, 4, 5]],
            sizes=[[11, 22, 33], [66, 44, 55]],
        ),
        SCHEMA,
    )

    assert (desc["a"]["min"], desc["a"]["max"]) == (10, 29)
    assert (desc["b"]["min"], desc["b"]["max"]) == (100, 299)
    assert (desc["c"]["min"], desc["c"]["max"]) == (1000, 9000)
    assert [desc[n]["null_count"] for n in "abc"] == [5, 7, 9]
    assert [desc[n]["uncompressed_bytes"] for n in "abc"] == [55, 77, 99]


def test_entry_missing_a_field_contributes_nothing_to_it():
    # f2 was written before column c existed: it carries only a and b, and
    # in reverse order.
    desc = _describe(
        _entries(
            field_ids=[[1, 2, 3], [2, 1]],
            min_values=[[10, 100, 1000], [200, 20]],
            max_values=[[19, 199, 1999], [299, 29]],
            null_counts=[[1, 2, 3], [5, 4]],
            sizes=[[11, 22, 33], [55, 44]],
        ),
        SCHEMA,
    )

    assert (desc["a"]["min"], desc["a"]["max"]) == (10, 29)
    assert (desc["b"]["min"], desc["b"]["max"]) == (100, 299)
    assert (desc["c"]["min"], desc["c"]["max"]) == (1000, 1999)
    assert desc["c"]["null_count"] == 3


def test_entries_without_field_ids_stay_positional():
    desc = _describe(
        _entries(
            field_ids=[[], []],
            min_values=[[10, 100, 1000], [20, 200, 2000]],
            max_values=[[19, 199, 1999], [29, 299, 2999]],
            null_counts=[[1, 2, 3], [4, 5, 6]],
            sizes=[[11, 22, 33], [44, 55, 66]],
        ),
        SCHEMA,
    )

    assert (desc["a"]["min"], desc["a"]["max"]) == (10, 29)
    assert (desc["c"]["min"], desc["c"]["max"]) == (1000, 2999)
