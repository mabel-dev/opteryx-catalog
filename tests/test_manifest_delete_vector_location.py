"""Where a data file's delete vector is, in the manifest: an offset and size within the
delete file (an Iceberg deletion vector is one blob of a Puffin file), or NULL for the
whole file, which is what this catalog's own sidecars are."""

import io

import pyarrow.parquet as pq

from opteryx_catalog.catalog.manifest import encode_parquet_manifest


def _entry(path, **extra):
    return {
        "file_path": path,
        "file_format": "parquet",
        "record_count": 10,
        "file_size_in_bytes": 1,
        **extra,
    }


def test_the_location_is_written_and_is_null_for_a_whole_file():
    table = pq.read_table(
        io.BytesIO(
            encode_parquet_manifest(
                [
                    _entry(
                        "a",
                        deleted_record_count=2,
                        delete_file_path="d.puffin",
                        delete_content_offset=5_000_000_000,
                        delete_content_size=60,
                    ),
                    _entry("b", deleted_record_count=1, delete_file_path="deletes-1.parquet"),
                    _entry("c"),
                ]
            )
        )
    )
    assert table["delete_content_offset"].to_pylist() == [5_000_000_000, None, None]
    assert table["delete_content_size"].to_pylist() == [60, None, None]
