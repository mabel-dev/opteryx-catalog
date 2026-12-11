"""A manifest with a non-empty list column encodes.

For an ARRAY column the builder records a min-k sketch over the list's elements
(`element_min_k_hashes`): full-range xxhash values, about half of them above
INT64_MAX. The encoder wrote that column with a signed INT64 leaf, and draken's
constructor raised `RuntimeError: std::bad_cast` on the first such hash. Any
dataset, or job result, with a list column that held elements failed to encode
(`SHOW SNAPSHOTS`' `tags` was the visible case: its result was never published
and the studio reported "These results couldn't be read"). Lists that are all
empty, or no list column, were unaffected, which hid it.
"""

from __future__ import annotations

import pytest

from opteryx_catalog.catalog.manifest import ParquetManifestEntryAccumulator
from opteryx_catalog.catalog.manifest import encode_parquet_manifest
from opteryx_catalog.catalog.manifest import read_manifest_rows

INT64_MAX = 2**63 - 1


def _entry_with_tags(tags):
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    morsel = Morsel()
    morsel.append_vector("id", vector_from_sequence(list(range(len(tags))), dtype="INTEGER"))
    morsel.append_vector("tags", vector_from_sequence(tags, dtype="ARRAY"))
    acc = ParquetManifestEntryAccumulator(field_id_by_name={"id": 1, "tags": 2}, exact_histograms=False)
    acc.add(morsel)
    return acc.finish("mem://data/file.parquet", 0).to_dict()


def test_element_hashes_above_int64_max_encode_and_round_trip():
    pytest.importorskip("draken")
    tags = [["current"], [], ["previous", "release-2026-12"], ["a"], ["b", "c", "d"]] * 20
    entry = _entry_with_tags(tags)

    hashes = [h for column in entry["element_min_k_hashes"] for h in column]
    # The case under test: at least one hash needs the unsigned range.
    assert any(h > INT64_MAX for h in hashes), "fixture no longer produces a hash above INT64_MAX"

    row = read_manifest_rows(encode_parquet_manifest([entry]))[0]
    decoded = [h for column in row["element_min_k_hashes"] for h in (column or [])]
    assert sorted(decoded) == sorted(hashes)


def test_all_empty_lists_still_encode():
    pytest.importorskip("draken")
    entry = _entry_with_tags([[] for _ in range(10)])
    row = read_manifest_rows(encode_parquet_manifest([entry]))[0]
    assert all(not column for column in row["element_min_k_hashes"])
