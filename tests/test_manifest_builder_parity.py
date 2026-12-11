"""The two manifest builders describe a file identically.

A data file's manifest entry has two producers. The catalog's own
(`ParquetManifestEntryAccumulator`, behind every catalog write and
`refresh_manifest`/ANALYZE) and opteryx-core's native `FileStats` (behind every
engine write: INSERT, MERGE, CTAS, OPTIMIZE), which hands the catalog finished
manifest rows. They are kept in step by hand, and when they drift the stored
statistics depend on who last wrote a file:

- content profiles were added to the catalog only, so one MERGE left every
  string column's content type unknown until the next ANALYZE;
- exact integer sums were added to the engine only, and the catalog dropped
  them when it re-encoded the engine's rows on commit.

These tests run both builders over the same row groups and compare every
field, through the catalog's own encode/decode - the path a commit takes.
Needs opteryx-core; skipped without it. It is imported inside the tests, never
at collection: importing the engine changes process state other modules'
tests depend on (test_expiration_quarantine_integration fails after it).
"""

from __future__ import annotations

import pytest

from opteryx_catalog.catalog import content_types
from opteryx_catalog.catalog.manifest import NULL_FLAG
from opteryx_catalog.catalog.manifest import ParquetManifestEntryAccumulator
from opteryx_catalog.catalog.manifest import encode_parquet_manifest
from opteryx_catalog.catalog.manifest import read_manifest_rows


def _file_stats():
    """opteryx-core's FileStats, or skip: no engine, or one from before it
    computed content profiles."""
    native_manifest = pytest.importorskip("opteryx.compiled.planner.native_manifest")
    if not hasattr(native_manifest.FileStats, "set_pattern_profile"):
        pytest.skip("opteryx-core predates content profiles in FileStats")
    return native_manifest.FileStats()


PATH = "mem://data/file.parquet"

# name -> (dtype, values): every column kind whose statistics differ in shape.
COLUMNS = {
    "id": ("INTEGER", list(range(-50, 250))),
    "big": ("INTEGER", [(2**62 if i % 2 else -(2**62)) + i for i in range(300)]),
    "maybe_int": ("INTEGER", [None if i % 4 else i for i in range(300)]),
    "url": ("VARCHAR", [f"https://example.com/{i}" for i in range(300)]),
    "cve": ("VARCHAR", [f"CVE-2024-{1000 + i}" for i in range(300)]),
    "cwes": (
        "VARCHAR",
        [f"CWE-{i % 9}, CWE-{i % 13}" if i % 3 else f"CWE-{i}" for i in range(300)],
    ),
    "doc": ("VARCHAR", ['{"a": [1, 2]}' if i % 2 else f"plain text {i}" for i in range(300)]),
    "sparse": ("VARCHAR", [None if i % 3 else f"x{i}" for i in range(300)]),
    "empty": ("VARCHAR", [None] * 300),
    "score": ("DOUBLE", [i / 3.0 for i in range(300)]),
    "flag": ("BOOLEAN", [i % 3 == 0 for i in range(300)]),
}

# How the two encoders spell "no such statistic" for a column that cannot have
# one: the catalog writes 0 / the NULL_FLAG sentinel / an empty slice, the
# engine NULL or nothing. Readers take both as unknown, so these are equal.
_UNKNOWN_AS_ZERO = ("min_lengths", "max_lengths", "char_total_bytes")
_ELEMENT_BOUNDS = ("element_min_values", "element_max_values")
_BOUNDS = ("min_values", "max_values")  # an all-null column has none
_PER_COLUMN_SLICES = ("element_min_k_hashes", "content_profiles")


def _row_groups(sizes):
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    groups, start = [], 0
    for size in sizes:
        morsel = Morsel()
        for name, (dtype, values) in COLUMNS.items():
            morsel.append_vector(
                name, vector_from_sequence(values[start : start + size], dtype=dtype)
            )
        groups.append(morsel)
        start += size
    return groups


def _field_ids():
    return {name: i + 10 for i, name in enumerate(COLUMNS)}


def _engine_entry(groups, profile=True):
    stats = _file_stats()
    config = content_types.profile_config()
    if profile and config is not None:
        stats.set_pattern_profile(*config)
    for morsel in groups:
        stats.add_row_group(morsel)
    rows = sum(int(m.num_rows) for m in groups)
    row = stats.file_row(PATH, "PARQUET", rows, 0, len(groups), stats.uncompressed_size)
    ids = _field_ids()
    return read_manifest_rows(row.to_parquet([ids[name] for name in COLUMNS]))[0]


def _catalog_entry(groups):
    acc = ParquetManifestEntryAccumulator(field_id_by_name=_field_ids(), exact_histograms=False)
    for morsel in groups:
        acc.add(morsel)
    entry = acc.finish(PATH, 0).to_dict()
    return read_manifest_rows(encode_parquet_manifest([entry]))[0]


def _plain(value):
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


def _same(field, engine, catalog):
    if field == "file_format":
        return str(engine).lower() == str(catalog).lower()
    if engine == catalog:
        return True
    if field in _UNKNOWN_AS_ZERO:
        return len(engine) == len(catalog) and all(
            e == c or (e is None and c == 0) for e, c in zip(engine, catalog)
        )
    if field in _BOUNDS:
        return len(engine) == len(catalog) and all(
            e == c or (e is None and c == NULL_FLAG) for e, c in zip(engine, catalog)
        )
    if field in _ELEMENT_BOUNDS:
        return engine == [] and all(c in (None, NULL_FLAG) for c in catalog)
    if field in _PER_COLUMN_SLICES:
        return engine == [] and all(c in (None, []) for c in catalog)
    return False


def _differences(engine, catalog):
    out = []
    for field in sorted(set(engine) | set(catalog)):
        e = _plain(engine.get(field, "<absent>"))
        c = _plain(catalog.get(field, "<absent>"))
        if not _same(field, e, c):
            out.append(f"{field}:\n  engine : {e}\n  catalog: {c}")
    return out


@pytest.mark.parametrize(
    "sizes", [[300], [100, 150, 50], [1, 298, 1]], ids=["one", "three", "edges"]
)
def test_engine_and_catalog_describe_a_file_identically(sizes):
    groups = _row_groups(sizes)
    differences = _differences(_engine_entry(groups), _catalog_entry(groups))
    assert not differences, "the manifest builders disagree:\n" + "\n".join(differences)


def test_both_compute_content_profiles_for_strings():
    """The fields the parity check can only see when both sides compute them."""
    if content_types.profile_config() is None:
        pytest.skip("no tyran pattern set in this environment: neither side profiles")
    groups = _row_groups([120, 180])
    names = list(COLUMNS)
    for entry in (_engine_entry(groups), _catalog_entry(groups)):
        profiles = entry["content_profiles"]
        for name in ("url", "cve", "cwes", "doc", "sparse", "empty"):
            assert profiles[names.index(name)], f"{name} has no profile"
        assert not profiles[names.index("id")]
        cwes = content_types.ProfileSum()
        assert cwes.add(profiles[names.index("cwes")])
        assert content_types.classify(cwes)["content_type"] == "cwe"
        assert content_types.classify(cwes)["list_delimiter"] == ","


def test_both_compute_exact_integer_sums():
    entry = _engine_entry(_row_groups([300]))
    names = list(COLUMNS)
    position = names.index("big")
    total = (entry["sums_hi"][position] << 64) | (entry["sums_lo"][position] & (2**64 - 1))
    assert total == sum(COLUMNS["big"][1])
    assert entry["sums_hi"][names.index("score")] is None
    assert entry["sums_hi"][names.index("url")] is None


def test_a_commit_keeps_what_the_engine_computed():
    """Commits decode the engine's rows and re-encode them with the catalog's
    encoder: nothing the engine computed may be lost on the way."""
    engine = _engine_entry(_row_groups([100, 200]))
    recommitted = read_manifest_rows(encode_parquet_manifest([dict(engine)]))[0]
    for field in ("sums_hi", "sums_lo", "content_profiles"):
        assert _plain(recommitted[field]) == _plain(engine[field]), field


def test_an_engine_without_a_pattern_set_writes_no_profiles():
    """No pattern set, no profiles: never a profile of no patterns, which would
    read as "matches nothing"."""
    entry = _engine_entry(_row_groups([300]), profile=False)
    assert not any(entry.get("content_profiles") or [])
