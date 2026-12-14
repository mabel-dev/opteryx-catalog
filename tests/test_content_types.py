"""Content types: profiles written per file, summed by describe(), classified.

The writer counts each string value by which `content_types.PATTERNS` it
matches (a value mask, and for a list value the AND of its elements' masks).
These tests pin the stored layout, the merge, when the answer must be
"unknown", and the classification rules - with synthetic profiles, so they run
without tyran or the native kernel. The last tests run the real pattern set
and kernel when this environment has them.
"""

import io
from itertools import count

import pytest

from opteryx_catalog.catalog import content_types as ct
from opteryx_catalog.catalog.dataset import SimpleDataset
from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.catalog.metadata import Snapshot

_manifest_paths = count()


def _bits(*names: str) -> int:
    mask = 0
    for name in names:
        mask |= 1 << ct.BIT[name]
    return mask


def _key(value: tuple, elements: tuple | None = None) -> int:
    value_mask = _bits(*value)
    element_mask = value_mask if elements is None else _bits(*elements)
    return (value_mask << 32) | element_mask


def _profile(
    counts: dict, list_values=0, list_elements=0, element_bytes=0, version=None, sketch=()
):
    out = [ct.VERSION if version is None else version, list_values, list_elements, element_bytes]
    out += [len(sketch), *sorted(sketch)]
    for key in sorted(counts):
        out += [key, counts[key]]
    return out


def _sum(*profiles) -> ct.ProfileSum:
    total = ct.ProfileSum()
    for p in profiles:
        assert total.add(p)
    return total


# ---------------------------------------------------------------- the set


def test_the_set_has_room_to_grow():
    # Masks are 31 bits at most (tyran::set::kMaxPatterns): 19 used.
    assert len(ct.PATTERNS) <= 31
    # Every readable version checked a prefix of today's patterns.
    assert ct.PATTERN_COUNTS[ct.VERSION] == len(ct.PATTERNS)
    counts = [ct.PATTERN_COUNTS[v] for v in sorted(ct.PATTERN_COUNTS)]
    assert counts == sorted(counts) and counts[-1] <= len(ct.PATTERNS)
    assert len(ct.BIT) == len(ct.PATTERNS)
    for name in ct.TYPES:
        assert name in ct.BIT
    for name, _ in ct.LIST_DELIMITERS:
        assert name in ct.BIT and name not in ct.TYPES


# ---------------------------------------------------------------- ProfileSum


def test_profiles_sum_and_round_trip():
    a = _profile({_key(("cve",)): 3, 0: 1}, list_values=0)
    b = _profile({_key(("cve",)): 2}, list_values=1, list_elements=2, element_bytes=20)
    total = _sum(a, b)
    assert total.counts == {_key(("cve",)): 5, 0: 1}
    assert total.value_count == 6
    assert (total.list_values, total.list_elements, total.element_bytes) == (1, 2, 20)
    assert _sum(total.profile()).counts == total.counts


@pytest.mark.parametrize(
    "profile",
    [
        None,
        [],
        [ct.VERSION, 0, 0],
        [ct.VERSION, 0, 0, 0, 0, 5],
        [ct.VERSION, 0, 0, 0, 3, 1, 2],
        [ct.VERSION, 0, 0, 0, -1],
        [ct.VERSION, 0, 0, 0, 33, *range(33)],
        [ct.VERSION + 1, 0, 0, 0, 0],
        [1, 0, 0, 0, 5, 1],
        ["x", 0, 0, 0, 0],
    ],
)
def test_a_missing_malformed_or_foreign_profile_is_refused(profile):
    total = ct.ProfileSum()
    assert not total.add(profile)
    assert total.value_count == 0


def test_sketches_merge_as_the_smallest_distinct_hashes():
    a = _profile({0: 40}, sketch=range(0, 40, 2)[:20])
    b = _profile({0: 40}, sketch=range(1, 41, 2)[:20])
    total = _sum(a, b, a)
    assert total.sketch == list(range(32))
    assert _sum(total.profile()).sketch == total.sketch


def test_the_element_count_and_its_distinct_count():
    # 10 plain values and 2 lists of 3 elements: 16 elements, 5 distinct
    total = _sum(
        _profile(
            {0: 10, _key(("comma_list",), ()): 2},
            list_values=2,
            list_elements=6,
            element_bytes=30,
            sketch=[11, 22, 33, 44, 55],
        )
    )
    result = ct.classify(total)
    assert result["list_element_count"] == 16
    assert result["list_element_distinct_count"] == 5
    assert result["list_element_distinct_exact"] is True


def test_a_full_sketch_is_an_estimate():
    # 32 hashes spread evenly below 2**63 / 1000: about 31,000 distinct
    step = (1 << 63) // 1000 // 32
    result = ct.classify(_sum(_profile({0: 50_000}, sketch=[step * (i + 1) for i in range(32)])))
    assert result["list_element_distinct_exact"] is False
    assert 30_000 < result["list_element_distinct_count"] < 32_000


# ---------------------------------------------------------------- versions

_V2_TYPES = {"date", "timestamp", "integer", "number"}


def test_an_older_profile_is_read_as_a_prefix():
    old = _profile({_key(("cve",)): 10}, version=2)
    new = _profile({_key(("cve",)): 5}, version=ct.VERSION)
    total = _sum(old, new)
    assert total.version == 2 and total.known_patterns == 13
    result = ct.classify(total)
    assert result["content_type"] == "cve"
    assert set(result["content_types_unchecked"]) == _V2_TYPES
    # A sum is as old as its oldest profile, so it round-trips as one.
    assert total.profile()[0] == 2
    assert ct.is_readable(total.profile())


def test_a_pattern_an_old_profile_predates_is_never_named():
    """The v2 file's dates carry no date bit: unknown, not "not a date"."""
    old = _profile({0: 50}, version=2)
    new = _profile({_key(("date", "timestamp")): 50})
    result = ct.classify(_sum(old, new))
    assert result["content_type"] is None
    assert "date" not in result["content_shares"]
    assert "date" in result["content_types_unchecked"]
    assert ct.classify(_sum(new))["content_type"] == "date"
    assert ct.classify(_sum(new))["content_types_unchecked"] == []


def test_version_one_is_not_read():
    assert not ct.is_readable([1, 0, 0, 0, 0])
    assert ct.is_readable(_profile({0: 1}, version=2))


# ---------------------------------------------------------------- patterns

_PATTERN = {name: pattern for name, pattern in ct.PATTERNS}


@pytest.mark.parametrize(
    ("name", "matches", "misses"),
    [
        (
            "integer",
            ["0", "7", "-12", "+3", "9007199254740993"],
            ["007", "1.0", "1,234", "", "1e3"],
        ),
        ("number", ["0", "-1.5", ".5", "3.0", "1e10", "6.02E+23"], ["01.5", "1.", "1,234", "NaN"]),
        (
            "grouped_integer",
            ["1,234", "-12,345,678", "999,000"],
            ["1234", "1,23", "0,123", "1, 234", "1,234.5"],
        ),
        ("grouped_decimal", ["1,234.5", "-12,345,678.90"], ["1,234", "1234.5", "1,23.4", "1,234."]),
        (
            "date",
            ["2024-01-31", "1999-12-01"],
            ["2024-13-01", "2024-1-1", "20240101", "2024/01/01"],
        ),
        (
            "timestamp",
            [
                "2024-01-31",
                "2024-01-31T12:30",
                "2024-01-31 23:59:59.123",
                "2024-01-31T00:00:00Z",
                "2024-01-31T00:00:00+05:30",
                "2024-01-31T00:00:00-0800",
            ],
            ["2024-01-31T24:00", "2024-01-31T12", "12:30:00"],
        ),
    ],
)
def test_the_new_patterns_match_whole_values(name, matches, misses):
    """Python's re as a stand-in for tyran's whole-value match: the patterns
    use only syntax the two read alike."""
    import re

    pattern = re.compile(_PATTERN[name])
    for value in matches:
        assert pattern.fullmatch(value.encode()), (name, value)
    for value in misses:
        assert not pattern.fullmatch(value.encode()), (name, value)


# ---------------------------------------------------------------- classify


def test_nothing_profiled_classifies_as_nothing():
    assert ct.classify(ct.ProfileSum()) == {}


def test_a_dominant_pattern_names_the_type():
    result = ct.classify(_sum(_profile({_key(("cve",)): 95, 0: 5})))
    assert result["content_type"] == "cve"
    assert result["content_type_share"] == 0.95
    assert result["list_delimiter"] is None
    assert result["content_shares"] == {"cve": 0.95}


def test_below_the_threshold_there_is_no_type():
    result = ct.classify(_sum(_profile({_key(("url",)): 80, 0: 20})))
    assert result["content_type"] is None
    assert result["content_type_share"] is None
    assert result["content_shares"] == {"url": 0.8}


def test_a_list_column_takes_its_type_from_the_elements():
    """NVD `cwes`: mostly one CWE, sometimes several, comma-separated."""
    counts = {
        _key(("cwe",)): 70,  # "CWE-79"
        _key(("comma_list",), ("cwe",)): 30,  # "CWE-79,CWE-89": every element a CWE
    }
    result = ct.classify(
        _sum(_profile(counts, list_values=30, list_elements=75, element_bytes=450))
    )
    assert result["content_type"] == "cwe"
    assert result["content_type_share"] == 1.0
    assert result["list_delimiter"] == ","
    assert result["list_share"] == 0.3
    assert result["list_element_avg_bytes"] == 6.0


def test_a_url_list_is_a_list_of_urls():
    """A comma-joined url list matches both url and comma_list as a whole."""
    counts = {
        _key(("url",)): 50,
        _key(("url", "comma_list"), ("url",)): 50,
    }
    result = ct.classify(_sum(_profile(counts, list_values=50, list_elements=150)))
    assert result["content_type"] == "url"
    assert result["list_delimiter"] == ","


def test_json_is_never_a_list():
    counts = {_key(("json", "comma_list"), ("json", "comma_list")): 100}
    result = ct.classify(_sum(_profile(counts)))
    assert result["content_type"] == "json"
    assert result["list_delimiter"] is None
    assert result["list_share"] == 0.0


def test_a_few_lists_make_a_list_column_without_a_type():
    """Free-form tags: some lists, no pattern."""
    counts = {0: 90, _key(("comma_list",), ()): 10}
    result = ct.classify(_sum(_profile(counts, list_values=10, list_elements=30)))
    assert result["content_type"] is None
    assert result["list_delimiter"] == ","
    assert result["list_share"] == 0.1


def test_too_few_lists_are_not_a_list_column():
    counts = {0: 98, _key(("comma_list",), ()): 2}
    result = ct.classify(_sum(_profile(counts, list_values=2, list_elements=4)))
    assert result["list_delimiter"] is None
    assert result["list_share"] == 0.02


def test_ties_go_to_the_more_specific_type():
    # Every value matches both mac and ipv6 (a colon-separated MAC can).
    result = ct.classify(_sum(_profile({_key(("mac", "ipv6")): 10})))
    assert result["content_type"] == "mac"


def test_integers_recommend_a_cast():
    result = ct.classify(_sum(_profile({_key(("integer", "number")): 95, 0: 5})))
    assert result["content_type"] == "integer"
    assert result["cast_to"] == "INTEGER"
    assert result["thousands_separator"] is None


def test_some_fractions_make_it_a_number():
    counts = {_key(("integer", "number")): 50, _key(("number",)): 50}
    result = ct.classify(_sum(_profile(counts)))
    assert result["content_type"] == "number"
    assert result["cast_to"] == "DOUBLE"


def test_dates_and_timestamps():
    dates = {_key(("date", "timestamp")): 100}
    assert ct.classify(_sum(_profile(dates)))["cast_to"] == "DATE"
    mixed = {_key(("date", "timestamp")): 50, _key(("timestamp",)): 50}
    result = ct.classify(_sum(_profile(mixed)))
    assert (result["content_type"], result["cast_to"]) == ("timestamp", "TIMESTAMP")


def test_a_list_of_integers_is_not_cast():
    """ "1,2,3": a list whose elements are integers, not grouped digits."""
    counts = {
        _key(("integer", "number")): 60,
        _key(("comma_list",), ("integer", "number")): 40,
    }
    result = ct.classify(_sum(_profile(counts, list_values=40, list_elements=120)))
    assert result["content_type"] == "integer"
    assert result["list_delimiter"] == ","
    assert result["cast_to"] is None
    assert result["thousands_separator"] is None


# "1,234": both groups are integers. "4,000.5": "000.5" is no number, so
# the element mask has nothing - classify reads the value mask.
_GROUPED_INT = _key(("grouped_integer", "comma_list"), ("integer", "number"))
_GROUPED_DEC = _key(("grouped_decimal", "comma_list"), ())


def test_grouped_numbers_are_numbers_not_lists():
    """ "1,234,567": the writer splits it, the column says it is one number."""
    counts = {_GROUPED_INT: 60, _key(("integer", "number")): 25, 0: 15}
    result = ct.classify(_sum(_profile(counts, list_values=60, list_elements=150)))
    assert result["content_type"] == "integer"
    assert result["content_type_share"] == 0.85
    assert result["thousands_separator"] == ","
    assert result["list_delimiter"] is None
    assert result["cast_to"] == "INTEGER"


def test_grouped_decimals_are_numbers():
    counts = {_GROUPED_DEC: 50, _key(("number",)): 40, 0: 10}
    result = ct.classify(_sum(_profile(counts, list_values=50, list_elements=100)))
    assert (result["content_type"], result["cast_to"]) == ("number", "DOUBLE")
    assert result["thousands_separator"] == ","


def test_too_few_numbers_leave_grouped_values_as_lists():
    counts = {_GROUPED_INT: 50, 0: 50}
    result = ct.classify(_sum(_profile(counts, list_values=50, list_elements=100)))
    assert result["thousands_separator"] is None
    assert result["list_delimiter"] == ","


def test_mostly_ungrouped_comma_lists_are_lists():
    """Grouped values among lists that mostly are not: "1,22,333"-style data."""
    counts = {
        _GROUPED_INT: 20,
        _key(("comma_list",), ("integer", "number")): 70,
        _key(("integer", "number")): 10,
    }
    result = ct.classify(_sum(_profile(counts, list_values=90, list_elements=270)))
    assert result["thousands_separator"] is None
    assert result["list_delimiter"] == ","
    assert result["content_type"] == "integer"
    assert result["cast_to"] is None


def test_grouped_numbers_need_every_pattern_checked():
    old = _profile({_key(("comma_list",)): 1}, version=2)
    new = _profile({_GROUPED_INT: 99})
    result = ct.classify(_sum(old, new))
    assert result["thousands_separator"] is None
    assert result["list_delimiter"] == ","


def test_tab_lists_are_lists_too():
    counts = {_key(("tab_list",), ()): 60, 0: 40}
    result = ct.classify(_sum(_profile(counts, list_values=60, list_elements=180)))
    assert result["list_delimiter"] == "\t"


# ---------------------------------------------------------------- describe()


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


def _describe(profiles: list, null_counts=None, schema=None) -> dict:
    from opteryx_catalog.catalog.manifest import encode_parquet_manifest

    schema = schema or [("name", "VARCHAR"), ("n", "INTEGER")]
    rows = [10, 20][: len(profiles)]
    null_counts = null_counts or [[0, 0] for _ in profiles]
    entries = [
        {
            "file_path": f"f{i}.parquet",
            "file_format": "parquet",
            "record_count": rows[i],
            "file_size_in_bytes": 100,
            "uncompressed_size_in_bytes": 1000,
            "column_uncompressed_sizes_in_bytes": [100, 40],
            "null_counts": null_counts[i],
            "min_k_hashes": [[1], [2]],
            "histogram_counts": [[], []],
            "histogram_bins": 0,
            "min_values": [1, 1],
            "max_values": [9, 9],
            "content_profiles": profiles[i],
        }
        for i in range(len(profiles))
    ]
    manifest_path = f"mem://content-{next(_manifest_paths)}"
    meta = DatasetMetadata(
        dataset_identifier="tests_temp.test", location="mem://", schema=None, properties={}
    )
    meta.schemas.append({"schema_id": "s1", "columns": [{"name": n, "type": t} for n, t in schema]})
    meta.current_schema_id = "s1"
    meta.snapshots.append(Snapshot(snapshot_id=1, timestamp_ms=1, manifest_list=manifest_path))
    meta.current_snapshot_id = 1
    dataset = SimpleDataset(identifier="tests_temp.test", _metadata=meta)
    dataset.io = _MemIO({manifest_path: encode_parquet_manifest(entries)})
    return dataset.describe()


def test_describe_sums_profiles_across_files():
    f1 = [_profile({_key(("cve",)): 10}), []]
    f2 = [_profile({_key(("cve",)): 19, 0: 1}), []]
    desc = _describe([f1, f2])
    assert desc["name"]["content_type"] == "cve"
    assert desc["name"]["content_type_share"] == pytest.approx(29 / 30, abs=1e-6)
    assert "content_type" not in desc["n"]


def test_describe_reports_nothing_when_a_file_has_no_profile():
    f1 = [_profile({_key(("cve",)): 10}), []]
    f2 = [[], []]  # written before profiles existed, or without tyran
    desc = _describe([f1, f2])
    assert "content_type" not in desc["name"]


def test_describe_reports_nothing_for_another_pattern_set_version():
    f1 = [_profile({_key(("cve",)): 10}), []]
    f2 = [_profile({_key(("cve",)): 20}, version=ct.VERSION + 1), []]
    desc = _describe([f1, f2])
    assert "content_type" not in desc["name"]


def test_describe_merges_an_older_version():
    f1 = [_profile({_key(("cve",)): 10}, version=2), []]
    f2 = [_profile({_key(("cve",)): 20}), []]
    desc = _describe([f1, f2])
    assert desc["name"]["content_type"] == "cve"
    assert "integer" in desc["name"]["content_types_unchecked"]


def test_an_all_null_file_needs_no_profile():
    f1 = [_profile({_key(("cve",)): 10}), []]
    f2 = [[], []]
    desc = _describe([f1, f2], null_counts=[[0, 0], [20, 0]])
    assert desc["name"]["content_type"] == "cve"


def test_a_manifest_without_the_column_describes_without_content_types():
    """Every manifest written before content_profiles existed."""
    from opteryx_catalog.catalog.manifest import encode_parquet_manifest

    entries_without = [
        {
            "file_path": "f.parquet",
            "file_format": "parquet",
            "record_count": 5,
            "null_counts": [0],
            "min_values": [1],
            "max_values": [2],
        }
    ]
    data = encode_parquet_manifest(entries_without)
    assert data  # encodes, with the column empty


# ---------------------------------------------------------------- end to end


def _native_profile_available() -> bool:
    try:
        import tyran  # noqa: F401
        from draken.interop.vector_sequence import vector_from_sequence
    except ImportError:
        return False
    if ct.set_blob() is None:
        return False
    vec = vector_from_sequence(["x"], dtype="VARCHAR")
    return hasattr(vec, "pattern_profile")


native = pytest.mark.skipif(
    not _native_profile_available(),
    reason="needs tyran.compile_set and draken Vector.pattern_profile",
)


def _classify_values(values: list) -> dict:
    from draken.interop.vector_sequence import vector_from_sequence

    profile = ct.profile_column(vector_from_sequence(values, dtype="VARCHAR"))
    return ct.classify(_sum(profile))


@native
def test_real_cve_ids():
    result = _classify_values(["CVE-2024-1234567", "CVE-1999-0001", None, "CVE-2021-44228"])
    assert result["content_type"] == "cve"
    assert result["content_type_share"] == 1.0


@native
def test_real_cwe_lists():
    result = _classify_values(["CWE-79", "CWE-79,CWE-89", "CWE-787, CWE-125", "CWE-20"])
    assert result["content_type"] == "cwe"
    assert result["list_delimiter"] == ","
    assert result["list_share"] == 0.5
    # CWE-79 x2, CWE-89, CWE-787, CWE-125, CWE-20: 6 elements, 5 distinct
    assert result["list_element_count"] == 6
    assert (result["list_element_distinct_count"], result["list_element_distinct_exact"]) == (
        5,
        True,
    )


@native
def test_real_names_are_comma_lists_of_distinct_elements():
    """The "Last, First" false positive: a comma list, but nearly every element is new."""
    names = [f"Surname{i}, Given{i}" for i in range(2000)]
    result = _classify_values(names)
    assert result["list_delimiter"] == ","
    assert result["list_element_count"] == 4000
    assert result["list_element_distinct_exact"] is False
    assert 2500 < result["list_element_distinct_count"] < 6500


@native
def test_real_reference_lists():
    result = _classify_values(
        [
            "https://nvd.nist.gov/a,https://github.com/b",
            "https://example.com/x",
            "https://a.org/1, https://b.org/2, https://c.org/3",
        ]
    )
    assert result["content_type"] == "url"
    assert result["list_delimiter"] == ","


@native
def test_real_identifiers():
    assert (
        _classify_values(["GHSA-2c8h-mmvx-q9qw", "GHSA-jfh8-c2jp-5v3q"])["content_type"] == "ghsa"
    )
    assert _classify_values(["00:1A:2b:3C:4d:5E", "00-1a-2b-3c-4d-5e"])["content_type"] == "mac"
    assert _classify_values(["::1", "fe80::1ff:fe23:4567:890a"])["content_type"] == "ipv6"
    assert _classify_values(["1.2.3", "v10.0.0-rc.1+build.5"])["content_type"] == "semver"
    assert _classify_values(['{"a": 1}', "[1, 2, 3]"])["content_type"] == "json"


@native
def test_real_numbers_and_dates():
    assert _classify_values(["1", "-22", "333"])["cast_to"] == "INTEGER"
    assert _classify_values(["1.5", "2", "-3e4"])["cast_to"] == "DOUBLE"
    assert _classify_values(["2024-01-02", "1999-12-31"])["cast_to"] == "DATE"
    assert _classify_values(["2024-01-02T10:00:00Z", "2024-01-03"])["cast_to"] == "TIMESTAMP"
    assert _classify_values(["01234", "00501"])["content_type"] is None


@native
def test_real_grouped_numbers():
    result = _classify_values(["1,234", "12,345,678", "999", "4,000,000"])
    assert result["content_type_share"] == 1.0
    assert result["content_type"] == "integer"
    assert result["thousands_separator"] == ","
    assert result["list_delimiter"] is None
    decimals = _classify_values(["1,234.5", "4,000,000.25", "7.5"])
    assert (decimals["content_type"], decimals["cast_to"]) == ("number", "DOUBLE")
    lists = _classify_values(["1,2,3", "4,5", "6"])
    assert lists["list_delimiter"] == "," and lists["thousands_separator"] is None


@native
def test_real_prose_is_untyped():
    result = _classify_values(
        ["The quick brown fox, which was quick, jumped.", "A sentence.", "Another one here."]
    )
    assert result["content_type"] is None
    assert result["list_delimiter"] is None


@native
def test_the_writer_records_profiles():
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    from opteryx_catalog.catalog.manifest import build_parquet_manifest_entry_from_morsel

    morsel = Morsel()
    morsel.append_vector(
        "id", vector_from_sequence(["CVE-2024-1", "CVE-2024-12345"], dtype="VARCHAR")
    )
    morsel.append_vector("n", vector_from_sequence([1, 2], dtype="INTEGER"))
    entry = build_parquet_manifest_entry_from_morsel(morsel, write_parquet(morsel), "f.parquet")
    assert entry.content_profiles[1] == []
    total = _sum(entry.content_profiles[0])
    assert total.value_count == 2


@native
def test_the_streaming_writer_sums_row_groups():
    """ParquetManifestEntryAccumulator: one profile per file, summed over row groups."""
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    from opteryx_catalog.catalog.manifest import ParquetManifestEntryAccumulator

    def _group(values):
        morsel = Morsel()
        morsel.append_vector("refs", vector_from_sequence(values, dtype="VARCHAR"))
        return morsel

    acc = ParquetManifestEntryAccumulator(exact_histograms=False)
    acc.add(_group(["https://a.org/1,https://b.org/2", None]))
    acc.add(_group(["https://c.org/3", "https://d.org/4, https://e.org/5"]))
    entry = acc.finish("mem://f.parquet", 0)
    total = _sum(entry.content_profiles[0])
    assert total.value_count == 3
    assert (total.list_values, total.list_elements) == (2, 4)
    result = ct.classify(total)
    assert result["content_type"] == "url"
    assert result["list_delimiter"] == ","
