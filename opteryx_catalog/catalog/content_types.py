"""Content types: what a string column holds, from a pattern set run per value.

WRITE TIME. For every VARCHAR/NVARCHAR/VARBINARY column of every data file, the
writer walks each value through ONE tyran pattern set (`tyran.compile_set`, run
natively by draken's `Vector.pattern_profile`) and counts values by the
patterns they match, as two bitmasks:

  value mask    which patterns match the whole value
  element mask  for a LIST value (it matches a list pattern below), the AND of
                its elements' masks - bit i means every element matches
                pattern i. For any other value, the value mask itself.

Bit i is `PATTERNS[i]`. The counts are stored on the manifest entry
(`content_profiles`, one flat int list per column - see `profile_column`) and
are ADDITIVE: row groups, files and snapshots merge by summing.

ELEMENTS. Every value is also taken apart into elements - a list value's
elements, any other value as one element - each trimmed of spaces, and the
profile keeps the SKETCH_SIZE smallest distinct element hashes (KMV). Sketches
merge by keeping the smallest SKETCH_SIZE of the union, so the distinct
element count merges across files too: exact while fewer than SKETCH_SIZE
distinct elements were seen, estimated (about 18% standard error) above.

READ TIME. `classify` turns the merged counts into a content type, a list
delimiter, and the share of values behind each. The thresholds live here, not
in the data, so they can change without rewriting anything.

VERSIONING. The pattern list is `VERSION`. Adding a pattern MUST bump
`VERSION` and record the new pattern count in `PATTERN_COUNTS`. Patterns are
appended, never changed or reordered, so a profile of an older version is a
PREFIX of today's: its bits mean what they meant, and the bits it predates are
not "no match" but "never checked". So older profiles still merge: a sum
knows the patterns every profile in it checked (`ProfileSum.known_patterns`),
and `classify` names only types whose patterns are known - a column with some
files profiled before `date` existed gets the old types, never a wrong "not a
date". No file has to be re-read for a new pattern; files written from now on
carry it, and a refresh upgrades old ones if ever wanted. Changing or
reordering a pattern would break the prefix, so it is not done: add a new one.
Version 1 (no element sketch) is not read: its files are refreshed.

ABSENCE. Profiling needs tyran (`compile_set`) and a draken with
`Vector.pattern_profile`. Without either, columns get no profile - an empty
list, which readers treat as "not computed", never as "matches nothing".
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Any

logger = logging.getLogger(__name__)

# 1: masks and list counts. 2: adds the element sketch. 3: adds the number
# and ISO date patterns.
VERSION = 3

# Patterns each readable VERSION checked: PATTERNS[:n]. Every version here
# shares one layout; a version missing from it is not read.
PATTERN_COUNTS = {2: 13, 3: 19}

# Hashes kept in the element sketch; the kernel's kSketchSize.
SKETCH_SIZE = 32

_HEX4 = rb"[0-9a-fA-F]{1,4}"
_ISO_DATE = rb"\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])"

# (name, pattern). Each pattern is matched against the WHOLE value. tyran's
# set tier takes no case-insensitive matching and no assertions, which is why
# url is lowercase-scheme only. Bit i = index i: append only, and bump VERSION.
PATTERNS: tuple[tuple[str, bytes], ...] = (
    ("url", rb"https?://[^\s/]+[^\s]*"),
    ("email", rb"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}"),
    ("uuid", rb"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"),
    ("ipv4", rb"(?:\d{1,3}\.){3}\d{1,3}"),
    # eight groups, or fewer around one `::` (so `12:30:45` is not an address)
    ("ipv6", rb"(?:%s:){7}%s|(?:%s(?::%s)*)?::(?:%s(?::%s)*)?" % ((_HEX4,) * 6)),
    ("mac", rb"[0-9A-Fa-f]{2}(?:[:-][0-9A-Fa-f]{2}){5}"),
    ("cve", rb"CVE-\d{4}-\d{4,7}"),
    ("cwe", rb"CWE-\d{1,5}"),
    ("ghsa", rb"GHSA(?:-[23456789cfghjmpqrvwx]{4}){3}"),
    ("semver", rb"v?\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?"),
    ("json", rb"(?s)\s*(?:\{.*\}|\[.*\])\s*"),
    ("comma_list", rb"[^\s,]+(?:, ?[^\s,]+)+"),
    ("tab_list", rb"[^\t]+(?:\t[^\t]+)+"),
    # --- version 3 ---
    # No leading zeros, so zip codes and zero-padded ids stay strings.
    ("integer", rb"[+-]?(?:0|[1-9]\d*)"),
    # Any plain decimal number, integers included: integer is its subset.
    # `(?:e|E)`, not `[eE]`: tyran reads a class of one letter's two cases as
    # case-insensitive matching, which a set refuses.
    ("number", rb"[+-]?(?:(?:0|[1-9]\d*)(?:\.\d+)?|\.\d+)(?:(?:e|E)[+-]?\d+)?"),
    # 1,234,567 and 1,234.5 - comma thousands separators in blocks of three.
    # They also match comma_list, so such values are split as lists when
    # written; `classify` decides from the whole column which they are. Two
    # patterns because the split groups cannot say it: "000" is no integer.
    ("grouped_integer", rb"[+-]?[1-9]\d{0,2}(?:,\d{3})+"),
    ("grouped_decimal", rb"[+-]?[1-9]\d{0,2}(?:,\d{3})+\.\d+"),
    # ISO 8601 extended dates only, and a datetime is a date with an optional
    # time and offset - so date is timestamp's subset, as integer is number's.
    ("date", _ISO_DATE),
    (
        "timestamp",
        _ISO_DATE
        + rb"(?:[T ](?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:\.\d+)?)?(?:Z|[+-](?:[01]\d|2[0-3]):?[0-5]\d)?)?",
    ),
)

BIT = {name: i for i, (name, _) in enumerate(PATTERNS)}

# List patterns and the delimiter their elements are split on, tried in order.
LIST_DELIMITERS: tuple[tuple[str, str], ...] = (("comma_list", ","), ("tab_list", "\t"))
# A value matching one of these is never split: `[1, 2, 3]` is JSON, not a list.
NO_SPLIT = ("json",)

# The types `classify` can name, in tie-break order (most specific first). The
# list patterns are not types: they become the delimiter.
TYPES: tuple[str, ...] = (
    "cve",
    "ghsa",
    "cwe",
    "uuid",
    "mac",
    "ipv4",
    "ipv6",
    "email",
    "url",
    "semver",
    "date",
    "timestamp",
    "integer",
    "number",
    "json",
)

# The type a string column of each content type could be cast to. A
# recommendation only: nothing is ever cast automatically.
CAST_TO = {
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "integer": "INTEGER",
    "number": "DOUBLE",
}

# A type is named when at least this share of the column's values match it -
# every element, for a list value.
TYPE_SHARE = 0.9
# A column is a list when at least this share of its values are lists. Low on
# purpose: most rows of a list column often hold one element (NVD `cwes`).
LIST_SHARE = 0.05
# Values like "1,234" are either a number with a thousands separator or a list
# of two numbers; the column decides. They are numbers when at least this
# share of the comma lists are grouped numbers AND, with the plain numbers,
# they are at least this share of all values. A probability call: a column of
# three-digit codes ("200,404") reads as grouped numbers too.
GROUPED_NUMBER_SHARE = 0.8

_SPLITS = [(BIT[name], ord(delim)) for name, delim in LIST_DELIMITERS]
_NO_SPLIT_MASK = sum(1 << BIT[name] for name in NO_SPLIT)

# A profile is [VERSION, list_values, list_elements, element_bytes, sketch_len,
# hash * sketch_len, key, count, ...]:
_HEADER = 5

_UNSET: Any = object()
_set_blob: Any = _UNSET


def set_blob() -> bytes | None:
    """The compiled pattern set, or None when tyran cannot compile one here."""
    global _set_blob
    if _set_blob is _UNSET:
        try:
            import tyran

            _set_blob = tyran.compile_set([pattern for _, pattern in PATTERNS])
        except (ImportError, AttributeError, ValueError) as err:
            logger.info("content types disabled: no tyran pattern set (%s)", err)
            _set_blob = None
    return _set_blob


def profile_config() -> tuple | None:
    """What another writer needs to produce profiles identical to
    `profile_column`'s: ``(set_blob, splits, no_split_mask, version)``, or None
    when tyran cannot compile the set here.

    opteryx-core's native file statistics (FileStats) profile the files the
    engine writes with this, so the pattern list and VERSION stay defined in
    one place - here - and an engine-written file's profile merges with a
    catalog-written one's.
    """
    blob = set_blob()
    if blob is None:
        return None
    return blob, list(_SPLITS), _NO_SPLIT_MASK, VERSION


def profile_column(vec: Any) -> list[int]:
    """One string vector's profile, or [] when this process cannot compute one.

    Layout: ``[VERSION, list_values, list_elements, element_bytes,
    sketch_len, hash0 .. hash(sketch_len-1), key0, count0, key1, count1,
    ...]`` where the hashes ascend (the element sketch), ``key = (value_mask
    << 32) | element_mask`` and keys ascend. Masks hold at most 31 bits and
    hashes 63, so every member fits a signed 64-bit integer.
    """
    blob = set_blob()
    if blob is None or not hasattr(vec, "pattern_profile"):
        return []
    result = vec.pattern_profile(blob, _SPLITS, _NO_SPLIT_MASK)
    if len(result) != 5:  # a kernel from before the element sketch
        return []
    counts, list_values, list_elements, element_bytes, sketch = result
    sketch = sorted(int(h) for h in sketch)
    out = [VERSION, int(list_values), int(list_elements), int(element_bytes), len(sketch)]
    out.extend(sketch)
    for key in sorted(counts):
        out.append(int(key))
        out.append(int(counts[key]))
    return out


def is_readable(profile: Iterable[int] | None) -> bool:
    """Whether `ProfileSum.add` would take this profile: present, well formed,
    and of a version in PATTERN_COUNTS. An older readable version is not
    stale: it lacks only the newer patterns, which `classify` leaves unnamed."""
    return ProfileSum().add(profile)


class ProfileSum:
    """Sums profiles of any readable version (PATTERN_COUNTS). Used per file
    across row groups (writer) and per column across files (`describe()`).

    `version` is the oldest version folded in, and `known_patterns` the
    patterns that version checked: bits past it are unknown in the sum, as
    in the oldest profile."""

    def __init__(self) -> None:
        self.counts: dict[int, int] = {}
        self.list_values = 0
        self.list_elements = 0
        self.element_bytes = 0
        self.sketch: list[int] = []
        self.version = VERSION

    @property
    def known_patterns(self) -> int:
        return PATTERN_COUNTS[self.version]

    def add(self, profile: Iterable[int] | None) -> bool:
        """Fold one profile in. False - and nothing folded - when it is
        missing, malformed, or of a version that is not read."""
        values = list(profile or ())
        if len(values) < _HEADER:
            return False
        try:
            values = [int(v) for v in values]
        except (TypeError, ValueError):
            return False
        if values[0] not in PATTERN_COUNTS:
            return False
        sketch_len = values[4]
        pairs = _HEADER + sketch_len
        if not 0 <= sketch_len <= SKETCH_SIZE or pairs > len(values) or (len(values) - pairs) % 2:
            return False
        self.version = min(self.version, values[0])
        self.list_values += values[1]
        self.list_elements += values[2]
        self.element_bytes += values[3]
        if sketch_len:
            self.sketch = sorted(set(self.sketch).union(values[_HEADER:pairs]))[:SKETCH_SIZE]
        for i in range(pairs, len(values), 2):
            self.counts[values[i]] = self.counts.get(values[i], 0) + values[i + 1]
        return True

    @property
    def value_count(self) -> int:
        return sum(self.counts.values())

    def profile(self) -> list[int]:
        """Back to the stored layout, as the oldest version folded in: a sum is
        only as complete as its least complete profile."""
        out = [self.version, self.list_values, self.list_elements, self.element_bytes]
        out.append(len(self.sketch))
        out.extend(self.sketch)
        for key in sorted(self.counts):
            out.append(key)
            out.append(self.counts[key])
        return out


def sketch_cardinality(sketch: list[int]) -> tuple[int, bool]:
    """Distinct elements from an element sketch: ``(count, is_exact)``.

    Below SKETCH_SIZE hashes the sketch holds every distinct element seen, so
    the count is exact. Full, it is the KMV estimate over the 63-bit hash
    range: (k - 1) * 2**63 / (largest kept hash + 1).
    """
    k = len(sketch)
    if k < SKETCH_SIZE:
        return k, True
    return int((k - 1) * (1 << 63) / (max(sketch) + 1)), False


def classify(total: ProfileSum) -> dict:
    """The content type of a column from its summed profile.

    Returns ``{}`` when no values were profiled. Otherwise:

    - ``content_type``: the TYPES entry that at least TYPE_SHARE of values
      match (every element, for a list value), highest share first, ties in
      TYPES order; None when none does. Only types the sum's profiles all
      checked are candidates - see ``content_types_unchecked``.
    - ``content_type_share``: that share (None with no type).
    - ``cast_to``: for a date, timestamp, integer or number column that is not
      a list, the type it could be cast to (CAST_TO); None otherwise. A
      recommendation: nothing is cast.
    - ``thousands_separator``: "," when the column's numbers are written with
      comma thousands separators ("1,234,567") - strip them before a cast;
      None otherwise. Such a column is a number column, not a comma list
      (GROUPED_NUMBER_SHARE).
    - ``list_delimiter``: "," or "\\t" when at least LIST_SHARE of values are
      lists split on it; None otherwise.
    - ``list_share``: the share of values that are lists on that delimiter
      (the larger of the two when neither qualifies).
    - ``list_element_avg_bytes``: mean trimmed bytes per element of the list
      values, when there are any.
    - ``content_shares``: {type: share} for every checked TYPES entry with any
      match.
    - ``content_types_unchecked``: TYPES entries some file's profile predates
      (an older VERSION), so they can be neither named nor ruled out; empty
      when every file checked every type.
    - ``list_element_count``: elements over all values - each list value's
      elements, plus one per other value.
    - ``list_element_distinct_count`` / ``list_element_distinct_exact``: the
      distinct elements among them, from the sketch; exact or an estimate.

    The element counters and the sketch count the pieces of a grouped number
    ("1", "234") as list elements: the writer splits it, and only the column
    as a whole says it was a number.
    """
    values = total.value_count
    if values <= 0:
        return {}
    known = total.known_patterns

    def _share(count: int) -> float:
        return round(count / values, 6)

    def _checked(name: str) -> bool:
        return BIT[name] < known

    def _count(value_bits: int = 0, element_bits: int = 0, without: int = 0) -> int:
        """Values whose value mask has every bit of `value_bits` and none of
        `without`, and whose element mask has every bit of `element_bits`."""
        return sum(
            c
            for key, c in total.counts.items()
            if (key >> 32) & value_bits == value_bits
            and not (key >> 32) & without
            and key & element_bits == element_bits
        )

    shares: dict[str, float] = {}
    for name in TYPES:
        if _checked(name):
            matched = _count(element_bits=1 << BIT[name])
            if matched:
                shares[name] = _share(matched)
    unchecked = [name for name in TYPES if not _checked(name)]

    distinct, exact = sketch_cardinality(total.sketch)

    content_type = None
    best = 0.0
    for name in TYPES:  # TYPES order breaks ties: only a strictly higher share wins
        share = shares.get(name, 0.0)
        if share >= TYPE_SHARE and share > best:
            content_type, best = name, share

    def _lists(name: str, without: int = 0) -> int:
        return _count(value_bits=1 << BIT[name], without=_NO_SPLIT_MASK | without)

    # Grouped numbers: "1,234" is a number or a two-element list, and only
    # the column can say which.
    thousands_separator = None
    grouped_int_bit = 1 << BIT["grouped_integer"]
    grouped_bit = grouped_int_bit | 1 << BIT["grouped_decimal"]
    if all(_checked(n) for n in ("grouped_integer", "grouped_decimal", "number", "comma_list")):
        grouped_ints = _count(value_bits=grouped_int_bit)
        grouped = grouped_ints + _count(value_bits=1 << BIT["grouped_decimal"])
        plain = _count(value_bits=1 << BIT["number"])
        if (
            grouped
            and grouped >= GROUPED_NUMBER_SHARE * _lists("comma_list")
            and grouped + plain >= GROUPED_NUMBER_SHARE * values
        ):
            thousands_separator = ","
            integers = grouped_ints + _count(value_bits=1 << BIT["integer"])
            if integers >= GROUPED_NUMBER_SHARE * values:
                content_type, best = "integer", _share(integers)
            else:
                content_type, best = "number", _share(grouped + plain)

    list_delimiter = None
    list_share = 0.0
    for name, delim in LIST_DELIMITERS:
        # A column of grouped numbers is not a comma list of their groups.
        split = _lists(name, without=grouped_bit if thousands_separator else 0)
        share = _share(split)
        if share > list_share:
            list_share = share
            list_delimiter = delim if share >= LIST_SHARE else None

    return {
        "content_type": content_type,
        "content_type_share": best if content_type else None,
        "cast_to": CAST_TO.get(content_type) if list_delimiter is None else None,
        "thousands_separator": thousands_separator,
        "list_delimiter": list_delimiter,
        "list_share": list_share,
        "list_element_avg_bytes": (
            round(total.element_bytes / total.list_elements, 3) if total.list_elements else None
        ),
        "content_shares": shares,
        "content_types_unchecked": unchecked,
        "list_element_count": total.list_elements + values - total.list_values,
        "list_element_distinct_count": distinct,
        "list_element_distinct_exact": exact,
    }
