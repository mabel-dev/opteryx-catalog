from __future__ import annotations

import importlib.util
import logging
import os
import re
import struct
import time
import uuid
from collections.abc import Iterable
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from ..alerts import report as _alert
from ..audit import emit_audit
from ..exceptions import AddFilesReadError
from ..exceptions import ForeignFilePathError
from ..exceptions import ManifestReadError
from ..exceptions import SnapshotAncestryTooDeep
from ..exceptions import SnapshotMissingError
from ..exceptions import SnapshotRaceError
from ..exceptions import SummaryInconsistencyError
from ..resource_types import ResourceType
from . import content_types
from .manifest import ParquetManifestEntry
from .manifest import ParquetManifestEntryAccumulator
from .manifest import append_manifest_entries
from .manifest import build_parquet_manifest_entry_from_bytes
from .manifest import build_parquet_manifest_entry_from_morsel
from .manifest import encode_parquet_manifest
from .manifest import manifest_file_paths
from .manifest import manifest_has_summary_columns
from .manifest import manifest_summary_rows
from .metadata import DatasetMetadata
from .metadata import Snapshot
from .metadata import provenance_fields_from_document
from .metadata import snapshot_is_tombstoned
from .metastore import Dataset
from .ownership import is_admissible_path
from .provenance import CLEAR
from .provenance import REWRITE
from .provenance import UNCHANGED
from .provenance import ReceiptMissing
from .provenance import effect_for_operation
from .provenance import is_self
from .provenance import merge_sources
from .provenance import normalize_produced_by
from .provenance import normalize_read_sources

# Stable node identifier for this process (hex-mac-hex-pid)
_NODE = f"{uuid.getnode():x}-{os.getpid():x}"

# How far `previous_user_snapshot` will walk back through maintenance commits
# looking for a user one. Each hop past the head can be a document read, so the
# bound is what stops one interactive query becoming thousands of them. Sized
# for the real gap between two user commits (compaction and statistics refresh,
# so single digits) with several orders of magnitude of headroom.
MAX_ANCESTOR_WALK = 200

# Commits an append may be rebased over (`SimpleDataset._rebase_onto_current`): they add
# rows or change no rows - compaction rewrites files, statistics-refresh touches only
# statistics. Anything not listed keeps the race (architect, 2026-11-03). A `schema`
# commit changes no rows; it is passed only when the schema it published merely ADDED
# columns (`_schema_only_adds_columns`, architect 2026-12-07).
REBASE_SAFE_OPERATIONS = frozenset(
    {"append", "add-files", "compact", "statistics-refresh", "schema"}
)

# add_files tries its commit this many times: the first, then a rebase per race lost.
ADD_FILES_COMMIT_ATTEMPTS = 3

# compaction_commit tries its commit this many times: the first, then one rebuild on the
# new head if it loses the pointer swap. Once, not add_files' three: a compaction that
# loses twice is on a table busy enough that the next pass will find it again.
COMPACTION_COMMIT_ATTEMPTS = 2

logger = logging.getLogger(__name__)


def _as_number_or_text(text: str):
    """A numeric string as a number, otherwise the string itself."""
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        # Not a number, return the string itself for display
        return text


# opteryx-core's native distogram when the engine is installed alongside the
# catalog; the catalog does not depend on it, so without it a cruder re-bin runs.
_HAS_OPTERYX = importlib.util.find_spec("opteryx") is not None


def _merged_distribution(file_hist_infos, global_min, global_max, bins: int) -> list[int]:
    """Re-bin per-file equal-width histograms onto `bins` buckets over the dataset's range.

    Each file's histogram spans that file's own min..max, so buckets cannot be
    added across files; they are re-placed on [global_min, global_max].
    """
    if _HAS_OPTERYX:
        return _distogram_distribution(file_hist_infos, global_min, global_max, bins)
    return _midpoint_distribution(file_hist_infos, global_min, global_max, bins)


def _distogram_distribution(file_hist_infos, global_min, global_max, bins: int) -> list[int]:
    from opteryx.third_party.maki_nage.distogram import Distogram
    from opteryx.third_party.maki_nage.distogram import count_up_to
    from opteryx.third_party.maki_nage.distogram import merge
    from opteryx.third_party.maki_nage.distogram import update

    dist_bin_count = max(50, bins * 5)
    global_d = Distogram(bin_count=dist_bin_count)
    for fmin, fmax, counts in file_hist_infos:
        fbins = len(counts)
        if fbins <= 0:
            continue
        temp = Distogram(bin_count=dist_bin_count)
        span = float(fmax - fmin) if fmax != fmin else 0.0
        for bi, cnt in enumerate(counts):
            if cnt <= 0:
                continue
            rep = float(fmin) if span == 0.0 else fmin + (bi + 0.5) * span / fbins
            update(temp, float(rep), int(cnt))
        global_d = merge(global_d, temp)

    distribution = [0] * bins
    total = int(global_d.count() or 0)
    if total == 0:
        return distribution
    prev = 0.0
    gmin = float(global_min)
    gmax = float(global_max)
    for i in range(1, bins + 1):
        edge = gmin + (i / bins) * (gmax - gmin)
        cum = count_up_to(global_d, edge) or 0.0
        distribution[i - 1] = round(cum - prev)
        prev = cum
    diff = total - sum(distribution)
    if diff != 0:
        distribution[-1] += diff
    return distribution


def _midpoint_distribution(file_hist_infos, global_min, global_max, bins: int) -> list[int]:
    # shortcut: each file bucket's whole count lands in the global bucket holding its
    # midpoint, coarse when file ranges are wide; install opteryx for the distogram merge.
    distribution = [0] * bins
    gspan = float(global_max - global_min)
    for fmin, fmax, counts in file_hist_infos:
        fbins = len(counts)
        if fbins <= 0:
            continue
        for bi, cnt in enumerate(counts):
            if cnt <= 0:
                continue
            rep = fmin + (bi + 0.5) * (fmax - fmin) / fbins
            gi = int((rep - global_min) / gspan * bins)
            distribution[min(max(gi, 0), bins - 1)] += int(cnt)
    return distribution


def _kmv_cardinality(hashes) -> tuple:
    """Distinct-value count from a min-k sketch: ``(count, is_exact)``.

    The sketch holds the 32 smallest distinct hashes seen. Fewer than 31 of
    them means the column had no more distinct values than that, so the count
    is EXACT; at 31 or more the sketch saturated and the KMV estimator takes
    over, whose relative standard error is roughly 1/sqrt(k-2) -- around 18% at
    k=32. Callers must keep the two apart: an estimate presented as a count
    gets quoted back as one.

    ``0`` with ``is_exact=False`` means "unknown", not "no values".

    Shared by the whole-column count and the ARRAY element count, which are the
    same sketch over different vectors -- rows in one case, the flat child in
    the other.
    """
    import heapq

    if not hashes:
        return 0, False
    try:
        smallest = heapq.nsmallest(32, hashes)
        k = len(smallest)
        if k < 31:
            return len(set(smallest)), True
        largest_of_smallest = max(smallest)
        if largest_of_smallest == 0:
            return len(set(smallest)), False
        return int((k - 1) * (1 << 64) / (largest_of_smallest + 1)), False
    except (TypeError, ValueError):
        # Members arrive through `_as_int`, so every one is an int and this
        # should be unreachable; it stays as a floor under the estimator rather
        # than letting one odd column fail a whole describe().
        return 0, False


_ORDINAL_NULL = -(2**63)
_U64 = (1 << 64) - 1
_SIGN = 1 << 63

_TEXT_FAMILIES = ("VARCHAR", "NVARCHAR", "CHAR", "STRING", "VARBINARY", "BLOB", "VARIANT")


def _is_text_type(type_name: str) -> bool:
    """Whether a stored type spelling names one of the ordinal TEXT families."""
    return (type_name or "").upper().strip().startswith(_TEXT_FAMILIES)


# The families whose manifest `min_lengths`/`max_lengths` are value lengths in
# bytes: the writer fills them from `Vector.char_class_stats()` for VARCHAR,
# NVARCHAR and VARBINARY only. VARIANT is left out (its lengths are not
# written as value lengths), and so is ARRAY, whose "length" is an element
# count - a different statistic.
_BYTE_LENGTH_FAMILIES = ("VARCHAR", "NVARCHAR", "CHAR", "STRING", "VARBINARY", "BLOB")


def _has_byte_lengths(type_name: str | None) -> bool:
    """Whether a column of this stored type carries value lengths in the manifest."""
    return (type_name or "").upper().strip().startswith(_BYTE_LENGTH_FAMILIES)


def _merge_file_lengths(acc: dict, minls, maxls, cidx: int, file_rows: int, null_count) -> None:
    """Fold one manifest entry's length range for one column into `acc`.

    Merging is min of mins and max of maxes, so the answer is exact over the
    files - an upper bound once rows are deleted, since a file's range is not
    narrowed by its delete vector.

    A file that contributes nothing is skipped rather than allowed to spoil
    the answer: an empty file, and one whose every row is null for this column
    (the writer records (0, 0) there, which would otherwise read as "the
    shortest value is empty"). A file whose length lists are non-empty but end
    before this column predates the column (schema evolution), so it holds no
    values for it either.

    Any other file without a length - a footer-only entry, an unreadable one,
    a writer that never computed lengths - makes the merged range UNKNOWN,
    because the longest value may be in exactly that file, and a maximum that
    leaves it out would be a lie told as a bound.
    """
    if file_rows <= 0:
        return
    if null_count is not None and null_count >= file_rows:
        return
    if (
        isinstance(maxls, (list, tuple))
        and isinstance(minls, (list, tuple))
        and maxls
        and minls
        and cidx >= len(maxls)
        and cidx >= len(minls)
    ):
        return
    min_len = _as_int(_at(minls, cidx))
    max_len = _as_int(_at(maxls, cidx))
    if min_len is None or max_len is None or min_len < 0 or max_len < min_len:
        acc["lengths_known"] = False
        return
    acc["min_length"] = min_len if acc["min_length"] is None else min(acc["min_length"], min_len)
    acc["max_length"] = max_len if acc["max_length"] is None else max(acc["max_length"], max_len)


def _merge_file_profile(acc: dict, profiles, cidx: int, file_rows: int, null_count) -> None:
    """Fold one manifest entry's content profile for one column into `acc`.

    Profiles are counts, so merging is a sum (`content_types.ProfileSum`). The
    same files are skipped as for lengths: empty, all-null for this column, or
    from before the column existed. Any other file without a readable profile -
    written before profiles existed, by a writer without tyran's pattern sets,
    or under a version that is not read - makes the column's content type
    UNKNOWN: its values may be exactly the ones that would change the answer.
    A profile of an older readable version merges; the patterns it predates
    stay unnamed (`content_types.classify`).
    """
    if file_rows <= 0:
        return
    if null_count is not None and null_count >= file_rows:
        return
    if isinstance(profiles, (list, tuple)) and profiles and cidx >= len(profiles):
        return
    if not acc["content"].add(_at(profiles, cidx)):
        acc["content_known"] = False


def _from_ordinal(value, type_name: str):
    """A stored ORDINAL min/max rendered back as the column's real value.

    Manifest bounds are ordinal KEYS, not values. `draken_ordinalize` maps every
    type onto a monotonic int64 so one typed array can carry a whole relation's
    mixed bounds, and both the catalog's own stats builder and an external
    refresh write that encoding. Nothing reversed it, so `describe()` - and
    through it OData's `Custom.Statistics.Min/Max` and the Studio - reported the
    KEY: a DECIMAL(6,1) whose real maximum is 1898.0 read as 18980, a FLOAT read
    as a 19-digit integer, and "no bound" read as -9223372036854775808.

    Each inverse below is the exact algebraic inverse of the matching
    `ordinalize_scalar_*` in `draken/ops/ordinalize.h`; that header is the
    contract, and any change to it invalidates this function:

      * widen (INTEGER, BOOLEAN, DATE/TIMESTAMP, INTERVAL, uint8/16/32) - the
        identity, so the ordinal already IS the value.
      * DECIMAL - the raw UNSCALED mantissa; multiplying back by 10**-scale
        restores it. (DECIMAL128 has no ordinalize entry at all, so a manifest
        cannot hold one of these keys for it.)
      * UINT64 - biased by the sign bit to fit int64; XOR restores it.
      * FLOAT32/64 - the IEEE-754 bits, with all 63 non-sign bits FLIPPED when
        the value was negative so signed int64 order matches value order. That
        transform is its own inverse, so applying it again and reading the bits
        back as a double is exact.

    TEXT is NOT handled here and returns None. Its key is the first eight
    content bytes packed big-endian and right-shifted by one, so it recovers a
    PREFIX, never the value: bytes past the eighth are gone and the eighth
    byte's low bit went with the shift. A prefix is a sound lower bound and an
    unsound upper one, so publishing it as `max` would be a number that is not
    the maximum. `_ordinal_text_prefix` exposes it where a prefix is honest -
    the cosmetic `min_display`/`max_display` channel - and nowhere else.

    A value that is not an ordinal at all (a bound written before the ordinal
    encoding, or one already stored as text) passes through untouched: this
    only ever reinterprets an int.
    """
    if value is None or isinstance(value, bool) or not isinstance(value, int):
        return value
    # ORDINAL_NULL means "this column had no non-null value here". Never let it
    # out as a number - as a bound it reads as a real, absurd minimum.
    if value == _ORDINAL_NULL:
        return None

    name = (type_name or "").upper().strip()

    if name.startswith("DECIMAL"):
        scale = _decimal_scale(name)
        return value / (10**scale) if scale else value

    if name.startswith(("FLOAT", "DOUBLE", "REAL")):
        bits = value & _U64
        if bits & _SIGN:
            bits = (~bits | _SIGN) & _U64
        return struct.unpack(">d", bits.to_bytes(8, "big"))[0]

    if name in ("UINT64", "UNSIGNED"):
        return (value & _U64) ^ _SIGN

    if name.startswith("BOOL"):
        return bool(value)

    if _is_text_type(name):
        return None

    # Every remaining family ordinalizes by widening, so the key is the value.
    return value


def _decimal_scale(name: str) -> int:
    """The scale out of a `DECIMAL(p, s)` spelling; 0 when it carries none."""
    match = re.search(r"\(\s*\d+\s*,\s*(\d+)\s*\)", name)
    return int(match.group(1)) if match else 0


def _ordinal_text_prefix(value):
    """The leading bytes a TEXT ordinal key was built from, as a string.

    Undoes `ordinalize_scalar_bytes8`: shift back left by one and read the
    eight big-endian bytes. Seven of them are exact; the eighth lost its low
    bit to the shift and is dropped rather than reported as a byte that may be
    off by one. Trailing NULs are the kernel's zero-padding for a value shorter
    than eight bytes, not content.

    This is a PREFIX. It is offered only as a display hint, never as `min`/`max`
    - see `_from_ordinal`.
    """
    if value is None or isinstance(value, bool) or not isinstance(value, int):
        return None
    if value == _ORDINAL_NULL or value < 0:
        return None
    prefix = ((value << 1) & _U64).to_bytes(8, "big")[:7].rstrip(b"\x00")
    if not prefix:
        return None
    # A multi-byte character straddling the cut is a partial sequence; replacing
    # it keeps a cosmetic hint cosmetic instead of costing the column a row.
    return prefix.decode("utf-8", errors="replace")


def _decode_minmax(v):
    """A manifest min/max value as something comparable, or None.

    Min/max statistics reach us as numbers, as text, or as the UTF-8 bytes a
    writer stored for a string column - optionally with a trailing 0xFF, which
    marks a bound that was truncated to fit. Numeric-looking text decodes to a
    number so that bounds written by an older writer still compare against
    ones written today; anything genuinely undecodable is None, meaning "this
    file offers no bound for this column", not "the bound is zero".
    """
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return v
    # For strings stored as string values (not bytes), return as-is
    if isinstance(v, str):
        # Try to parse as number for backward compatibility
        return _as_number_or_text(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        b = bytes(v)
        if b and b[-1] == 0xFF:
            b = b[:-1]
        try:
            return _as_number_or_text(b.decode("utf-8"))
        except UnicodeDecodeError:
            # Binary or mid-codepoint-truncated bound: nothing to display.
            return None
    return None


def _at(values: Any, index: int) -> Any:
    """`values[index]`, or None when that is not something this can index.

    The per-column statistics on a manifest entry are parallel arrays that are
    supposed to line up with the schema, but an entry written by an older
    version - or by a writer that saw a different column set - can be short,
    scalar, or absent. A statistic that isn't there is not an error: it costs
    that column a pruning hint for that one file and nothing else.
    """
    try:
        return values[index]
    except (IndexError, KeyError, TypeError):
        return None


def _as_int(value: Any) -> int | None:
    """`value` as an int, or None if it will not convert.

    Snapshot rows and their summary counters come straight out of Firestore,
    so these fields arrive as ints, as numeric strings from an older writer,
    or missing entirely. Unconvertible is "unknown" - deliberately None rather
    than 0, so each caller chooses its own fallback: 0 is right for a
    reporting counter and wrong for `_next_sequence_number`, where it would
    restart the counter behind every snapshot already written.
    """
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def snapshot_ancestry(head: Snapshot | None, snapshots: list[Snapshot]) -> list[Snapshot]:
    """`head` and every ancestor of it that is present in `snapshots`.

    The history a read at the head can see. A `rollback` moves the head
    backwards and leaves the snapshots it moved off LIVE - they keep their
    documents, they are still listed, and they are still readable by id - but
    they are not part of the current line of descent, and anything asking "what
    does this dataset's history look like from here" must not include them.

    Follows `parent_snapshot_id` rather than ordering by recency. Ordering
    cannot answer this: after a rollback the next commit's sequence number is
    allocated from what the writer had in memory, so a rolled-off snapshot can
    share a sequence number with a live one and no ordering separates them.
    Ancestry is the only thing that does.

    Purely in-memory, over a list the caller already holds - it never reads.
    A parent that is not in `snapshots` (expired, or a partial load) ends the
    walk, so the result is always "what can be seen from here", never a claim
    that nothing came before.
    """
    if head is None:
        return []

    by_id = {s.snapshot_id: s for s in snapshots}
    line: list[Snapshot] = []
    seen: set[int] = set()
    node: Snapshot | None = by_id.get(head.snapshot_id, head)
    while node is not None and node.snapshot_id not in seen:
        seen.add(node.snapshot_id)
        line.append(node)
        parent_id = node.parent_snapshot_id
        node = by_id.get(parent_id) if parent_id is not None else None
    return line


def visible_history(head: Snapshot | None, snapshots: list[Snapshot]) -> list[Snapshot]:
    """The snapshots that are part of the history a read at `head` sees.

    `rollback` moves the head backwards and leaves the snapshots it moved off
    LIVE - they keep their documents, they are still listed by `SHOW SNAPSHOTS`,
    and they are still readable by id. They are not part of the current history,
    though, and anything answering a question about "this dataset" as it stands
    must exclude them: "when did a human last change this?", "what may
    expiration delete?", "which snapshot was live at 3pm?".

    Ancestry is the answer where the chain is recorded, and it is EXACT. It is
    also the only thing that works: after a rollback the next commit's sequence
    number is allocated from what its writer had in memory, so a rolled-off
    snapshot can share a sequence number with a live one and no ordering
    separates the two.

    Where the chain is NOT recorded - snapshots written before
    `parent_snapshot_id` existed - there is nothing to walk, and ancestry would
    collapse the whole history to the head alone. Those datasets fall back to
    ordering, which is what they have always been read by and which is correct
    for them: a dataset with no parent links has never been rolled back, because
    rollback is newer than parent links are.

    Purely in-memory over a list the caller already holds; it never reads.
    """
    if head is None:
        return []

    if not any(s.parent_snapshot_id is not None for s in snapshots):
        # No chain recorded anywhere. Order is all there is - and nothing after
        # the head, which for such a dataset means nothing at all unless its
        # snapshots were loaded from somewhere that has more than the head.
        ceiling = (head.sequence_number or 0, head.snapshot_id or 0)
        return [s for s in snapshots if (s.sequence_number or 0, s.snapshot_id or 0) <= ceiling]

    return snapshot_ancestry(head, snapshots)


def select_last_user_snapshot(
    snapshots: list[Snapshot], lookback: int | None = None
) -> Snapshot | None:
    """The most recent USER-created snapshot in `snapshots`, or None.

    Shared by `SimpleDataset.last_user_snapshot` (UI: "when did a human last
    change this?") and snapshot expiration (which must not delete the last
    thing a user did). Both need the same answer from the same rule, so the
    rule lives here once.

    `lookback` bounds the search to that many most-recent snapshots; None
    searches all of them. Expiration passes a bound deliberately: a dataset
    written by a human once and then maintained automatically forever would
    otherwise pin its very first snapshot in storage indefinitely. Bounding
    the window means a user commit buried under a long tail of automated
    ones is eventually allowed to expire — imperfect, but a deliberate
    trade between honest history and unbounded retention.

    `user_created` must be explicitly True. None means "not known to be a
    user commit" and does not count — guessing would put a system commit in
    front of a user asking "what did I change?", which is the confusion this
    exists to prevent.

    Ordering is by `sequence_number` (the monotonic write counter), falling
    back to `snapshot_id` (a millisecond timestamp) on older rows that
    predate it — never by Firestore's document iteration order, which is
    lexicographic on the id string and only coincidentally numeric.
    """
    ordered = sorted(snapshots, key=lambda s: (s.sequence_number or 0, s.snapshot_id or 0))
    window = ordered if lookback is None else ordered[-lookback:]
    user_snapshots = [s for s in window if s.user_created is True]
    return user_snapshots[-1] if user_snapshots else None


@dataclass
class SchemaColumn:
    """Dependency-free column descriptor returned by :meth:`SimpleDataset.schema`.

    Field names (``name``/``type``/``element_type``/``precision``/``scale``/
    ``nullable``) match the generic external-schema convention Opteryx's
    ``OpteryxConnector._normalize_schema`` duck-types against, so the query
    engine reconstructs its own typed ``ColumnType`` on the other side — this
    module never needs to import opteryx-core or draken.
    """

    name: str
    type: str
    element_type: str | None = None
    precision: int | None = None
    scale: int | None = None
    nullable: bool = True
    # Stable, catalog-assigned field-id (see DatasetMetadata.next_field_id) —
    # None for schemas persisted before field-ids existed.
    id: int | None = None
    # Whether `type` was actually STORED, or is `_stored_type_display`'s
    # "VARCHAR" fallback for a column document that carried no type at all.
    #
    # The two are not the same claim, and `describe()` needs them apart: a text
    # column's manifest bound is an ordinal key that cannot be published as a
    # value, so it publishes none - and doing that to a column merely MISSING a
    # type would drop bounds that older, untyped documents still carry
    # correctly. Defaults True: every caller that names a type has declared it.
    type_is_declared: bool = True
    # The column's type OID on the SOURCE server, for a relation projected from
    # an external database (stored as `remote-type` by the workspace catalog
    # refresh). The engine type cannot say which server type the wire will carry
    # - several bind to one engine type - and the wire decoder is chosen by OID,
    # so the engine's PostgreSQL reader refuses a column without it. None for
    # every native column, and for an entry written before it was recorded.
    remote_type: int | None = None
    # What the column is FOR, when it is not ordinary data - e.g.
    # ``{"type": "vector_index", "describes": "body"}`` for the embedding
    # column an engine fills from `body` on every write. The engine derives
    # behaviour from it (a vector_index column is not part of ``SELECT *``);
    # the catalog stores it and hands it back unchanged, and never stores a
    # separate "hidden" flag. None for an ordinary column - stored ABSENT,
    # not null, so a column nobody gave a purpose carries no such key.
    purpose: dict | None = None


@dataclass
class RelationSchema:
    """Dependency-free stand-in for an Opteryx ``RelationSchema``."""

    name: str
    columns: list


def _schema_only_adds_columns(old, new) -> bool:
    """Whether `new` is `old` with columns appended: every column of `old` is in `new`
    with the same field id, name and type. False when either is unknown or `old` has
    a column with no field id - then nothing can be proven."""
    if old is None or new is None or any(c.id is None for c in old.columns):
        return False

    def shape(c):
        return (c.id, c.name, c.type, c.element_type, c.precision, c.scale)

    kept = {shape(c) for c in new.columns}
    return all(shape(c) in kept for c in old.columns)


def relation_schema_from_stored(name: str, stored_columns) -> RelationSchema:
    """Build a dependency-free RelationSchema from stored column documents.

    One reader for the stored column spelling, shared by a dataset's schema
    document and a view's inline schema, so the two cannot describe the same
    persisted shape differently.
    """
    return RelationSchema(
        name=name,
        columns=[
            SchemaColumn(
                name=c.get("name"),
                type=_stored_type_display(c),
                type_is_declared=c.get("type") is not None,
                element_type=c.get("element-type") or c.get("element_type"),
                precision=c.get("precision"),
                scale=c.get("scale"),
                nullable=c.get("nullable", True),
                id=c.get("id"),
                remote_type=c.get("remote-type"),
                purpose=c.get("purpose"),
            )
            for c in stored_columns or []
        ],
    )


def _stored_type_display(c: dict) -> str:
    """Render a stored column's type as the canonical display string (mirrors
    ``str(opteryx ColumnType)``), without needing any opteryx-core/draken
    import. Consumers that duck-type this string (this module's own
    ``describe()`` text-type check, or Opteryx's connector-side
    ``parse_column_type``) get the same result as the real type object would
    produce.
    """
    raw = c.get("type")
    name = getattr(raw, "name", None) or (str(raw) if raw is not None else "VARCHAR")
    name = name.upper()

    if name == "DECIMAL":
        precision = c.get("precision")
        scale = c.get("scale")
        if precision is not None and scale is not None:
            return f"DECIMAL({precision}, {scale})"
        return "DECIMAL(38, 9)"

    if name == "ARRAY":
        element = c.get("element-type") or c.get("element_type")
        return f"ARRAY<{element or 'VARIANT'}>"

    return name


@dataclass
class Datafile:
    """Wrapper for a manifest entry representing a data file."""

    entry: dict

    @property
    def file_path(self) -> str | None:
        return self.entry.get("file_path")

    @property
    def record_count(self) -> int:
        return int(self.entry.get("record_count") or 0)

    @property
    def file_size_in_bytes(self) -> int:
        return int(self.entry.get("file_size_in_bytes") or 0)

    def to_dict(self) -> dict:
        return dict(self.entry)

    @property
    def min_k_hashes(self) -> list:
        return self.entry.get("min_k_hashes") or []

    @property
    def histogram_counts(self) -> list:
        return self.entry.get("histogram_counts") or []

    @property
    def histogram_bins(self) -> int:
        return int(self.entry.get("histogram_bins") or 0)

    @property
    def min_values(self) -> list:
        return self.entry.get("min_values") or []

    @property
    def max_values(self) -> list:
        return self.entry.get("max_values") or []

    @property
    def field_ids(self) -> list:
        """Stable field-id per position in min_values/max_values/etc., parallel
        to those lists. Empty for manifest rows written before field-ids
        existed."""
        return self.entry.get("field_ids") or []

    @property
    def lower_bounds(self) -> dict[int, Any] | None:
        """min_values keyed by field-id instead of position. None when this
        entry has no field-ids (pre-migration manifest row) — callers must
        fall back to positional indexing of min_values in that case."""
        field_ids, min_values = self.field_ids, self.min_values
        if not field_ids or len(field_ids) != len(min_values):
            return None
        return {fid: v for fid, v in zip(field_ids, min_values) if fid is not None}

    @property
    def upper_bounds(self) -> dict[int, Any] | None:
        """max_values keyed by field-id — see lower_bounds."""
        field_ids, max_values = self.field_ids, self.max_values
        if not field_ids or len(field_ids) != len(max_values):
            return None
        return {fid: v for fid, v in zip(field_ids, max_values) if fid is not None}


# "no expectation" — distinct from None, which is a real value meaning "this
# dataset had no current snapshot yet" (the first commit of a fresh dataset).
_NO_SNAPSHOT_EXPECTATION = object()


def open_data_file_writer_at(
    io,
    location: str,
    field_id_by_name: dict[str, int],
    sorted_by: str | None = None,
    sorted_descending: bool = False,
    write_options: dict | None = None,
    statistics: bool = True,
) -> DataFileWriter:
    """Open one streaming data file under `location`, keyed by `field_id_by_name`.

    The file-naming, option-merging and accumulator wiring for every streamed
    data file, in ONE place. `SimpleDataset.open_data_file_writer` passes a
    registered dataset's own location and field-ids; `OpteryxCatalog.
    open_pending_data_file_writer` passes the ones a dataset that does not
    exist yet is ABOUT to be created with. Those two derivations differ and
    belong to their callers - everything after them is identical, and a second
    copy of it here is how a pending file would drift into a shape no reader of
    the finished dataset recognises.

    Writes nothing to any catalog document: the file is registered only by
    handing the entry `close` returns to a commit that takes entries.

    `statistics=False` is for a writer that describes its own files (opteryx-
    core computes the manifest's statistics natively and commits them as a
    manifest): nothing is accumulated, and `close` returns a `WrittenDataFile`
    - where the file landed and its counts - instead of an entry.
    """
    from rugo.parquet import open_parquet_writer

    from ..iops.fileio import WRITE_PARQUET_OPTIONS

    fname = f"{time.time_ns():x}-{_NODE}.parquet"
    data_path = f"{location}/data/{fname}"

    options = dict(WRITE_PARQUET_OPTIONS if write_options is None else write_options)
    if sorted_by is not None:
        options["sorted_by"] = sorted_by
        options["sorted_descending"] = sorted_descending

    stream = io.new_output(data_path).create()
    accumulator = (
        ParquetManifestEntryAccumulator(field_id_by_name=field_id_by_name, exact_histograms=False)
        if statistics
        else None
    )
    handle = DataFileWriter(
        data_path, stream, None, accumulator, field_id_by_name, location=location
    )
    handle._writer = open_parquet_writer(handle._sink, **options)
    return handle


@dataclass(frozen=True)
class WrittenDataFile:
    """A finished data file a statistics=False writer produced: where it landed
    and its counts. Its manifest row is the caller's to build."""

    file_path: str
    file_size_in_bytes: int
    record_count: int
    row_group_count: int


class DataFileWriter:
    """One data file, written a row group at a time, described on close.

    Produced by ``SimpleDataset.open_data_file_writer``. Each ``write_row_group``
    encodes the morsel as one parquet row group, streams its bytes to storage
    and folds its statistics into the manifest entry ``close`` returns - so the
    finished file never has to be read back to be registered. Memory is one
    row group plus the upload chunk in flight, however large the file grows.

    ``uncompressed_size_in_bytes`` is the running total in the manifest's own
    unit; a caller rolling to a new file at a target size reads it after each
    row group. ``abort`` discards the file: no object is created and no entry
    is returned. Neither ``close`` nor ``abort`` is called for you - a writer
    dropped without either leaves an unfinished upload session, which storage
    expires on its own.
    """

    def __init__(
        self,
        data_path: str,
        stream,
        writer,
        accumulator,
        field_id_by_name: dict[str, int],
        location: str | None = None,
    ):
        self._data_path = data_path
        self._location = location
        self._stream = stream
        self._writer = writer
        # None: the caller describes the file itself (statistics=False)
        self._accumulator = accumulator
        self._field_id_by_name = dict(field_id_by_name)
        self._records = 0
        self._row_groups = 0
        self._bytes_written = 0
        self._done = False

    # The parquet writer pushes byte chunks here; they go straight to storage.
    def _sink(self, chunk: bytes) -> None:
        self._bytes_written += len(chunk)
        self._stream.write(chunk)

    @property
    def location(self) -> str | None:
        """The dataset location this file is written under. For a pending (CTAS)
        writer it is the location the dataset will be created with, which the
        caller hands to later writers and to `create_dataset(location=...)`."""
        return self._location

    @property
    def data_path(self) -> str:
        return self._data_path

    @property
    def field_id_by_name(self) -> dict[str, int]:
        """The field-ids this file's statistics are keyed by - the dataset's,
        or for a pending dataset the ones it is about to be created with."""
        return dict(self._field_id_by_name)

    @property
    def record_count(self) -> int:
        return self._records

    @property
    def row_group_count(self) -> int:
        return self._row_groups

    @property
    def uncompressed_size_in_bytes(self) -> int:
        if self._accumulator is None:
            raise ValueError(
                "a writer opened with statistics=False does not measure its file; "
                "the caller that describes it does"
            )
        return self._accumulator.uncompressed_size_in_bytes

    def write_row_group(self, morsel) -> None:
        if self._done:
            raise ValueError(f"write_row_group on a finished writer for '{self._data_path}'")
        # Statistics first: a column the stats kernels refuse is found before
        # any bytes of this row group are encoded or sent.
        if self._accumulator is not None:
            self._accumulator.add(morsel)
        self._writer.write_row_group(morsel)
        self._records += int(morsel.num_rows)
        self._row_groups += 1

    def close(self) -> ParquetManifestEntry | WrittenDataFile:
        """Finish the file and return its manifest entry - or, for a writer
        opened with statistics=False, where it landed and its counts."""
        if self._done:
            raise ValueError(f"close on a finished writer for '{self._data_path}'")
        if self._row_groups == 0:
            raise ValueError(
                f"close on '{self._data_path}' with no row groups written; abort it instead"
            )
        self._done = True
        self._writer.close()  # footer, through _sink
        self._stream.close()  # the upload succeeds or raises here
        if self._accumulator is None:
            return WrittenDataFile(
                self._data_path, self._bytes_written, self._records, self._row_groups
            )
        return self._accumulator.finish(self._data_path, self._bytes_written)

    def abort(self) -> None:
        """Discard the file. Best-effort on the wire; never raises past a caller
        that is already handling the failure which brought it here."""
        if self._done:
            return
        self._done = True
        # The parquet writer holds no footer worth writing over a truncated
        # file; dropping it releases its native buffers.
        self._writer = None
        try:
            self._stream.abort()
        except Exception:  # storage boundary, see docstring
            logger.warning(
                "Could not abort data file write of '%s'", self._data_path, exc_info=True
            )


# Column types whose stale entries a refresh re-reads for a content profile
# (`content_profiles`), and for an exact sum (`sums_hi`/`sums_lo`), by the
# stored type's base name - the legacy spellings included, since schemas
# persisted before the canonical names still carry them. Binary columns are
# left out of the first: the builder tries them, but binary values (hashes,
# record ids) mostly yield no profile, so a refreshed file still has none and
# every refresh would re-read it for nothing - 425 of common_crawl's 436 files
# on 2026-12-13, through one VARBINARY column.
_PROFILED_TYPE_NAMES = frozenset({"VARCHAR", "NVARCHAR", "STRING", "TEXT"})
_SUMMED_TYPE_NAMES = frozenset(
    {
        "INT8",
        "INT16",
        "INT32",
        "INT64",
        "UINT8",
        "UINT16",
        "UINT32",
        "UINT64",
        "INTEGER",
        "INT",
        "BIGINT",
        "TINYINT",
        "SMALLINT",
    }
)


def _type_base_name(type_value) -> str:
    """'TIMESTAMP[US]' -> 'TIMESTAMP', 'DECIMAL(10, 2)' -> 'DECIMAL'."""
    name = str(getattr(type_value, "name", type_value) or "").upper()
    return re.split(r"[\[(]", name, maxsplit=1)[0].strip()


_WORKER_IO: dict = {}


def _fresh_entry_for_file(io_class, path: str, field_id_by_name: dict) -> dict:
    """Rebuild one data file's manifest entry from its bytes. Module-level so a
    process pool can run it: each worker process builds one IO of `io_class`
    (no-argument constructor, as `GcsFileIO` and `FileIO` have) and keeps it."""
    io = _WORKER_IO.get(io_class)
    if io is None:
        io = _WORKER_IO[io_class] = io_class()
    return _fresh_entry_from_io(io, path, field_id_by_name)


def _fresh_entry_from_io(io, path: str, field_id_by_name: dict) -> dict:
    with io.new_input(path).open() as f:
        data = f.read()
    fresh = build_parquet_manifest_entry_from_bytes(
        data, path, len(data), field_id_by_name=field_id_by_name
    ).to_dict()
    # The data file knows nothing of merge-on-read deletes; the commit takes
    # them from the head's entry, never from here.
    fresh.pop("delete_file_path", None)
    fresh.pop("deleted_record_count", None)
    return fresh


def _entry_lacks_statistics(entry: dict, wanted: list) -> bool:
    """Whether a manifest entry is missing a statistic today's builders write:
    a readable content profile for a string column (any version in
    `content_types.PATTERN_COUNTS`: an older one lacks only the newer
    patterns, and re-reading every file for those is what the prefix
    versioning exists to avoid), or
    an exact sum for an integer column. `wanted` is ``[(field_id, schema
    position, "profile" | "sum"), ...]``. A column the file does not carry (by
    field id) and an empty file need nothing."""
    if int(entry.get("record_count") or 0) <= 0:
        return False
    field_ids = entry.get("field_ids") or []
    position_of = {}
    for position, fid in enumerate(field_ids):
        if fid is not None and int(fid) not in position_of:
            position_of[int(fid)] = position
    profiles = entry.get("content_profiles") or []
    sums_hi = entry.get("sums_hi") or []
    for field_id, schema_position, kind in wanted:
        if position_of:
            position = position_of.get(field_id) if field_id is not None else schema_position
        else:
            position = schema_position
        if position is None:
            continue
        if kind == "profile":
            profile = profiles[position] if position < len(profiles) else None
            if not content_types.is_readable(profile):
                return True
        elif (sums_hi[position] if position < len(sums_hi) else None) is None:
            return True
    return False


@dataclass
class SimpleDataset(Dataset):
    # This catalog's own stats builder writes ordinal keys -- see
    # catalog/manifest.py's compressible-categories note, and the contract
    # on `Dataset.bounds_are_ordinal`.
    bounds_are_ordinal = True

    identifier: str
    _metadata: DatasetMetadata
    io: Any = None
    catalog: Any = None

    @property
    def metadata(self) -> DatasetMetadata:
        return self._metadata

    def _next_sequence_number(self) -> int:
        """Calculate the next sequence number.

        Uses the current snapshot's sequence number + 1. Works efficiently
        with load_history=False since we only need the most recent snapshot,
        not the full history.

        Every path returns a number greater than one already on record, or 1
        only when nothing on record has one. Restarting the counter behind
        existing snapshots would silently reorder history: `sequence_number`
        is the primary sort key in `select_last_user_snapshot` and in
        expiration, so a snapshot numbered 1 sitting behind a hundred others
        is not a cosmetic wart - it moves which commit those read as current.

        Returns:
            The next sequence number (highest known sequence + 1, or 1 if none is known).
        """
        if not self.metadata.snapshots:
            # No snapshots yet - this is the first one
            return 1

        # Get the current (most recent) snapshot - should have the highest sequence number
        current = self.snapshot()
        seq = _as_int(getattr(current, "sequence_number", None))
        if seq is not None:
            return seq + 1

        # The current snapshot has no usable number: either it predates the
        # field, or `snapshot()` fell back to the in-memory list and found
        # nothing. Take the highest number actually on record rather than
        # restarting. Only a dataset whose snapshots ALL predate the field
        # reaches 1 here, which is the one case where 1 is honest.
        known = [
            number
            for number in (
                _as_int(getattr(snap, "sequence_number", None)) for snap in self.metadata.snapshots
            )
            if number is not None
        ]
        return max(known) + 1 if known else 1

    def current_sequence_number(self) -> int:
        """This dataset's highest sequence number, or 0 when it has none.

        The anchor comparison in `fork_state` is against this. Deliberately
        NOT `_next_sequence_number() - 1`: that method invents a number for a
        dataset with no snapshots at all, and here the honest answer for one
        is zero rather than a hypothetical.
        """
        current = self.snapshot()
        seq = _as_int(getattr(current, "sequence_number", None))
        if seq is not None:
            return seq
        known = [
            number
            for number in (
                _as_int(getattr(snap, "sequence_number", None))
                for snap in (self.metadata.snapshots or ())
            )
            if number is not None
        ]
        return max(known) if known else 0

    def fork_state(self, upstream: SimpleDataset | None = None) -> dict | None:
        """How far this fork has diverged from its upstream, both ways.

        `None` for a dataset that is not a fork. Otherwise
        `{upstream, base_snapshot, revisions_behind, revisions_ahead,
        last_sync_ms}` (docs/design/FORKS_DESIGN.md S6).

        BOTH NUMBERS ARE UPPER BOUNDS, and every caller must word them that
        way - "at most 3 revisions behind", never "3 commits behind". Sequence
        numbers advance on EVERY commit, maintenance included, so a difference
        of 3 may be three inserts or it may be two compactions and a statistics
        refresh that changed not one row. Zero is the exact answer, and it is
        the one that matters and the one the common case gets: nothing
        whatsoever has happened on that side.

        Costs one integer comparison per side. `revisions_ahead` needs nothing
        beyond this dataset, which is already loaded; `revisions_behind` needs
        the upstream's current sequence, so an `upstream` already in hand is
        used and otherwise one is loaded. A caller that only wants drift can
        pass nothing and read `revisions_ahead`.
        """
        fork = getattr(self.metadata, "fork", None)
        if fork is None:
            return None

        ahead = max(0, self.current_sequence_number() - fork.target.sequence_number)

        behind = 0
        if upstream is None and self.catalog is not None:
            try:
                upstream = self.catalog.load_dataset(fork.source.dataset)
            except Exception:  # noqa: BLE001 - catalog boundary; see below
                # Best-effort, and only for the BEHIND half. An upstream that
                # cannot be loaded right now is a display problem, not a
                # correctness one: nothing is deleted or written on the
                # strength of this number. The pin (S5.1) and the drop/rename
                # refusals (S5.3) are what actually protect the relationship,
                # and none of them read this.
                upstream = None
        if upstream is not None:
            behind = max(0, upstream.current_sequence_number() - fork.source.sequence_number)

        return {
            "upstream": fork.source.dataset,
            "base_snapshot": fork.source.snapshot_id,
            "revisions_behind": behind,
            "revisions_ahead": ahead,
            "last_sync_ms": fork.target.last_sync_ms,
        }

    def snapshot(self, snapshot_id: int | None = None, user_only: bool = False) -> Snapshot | None:
        """Return a Snapshot.

        - If `snapshot_id` is None, return the in-memory current snapshot.
        - If a `snapshot_id` is provided, answer it from `metadata.snapshots`
          when this load already holds it, and otherwise read the Firestore
          document, seeding the catalog's `_snapshot_cache` with what comes
          back.
        - If `user_only` is True (with no `snapshot_id`), return the most
          recent USER-created snapshot instead of the current one — see
          `last_user_snapshot`.

        The catalog's `_snapshot_cache` is NOT consulted here. It lives as long
        as the process, and expiration tombstones a snapshot document IN PLACE,
        so a copy cached while the snapshot was live goes on answering for a
        version whose files may already be gone. That is how a long-lived worker
        walked `VERSION AS OF PREVIOUS` into an expired snapshot on
        opteryx.test.pypi_large.

        This used to try Firestore first and treat memory as the failure path,
        which cost a document read per call for a snapshot `load_dataset()` had
        just fetched. `get_dataset_metadata()` asks for the same id twice — once
        via `scan()`, once via `manifest_sketch_vectors()` — so planning a
        single-table query made three document reads of one document.
        """
        if user_only:
            if snapshot_id is not None:
                # Contradictory: one asks for a specific snapshot, the other
                # for whichever is the latest user one. Refuse rather than
                # silently honouring one and ignoring the other.
                raise ValueError(
                    "snapshot(): `user_only=True` cannot be combined with an explicit "
                    "`snapshot_id`; pass one or the other"
                )
            return self.last_user_snapshot()

        # Current snapshot: keep in memory for fast access
        if snapshot_id is None:
            return self.metadata.current_snapshot()

        # Already in memory: load_dataset() puts the current snapshot here, and
        # load_history=True puts every live one here.
        for s in self.metadata.snapshots:
            if s.snapshot_id == snapshot_id:
                return s

        # Try Firestore document lookup when catalog attached
        if self.catalog:
            try:
                collection, dataset_name = self.identifier.split(".")
                # The identifier split stays inside the try with the read it
                # keys: an identifier that is not `collection.dataset` raises
                # here, and that has always degraded to `None` rather than
                # propagating out of a read-only lookup.
                cache_key = (collection, dataset_name, snapshot_id)
                doc = (
                    self.catalog._dataset_doc_ref(collection, dataset_name)
                    .collection("snapshots")
                    .document(str(snapshot_id))
                    .get()
                )
                if doc.exists:
                    sd = doc.to_dict() or {}
                    if snapshot_is_tombstoned(sd):
                        # Expired. The document is kept for the restore window
                        # (see SNAPSHOT_EXPIRED_AT_KEY) but the data behind it
                        # is no longer guaranteed, and every other reader of a
                        # snapshot by id - the tag path, rollback, the history
                        # loader - refuses one. Answering with it here made
                        # `VERSION AS OF <expired id>` plan a scan over files
                        # that may be gone, and made a provenance receipt's
                        # `source_exists` say a retired version was live.
                        # Not cached: the cache is for immutable artifacts.
                        return None
                    snap = Snapshot(
                        snapshot_id=int(sd.get("snapshot-id") or snapshot_id),
                        timestamp_ms=int(sd.get("timestamp-ms", 0)),
                        author=sd.get("author"),
                        sequence_number=sd.get("sequence-number", 0),
                        user_created=sd.get("user-created"),
                        manifest_list=sd.get("manifest"),
                        schema_id=sd.get("schema-id"),
                        summary=sd.get("summary", {}),
                        operation_type=sd.get("operation-type"),
                        parent_snapshot_id=sd.get("parent-snapshot-id"),
                        commit_message=sd.get("commit-message"),
                        **provenance_fields_from_document(sd),
                    )
                    # Seed the id-keyed cache the same way load_dataset() does.
                    # Its reader is the head lookup there, and a head is never
                    # expired; this method never reads it.
                    self.catalog._snapshot_cache[cache_key] = snap
                    return snap
            except Exception as exc:  # noqa: BLE001 - Firestore client boundary
                # The google-cloud-firestore surface raises a wide, mostly
                # undocumented family here (transport, deadline, auth refresh)
                # on top of the KeyError/TypeError a drifted document shape
                # produces, so this catches broadly on purpose. It is a
                # read-only lookup with an in-memory answer available, so it
                # degrades rather than failing - but it says so.
                logger.debug(
                    "Snapshot %s of %s unreadable from Firestore (%s); using in-memory snapshots",
                    snapshot_id,
                    self.identifier,
                    exc,
                )

        # No in-memory copy, no cached copy, and either no catalog to ask or a
        # read that did not answer. There is nowhere left to look - the search
        # of `metadata.snapshots` that used to sit here has moved above the
        # remote read, so reaching this point already means it missed.
        return None

    def last_user_snapshot(self, lookback: int | None = None) -> Snapshot | None:
        """The most recent snapshot a USER created, or None if there is none.

        `lookback` bounds the search to that many most-recent snapshots
        (None = search all of them). See `select_last_user_snapshot`.

        The current snapshot is frequently NOT one: compaction, expiration and
        statistics refresh (`refresh_manifest`) all commit snapshots of their
        own, so a dataset nobody has written to for a week can still show a
        commit from minutes ago. Surfacing that in a UI as "your last commit"
        invites the reasonable question of why there are commits the user
        never made. This answers "when did a HUMAN last change this data?"
        instead.

        `user_created` is authoritative here: every writer sets it (True for
        `append`/`overwrite`/`truncate`, False for the maintenance
        operations), so only an explicit True counts — a missing or None
        value is treated as "not known to be a user commit" rather than
        assumed to be one, since guessing wrong reintroduces exactly the
        confusion this exists to remove.

        Cost: the in-memory `metadata.snapshots` list normally holds only the
        current snapshot (`load_dataset(load_history=False)` is the default),
        so when that one is not user-created this streams the snapshots
        subcollection and picks the winner client-side. That mirrors how the
        rest of this module reads snapshots — no `where`/`order_by` query, so
        no composite index to provision — and it is a UI-facing lookup, not a
        query-plan hot path. When the current snapshot IS user-created, which
        is the common case, it returns immediately with no extra read.
        """
        head = self.metadata.current_snapshot()
        if head is not None and head.user_created is True:
            return head

        candidates: list = []
        if self.catalog:
            try:
                collection, dataset_name = self.identifier.split(".")
                # pylint: disable=protected-access
                snaps_coll = self.catalog._snapshots_collection(collection, dataset_name)
                candidates = [
                    self.catalog._snapshot_from_dict(doc.to_dict() or {})
                    for doc in snaps_coll.stream()
                ]
            except Exception as exc:  # noqa: BLE001 - Firestore client boundary, see snapshot()
                # Fall through to whatever is already in memory rather than
                # failing a read-only lookup outright.
                logger.debug(
                    "Snapshot stream for %s failed (%s); ranking in-memory snapshots instead",
                    self.identifier,
                    exc,
                )
                candidates = []

        if not candidates:
            candidates = list(self.metadata.snapshots)

        # Only the head's own line of descent counts. A rollback moves the head
        # backwards and leaves the snapshots it moved off live and readable, so
        # ranking the whole set would answer "when did a human last change
        # this?" with a commit that is no longer part of the data anyone can
        # see. Those snapshots are history that was undone, not history.
        if head is not None:
            candidates = visible_history(head, candidates)

        return select_last_user_snapshot(candidates, lookback=lookback)

    def previous_user_snapshot(self) -> Snapshot | None:
        """The version of the data BEFORE the one a read sees now, or None.

        This is what `VERSION AS OF PREVIOUS` means. Someone asking for the
        previous version is asking about their data, not about the commit log:
        compaction and statistics refresh rewrite files without changing a
        single row, and a `parent_snapshot_id` hop that lands on one of those
        answers the question with the SAME DATA the unqualified read returns.
        That is the worst possible answer - it looks like a successful
        time-travel read and is indistinguishable from one.

        So the walk skips every snapshot that is not `user_created`, twice: once
        to find the user commit the head currently rests on (which IS the
        current version of the data, and may be the head itself), and again from
        that commit's parent to find the one before it.

        The walk follows `parent_snapshot_id` rather than ranking snapshots by
        recency, because after a `rollback` the newest snapshots are not
        ancestors of the head at all - they are the version that was undone.

        The walk reads lineage RECORDS, not versions (`_snapshot_record`).
        Expiration routinely tombstones the maintenance commits between the head
        and the previous version, and the current user commit too, and a
        tombstoned document still names its parent. Only the answer has to be
        readable, and its record says whether it is. Refusing tombstones on
        every hop is what lost the previous
        version of opteryx.test.pypi_large: the walk stopped short, expiration
        stopped protecting the version, and the next run retired it.

        Cost is one document read per hop that is not already in memory, and
        the gap between two user commits is normally zero to a few maintenance
        commits. `SnapshotAncestryTooDeep` bounds the pathological case.
        """
        previous, _lineage = self.previous_version_lineage()
        if previous is None:
            return None

        if previous.expired_at_ms is not None:
            # There IS a previous version, we just cannot read it, and saying
            # "there is none" would be a different and wrong answer.
            raise SnapshotMissingError(
                f"The previous version of {self.identifier}, snapshot "
                f"{previous.snapshot_id}, has expired and can no longer be read."
            )
        return previous

    def previous_version_lineage(self) -> tuple[Snapshot | None, list[Snapshot]]:
        """The previous version's record, and every record walked to reach it.

        The list runs from the head back to the previous version inclusive, or
        to the root when there is none (then the version is None). Its entries
        may be tombstoned. Expiration's purge sweep keeps these records, because
        losing any one of them breaks the walk that `VERSION AS OF PREVIOUS`
        and the previous-version retention both depend on; see
        `SnapshotExpiration.purge_snapshot_tombstones`.
        """
        head = self.metadata.current_snapshot()
        if head is None:
            return None, []

        lineage: list[Snapshot] = []
        current_version = self._walk_to_user_snapshot(head, lineage)
        if current_version is None or current_version.parent_snapshot_id is None:
            return None, lineage
        previous = self._walk_to_user_snapshot(self._lineage_parent(current_version), lineage)
        return previous, lineage

    def _lineage_parent(self, node: Snapshot) -> Snapshot:
        """The record of `node`'s parent; raises when none remains.

        Raised rather than answered with None: None would end the walk as if
        `node` were the root, and report "no previous version" for a dataset
        whose history is merely incomplete.
        """
        parent = self._snapshot_record(node.parent_snapshot_id)
        if parent is None:
            raise SnapshotMissingError(
                f"The history of {self.identifier} is incomplete: snapshot "
                f"{node.snapshot_id} names parent {node.parent_snapshot_id}, and no "
                "record of it remains, so the previous version cannot be traced."
            )
        return parent

    def _snapshot_record(self, snapshot_id: int) -> Snapshot | None:
        """`snapshot_id`'s record, live OR tombstoned; None when none remains.

        For walking lineage. A tombstoned record carries `expired_at_ms` and is
        not a version anyone may read. Every record is either this load's live
        copy or a fresh document read, never the process-long `_snapshot_cache`,
        so `expired_at_ms` is current and the walk's answer needs no second read
        to know whether it can be read.

        Read failures propagate. None means "no record exists", and reporting a
        transport error as that would be a wrong answer about the history.
        """
        for s in self.metadata.snapshots:
            if s.snapshot_id == snapshot_id:
                return s
        if not self.catalog:
            return None

        collection, dataset_name = self.identifier.split(".")
        # shortcut: every hop not in this load's memory is a document read on
        # every walk; a lineage-only cache (parents never change) would make
        # repeats free if PREVIOUS shows up in planning time.
        # pylint: disable=protected-access
        doc = (
            self.catalog._dataset_doc_ref(collection, dataset_name)
            .collection("snapshots")
            .document(str(snapshot_id))
            .get()
        )
        if not doc.exists:
            return None
        return self.catalog._snapshot_from_dict(doc.to_dict() or {})

    def _walk_to_user_snapshot(self, start: Snapshot, lineage: list[Snapshot]) -> Snapshot | None:
        """`start`, or the nearest user-created record behind it; None at the root.

        Appends every record it visits to `lineage`. `user_created` must be
        explicitly True, for the reason `select_last_user_snapshot` gives: a
        missing value means "not known to be a user commit", and counting it as
        one puts a maintenance commit in front of somebody asking what they
        changed.
        """
        node = start
        for _ in range(MAX_ANCESTOR_WALK):
            lineage.append(node)
            if node.user_created is True:
                return node
            if node.parent_snapshot_id is None:
                return None
            node = self._lineage_parent(node)

        raise SnapshotAncestryTooDeep(
            f"Gave up walking the ancestors of snapshot {start.snapshot_id} on "
            f"{self.identifier} after {MAX_ANCESTOR_WALK} hops without finding a "
            "user commit. Name the snapshot id you want instead of PREVIOUS."
        )

    def _get_node(self) -> str:
        """Return the stable node identifier for this process.

        Uses a module-level constant to avoid per-instance hashing/caching.
        """
        return _NODE

    def snapshots(self) -> Iterable[Snapshot]:
        return list(self.metadata.snapshots)

    def expired_snapshots(self) -> Iterable[Snapshot]:
        """The tombstones: retired, not yet purged, and NOT readable.

        Empty unless the dataset was loaded with
        `load_dataset(..., load_history=True, include_expired=True)` - every
        other load drops these documents on the floor, deliberately. The files
        behind them are in the orphan quarantine or GCS soft-delete, so a row
        here says a version existed and may still be restorable
        (`scripts/restore_snapshot.py`), never that it can be read: reading one
        by id is refused on every path, including `snapshot()` above.
        """
        return list(self.metadata.expired_snapshots)

    def schema(self, schema_id: str | None = None) -> RelationSchema | None:
        """Return a stored schema description.

        If `schema_id` is None, return the current schema (by
        `metadata.current_schema_id` or last-known schema). If a
        specific `schema_id` is provided, attempt to find it in the
        in-memory `metadata.schemas` list and, failing that, fetch it
        from the catalog's `schemas` subcollection when a catalog is
        attached.

        Returns the stored schema dict (contains keys like `schema_id`,
        `columns`, `timestamp-ms`, etc.) or None if not found.
        """
        # Determine which schema id to use
        sid = schema_id or self.metadata.current_schema_id

        # If no sid and a raw schema is stored on the metadata, return it
        if sid is None:
            return getattr(self.metadata, "schema", None)

        # Fast path: if this is the current schema id, prefer the cached
        # current schema (99% case) rather than scanning the entire list.
        sdict = None
        if sid == self.metadata.current_schema_id:
            if getattr(self.metadata, "schemas", None):
                last = self.metadata.schemas[-1]
                if last.get("schema_id") == sid:
                    sdict = last
            else:
                # A schema stored directly on the metadata is already a
                # RelationSchema - the document load builds it where it enters
                # (OpteryxCatalog._build_dataset) - so it is the answer.
                raw = getattr(self.metadata, "schema", None)
                if raw is not None:
                    return raw

        # If not the current schema, or cached current not present,
        # prefer to load the schema document from the backend (O(1) doc get).
        if sdict is None and self.catalog:
            try:
                collection, dataset_name = self.identifier.split(".")
                doc = (
                    self.catalog._dataset_doc_ref(collection, dataset_name)
                    .collection("schemas")
                    .document(sid)
                    .get()
                )
                sdict = doc.to_dict() or None
            except Exception as exc:  # noqa: BLE001 - Firestore client boundary, see snapshot()
                logger.debug(
                    "Schema %s of %s unreadable from Firestore (%s); trying in-memory schemas",
                    sid,
                    self.identifier,
                    exc,
                )
                sdict = None

        # As a last-resort when no catalog is attached, fall back to an
        # in-memory search for compatibility (offline/unit-test mode).
        if sdict is None and not self.catalog:
            for s in self.metadata.schemas or []:
                if s.get("schema_id") == sid:
                    sdict = s
                    break

        if sdict is None:
            return None

        # Build a dependency-free RelationSchema from the stored column
        # metadata (see SchemaColumn/RelationSchema above).
        return relation_schema_from_stored(self.identifier, sdict.get("columns"))

    def _field_id_by_name(self) -> dict[str, int]:
        """Current schema's name->field_id mapping, for keying manifest stats.

        Returns an empty dict for schemas with no catalog-assigned ids (e.g.
        datasets created before field-ids existed and not yet backfilled) —
        callers must treat that as "no field-ids available", not an error.
        """
        schema = self.schema()
        if schema is None:
            return {}
        return {col.name: col.id for col in schema.columns if getattr(col, "id", None) is not None}

    def append(
        self,
        table: Any,
        author: str | None = None,
        commit_message: str | None = None,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
    ):
        """Append a draken Morsel:

        - write a Parquet data file via `self.io`
        - create a simple Parquet manifest (one entry)
        - persist manifest and snapshot metadata using the attached `catalog`
        """
        snapshot_id = self._allocate_snapshot_id()

        if not hasattr(table, "num_rows") or not hasattr(table, "column_names"):
            raise TypeError("append() expects a draken.morsels.morsel.Morsel-like object")

        # Write table and build manifest entry
        manifest_entry = self._write_table_and_build_entry(table)
        entries = [manifest_entry.to_dict()]

        # Build the cumulative entry list for this snapshot: the previous
        # manifest's entries followed by the new one. A previous manifest that
        # cannot be read stops the commit — see `_parent_manifest_entries`.
        merged_entries = list(entries)
        prev_snap = self.snapshot(None)
        if prev_snap and getattr(prev_snap, "manifest_list", None):
            prev_rows = self._parent_manifest_entries(prev_snap)
            self._warn_if_summary_disagrees(prev_snap, prev_rows)
            merged_entries = prev_rows + merged_entries

        manifest_path = None
        if self.catalog and hasattr(self.catalog, "write_parquet_manifest"):
            manifest_path = self.catalog.write_parquet_manifest(
                snapshot_id, merged_entries, self.metadata.location
            )

        # snapshot metadata
        if author is None:
            raise ValueError("author must be provided when appending to a dataset")
        # update metadata author/timestamp for this append
        self.metadata.author = author
        self.metadata.timestamp_ms = snapshot_id
        # default commit message
        if commit_message is None:
            commit_message = f"commit by {author}"

        recs = int(table.num_rows)
        fsize = int(getattr(manifest_entry, "file_size_in_bytes", 0))
        # Calculate uncompressed size from the manifest entry
        added_data_size = manifest_entry.uncompressed_size_in_bytes
        added_data_files = 1
        added_files_size = fsize
        added_records = recs
        deleted_data_files = 0
        deleted_files_size = 0
        deleted_data_size = 0
        deleted_records = 0

        # Totals describe the manifest just written, so they are computed from
        # it rather than accumulated from the parent's counters.
        summary = {
            "added-data-files": added_data_files,
            "added-files-size": added_files_size,
            "added-data-size": added_data_size,
            "added-records": added_records,
            "deleted-data-files": deleted_data_files,
            "deleted-files-size": deleted_files_size,
            "deleted-data-size": deleted_data_size,
            "deleted-records": deleted_records,
            **self._totals_from_entries(merged_entries),
        }

        # sequence number
        next_seq = self._next_sequence_number()

        parent_id = self.metadata.current_snapshot_id

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author=author,
            sequence_number=next_seq,
            user_created=True,
            operation_type="append",
            parent_snapshot_id=parent_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=commit_message,
            summary=summary,
        )

        self._stamp_provenance(snap, read_sources, produced_by)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)

        # persist metadata (let errors propagate)
        self._publish(snap)

        self._emit_audit(
            "append",
            author=author,
            snapshot_id=snapshot_id,
            record_count=recs,
            files_added=added_data_files,
            bytes_added=added_files_size,
        )

        self._after_commit(author, snap)

    def _parent_manifest_entries(self, snapshot) -> list[dict]:
        """Read the manifest entries a new commit must carry forward.

        Manifests are cumulative, so this list is the entire history of the
        dataset as far as the next snapshot is concerned. A read failure here
        used to be swallowed and treated as "no previous entries", which wrote
        a manifest containing only the newly added files — silently orphaning
        every file committed before it, with the totals in the snapshot summary
        left reading as though nothing had happened.

        Let the failure stop the commit. The previous snapshot keeps
        referencing its files, and the ingest can retry once the manifest is
        readable again.
        """
        manifest_path = snapshot.manifest_list
        try:
            # Cache-aware: on a steady append stream the parent manifest is the
            # one this process wrote (and seeded) a commit ago, so this is a
            # hit and the download + parse disappear. Rows come back FROZEN
            # (inner lists as tuples) and shared - callers must copy an entry
            # (`dict(entry)`) before mutating it, which every current caller
            # already does.
            from .manifest import get_parsed_manifest

            return get_parsed_manifest(self.io, manifest_path)
        except Exception as err:
            raise ManifestReadError(
                f"Cannot read parent manifest {manifest_path} for {self.identifier}: {err}. "
                "Refusing to commit a manifest that would drop its entries."
            ) from err

    def _parent_manifest_bytes(self, snapshot) -> bytes:
        """The raw bytes of the manifest a commit appends to. Unreadable stops the
        commit, on the same doctrine as `_parent_manifest_entries`."""
        manifest_path = snapshot.manifest_list
        try:
            with self.io.new_input(manifest_path).open() as f:
                return f.read()
        except Exception as err:
            raise ManifestReadError(
                f"Cannot read parent manifest {manifest_path} for {self.identifier}: {err}. "
                "Refusing to commit a manifest that would drop its entries."
            ) from err

    def _totals_from_entries(self, entries: list[dict]) -> dict[str, int]:
        """Derive the snapshot summary totals from the manifest being written.

        These used to be carried forward as running counters (parent total +
        added - deleted), which made the summary an independent second source
        of truth that could — and did — drift arbitrarily far from the manifest
        it claimed to describe. Deriving them from the entries makes drift
        impossible by construction, and means a commit that follows a
        previously truncated manifest self-corrects the counters rather than
        inheriting the wrong ones. `compaction_commit` computes its totals this
        way too.
        """
        from ..auto_compaction import small_file_count

        total_files_size = 0
        total_data_size = 0
        total_records = 0
        for entry in entries:
            total_files_size += int(entry.get("file_size_in_bytes") or 0)
            total_data_size += int(entry.get("uncompressed_size_in_bytes") or 0)
            total_records += int(entry.get("record_count") or 0)
        return {
            "total-data-files": len(entries),
            "total-files-size": total_files_size,
            "total-data-size": total_data_size,
            "total-records": total_records,
            # Sub-floor files, what a commit-time compaction request is counted in
            # (`auto_compaction`).
            "small-data-files": small_file_count(entries),
        }

    def _warn_if_summary_disagrees(self, snapshot, entries: list[dict]) -> None:
        """Log when a parent's recorded totals don't match its actual manifest.

        Evidence that an earlier commit wrote a manifest inconsistent with its
        summary. Deliberately not fatal: the totals for the snapshot being
        written are derived from the manifest, so proceeding repairs the
        counters, whereas refusing would strand the dataset in its corrupt
        state with no way to commit its way out.
        """
        summary = getattr(snapshot, "summary", None) or {}
        recorded = summary.get("total-data-files")
        if recorded is None or int(recorded) == len(entries):
            return
        import logging

        message = (
            f"Snapshot {snapshot.snapshot_id} of {self.identifier} records "
            f"total-data-files={recorded} but its manifest {snapshot.manifest_list} holds "
            f"{len(entries)} entries; totals for the new snapshot will be recomputed "
            "from the manifest."
        )
        logging.getLogger(__name__).error(message)
        # The only place in the package that compares recorded metadata against
        # reality, and it has only ever been a log line - which is why the
        # 2026-08-05 truncation kept reporting the pre-loss row count for hours.
        # Reported, not raised: see the docstring above.
        _alert(
            SummaryInconsistencyError(message),
            fingerprint=("summary-disagreement", self.identifier),
            context={
                "dataset": self.identifier,
                "snapshot_id": snapshot.snapshot_id,
                "manifest": snapshot.manifest_list,
                "recorded_total_data_files": recorded,
                "actual_manifest_entries": len(entries),
            },
        )

    def _emit_audit(self, action: str, *, author: str | None, **detail: Any) -> None:
        """Record a data-changing operation against this dataset."""
        collection, _, name = self.identifier.partition(".")
        emit_audit(
            action,
            resource_type=ResourceType.DATASET,
            workspace=getattr(self.catalog, "workspace", None),
            collection=collection,
            resource=name or None,
            author=author,
            **detail,
        )

    def _stamp_provenance(
        self,
        snap: Snapshot,
        read_sources: Iterable[Any] | None,
        produced_by: str | None,
        preserves_sources: bool = False,
    ) -> None:
        """Put the receipt on the snapshot and apply it to the source list.

        THE one place the provenance rules touch a commit (PROVENANCE_DESIGN.md
        S2.1, S2.2, S2.4). Called by every snapshot construction site before the
        snapshot is persisted, so the receipt and the dataset's `sources` are
        written by the same `save_snapshot`/`save_dataset_metadata` pair as the
        data they describe.

        What the commit does to `sources` is decided from the snapshot's own
        `operation_type` and the live row count it leaves - the same rule the
        rollback recompute applies to stored documents, so the incremental
        answer and the recomputed one cannot disagree.

        `read_sources=None` is a writer that did not report. The commit is not
        refused - its files are already on disk - but the omission is alerted
        and audited, and the source list is marked incomplete (or, for a
        rewrite, emptied: the old list is certainly wrong and the new one is
        unknown). A maintenance commit is exempt because it passes `[]` itself.
        """
        workspace = getattr(self.catalog, "workspace", None)
        summary = snap.summary or {}
        total = summary.get("total-records")
        live = (
            None if total is None else int(total) - int(summary.get("total-deleted-records") or 0)
        )
        effect = effect_for_operation(snap.operation_type, live)
        if preserves_sources:
            # A rewrite that changes the SHAPE of the data and not where it came
            # from - `alter_columns` reads this dataset's own files and writes
            # them back under a new schema. By operation type it is a rewrite,
            # and a rewrite REPLACES the standing source list; but nothing about
            # the content's origin changed, so replacing it would delete a true
            # record because a column was renamed.
            effect = UNCHANGED
        # Validated before anything persists, as the receipt is: the field is
        # written once and never rewritten, so an unknown kind is permanent.
        snap.produced_by = normalize_produced_by(produced_by)

        if read_sources is None:
            snap.read_sources = None
            snap.read_sources_truncated = False
            if effect != UNCHANGED:
                if effect in (REWRITE, CLEAR):
                    self.metadata.sources = []
                self.metadata.sources_complete = effect == CLEAR
                exc = ReceiptMissing(
                    f"{self.identifier}: {snap.operation_type} snapshot {snap.snapshot_id} "
                    "was committed without a read-sources receipt"
                ).with_alert_context(
                    dataset=self.identifier,
                    workspace=workspace,
                    snapshot_id=snap.snapshot_id,
                    operation_type=snap.operation_type,
                )
                _alert(
                    exc,
                    note="commit without provenance receipt",
                    fingerprint=("missing-receipt", self.identifier, str(snap.operation_type)),
                )
                self._emit_audit(
                    "missing_receipt",
                    author=snap.author,
                    snapshot_id=snap.snapshot_id,
                    operation_type=snap.operation_type,
                )
            return

        entries, truncated = normalize_read_sources(read_sources)
        snap.read_sources = entries
        snap.read_sources_truncated = truncated
        names = [
            entry["dataset"]
            for entry in entries
            if not is_self(entry["dataset"], self.identifier, workspace)
        ]
        merged, dropped = merge_sources(names, self.metadata.sources, effect)
        self.metadata.sources = merged
        if effect in (REWRITE, CLEAR):
            # A fresh start: nothing older than this commit is in the content.
            self.metadata.sources_complete = True
        if dropped or (truncated and effect != UNCHANGED):
            self.metadata.sources_complete = False

    def _after_commit(self, author: str | None, snapshot: Snapshot) -> None:
        """Fire this dataset's triggers for a just-landed commit.

        Triggers fire only for user-created snapshots - `refresh_manifest`, compaction and
        expiration also land snapshots, and a housekeeping pass must not
        re-run every materialized view (`user_created` is authoritative, see
        `snapshot()`). Never raises into the commit path: `fire_triggers`
        alerts and audits its own failures, and this guard catches anything
        above it.
        """
        if self.catalog is None:
            return
        if getattr(snapshot, "user_created", None) is not True:
            return
        try:
            from ..trigger_firing import fire_triggers

            fire_triggers(
                self.catalog,
                self.identifier,
                author=author,
                snapshot_id=snapshot.snapshot_id,
                # A task's window is this commit and the one before it, bound at
                # fire time rather than resolved when the job runs.
                parent_snapshot_id=snapshot.parent_snapshot_id,
            )
        except Exception as exc:  # noqa: BLE001 - the commit already landed
            _alert(
                exc,
                note="trigger firing failed after commit",
                fingerprint=("after-commit-firing", self.identifier),
                context={"dataset": self.identifier},
            )

        # Ask for a compaction if this commit took the dataset's small files `n` past
        # its last one. `request_compaction` never raises; reading the policy is
        # guarded too, because nothing after a landed commit may break it.
        try:
            from ..auto_compaction import request_compaction

            policy = getattr(getattr(self, "_metadata", None), "maintenance_policy", None)
            request_compaction(self.catalog, self.identifier, snapshot, policy)
        except Exception as exc:  # noqa: BLE001 - the commit already landed
            _alert(
                exc,
                note="auto compaction request failed after commit",
                fingerprint=("auto-compaction", self.identifier),
                context={"dataset": self.identifier},
            )

    def _sort_for_write(self, table: Any):
        """Physically sort `table` by the dataset's configured sort order, if any.

        Compaction only clusters files once they've grown large enough for
        "sort-aware" merges (see compaction.py); left alone, freshly written
        files are never internally sorted. Since a single write's row count
        is small relative to compaction's thresholds, sorting here is cheap
        (draken's native sort is single-threaded, in-place-permutation, no
        Python object materialization) and gives every file - however small -
        real key locality plus honest `sorted_by` row-group metadata from the
        moment it's written.

        Returns (table, sort_column_name, sort_descending). On any resolution
        or sort failure, returns the input table unchanged with sort_column
        None - a write must never fail because sorting couldn't happen.
        """
        try:
            from .sort_order import normalize_sort_order
            from .sort_order import resolve_sort_column

            sort_order = normalize_sort_order(getattr(self.metadata, "sort_orders", None))
            if sort_order is None:
                return table, None, False

            schema = self.schema()
            columns = schema.columns if schema is not None else None
            if not columns:
                return table, None, False

            sort_column, _field_id, _index = resolve_sort_column(sort_order, columns)
            if sort_column is None:
                return table, None, False

            ascending = sort_order.get("ascending", True)

            from draken.morsels.sort import morsel_sort

            perm = morsel_sort(table, [sort_column], [ascending])
            table = table.take(list(perm))
            return table, sort_column, not ascending
        except Exception as exc:  # noqa: BLE001 - draken native sort, C-ABI boundary
            # Sorting is an optimisation: it buys key locality and honest
            # `sorted_by` row-group metadata, and the write is correct without
            # it. draken's sort is a native extension whose failures arrive as
            # anything from TypeError to SystemError, so this catches broadly -
            # but it must not be silent, or a dataset quietly stops being
            # clustered and only shows up as a query-performance regression.
            logger.warning(
                "Sort for write of %s failed (%s); writing unsorted", self.identifier, exc
            )
            return table, None, False

    def field_id_by_name(self) -> dict[str, int]:
        """Current schema's name -> field_id mapping, for keying manifest stats.

        The public form of `_field_id_by_name`, for producers OUTSIDE the
        catalog that build manifest entries as they write (the engine's
        streaming data file writer keys its statistics with this).
        """
        return self._field_id_by_name()

    def open_data_file_writer(
        self,
        sorted_by: str | None = None,
        sorted_descending: bool = False,
        write_options: dict | None = None,
        statistics: bool = True,
    ) -> DataFileWriter:
        """Open a new data file under this dataset's location for streaming.

        The writer's output is registered by handing the entry `close` returns
        to a commit that takes entries (`compaction_commit(entries=...)`), so
        the commit never reads the file back. Nothing about the dataset changes
        until such a commit; a writer that is aborted leaves no object behind.

        `sorted_by` / `sorted_descending` are the row-group ordering claim
        written into the file (see rugo's write_parquet). It is the CALLER's
        assertion about the rows it is about to write and is not verified here;
        a false claim is a correctness bug in the caller. `write_options`
        defaults to WRITE_PARQUET_OPTIONS; pass COMPACTION_WRITE_PARQUET_OPTIONS
        for a rewrite that is read many times.
        """
        return open_data_file_writer_at(
            self.io,
            self.metadata.location,
            self._field_id_by_name(),
            sorted_by=sorted_by,
            sorted_descending=sorted_descending,
            write_options=write_options,
            statistics=statistics,
        )

    def _write_table_and_build_entry(self, table: Any):
        """Write a draken Morsel to storage and return a ParquetManifestEntry.

        This centralizes the IO and manifest construction so other operations
        (e.g. `overwrite`) can reuse the same behavior as `append`.
        """
        # Write parquet file with collision-resistant name
        fname = f"{time.time_ns():x}-{self._get_node()}.parquet"
        data_path = f"{self.metadata.location}/data/{fname}"

        from rugo.parquet import write_parquet

        from ..iops.fileio import WRITE_PARQUET_OPTIONS

        table, sort_column, sort_descending = self._sort_for_write(table)

        write_options = dict(WRITE_PARQUET_OPTIONS)
        if sort_column is not None:
            write_options["sorted_by"] = sort_column
            write_options["sorted_descending"] = sort_descending

        pdata = write_parquet(table, **write_options)

        out = self.io.new_output(data_path).create()
        out.write(pdata)
        out.close()

        # Build manifest entry with statistics directly from the in-memory
        # Morsel (avoids re-reading the file and losing temporal/decimal
        # semantic types to Parquet's physical-int round-trip).
        manifest_entry = build_parquet_manifest_entry_from_morsel(
            table, pdata, data_path, len(pdata), self._field_id_by_name()
        )
        return manifest_entry

    def alter_columns(
        self,
        add: list[dict] | None = None,
        drop: list[str] | None = None,
        rename: dict | None = None,
        retype: dict | None = None,
        author: str | None = None,
        commit_message: str | None = None,
        unset_properties: tuple = (),
    ):
        """Change the dataset's COLUMNS - ``ALTER TABLE ... ADD/DROP/RENAME/ALTER COLUMN``.

        ADD with no donor is a SCHEMA UPDATE (architect, 2026-12-07): a new
        schema published by a snapshot over the same files
        (`OpteryxCatalog.add_dataset_columns`). No file is touched, so a dataset's
        files may lack columns its schema added - readers NULL-fill a column a
        file does not hold, by name.

        Every other change rewrites every current data file to the new shape and
        commits it as a new snapshot, so after DROP, RENAME or a retype every file
        the dataset points at matches its current schema.

        The rewrite does not decode the columns it is not changing. Parquet
        keeps the schema and the per-chunk byte offsets in a footer separate
        from the encoded pages, so each surviving column's pages are copied
        byte-for-byte and only a new footer is written (see
        ``rugo.parquet.patch_columns``). The cost tracks the dataset's SIZE, not
        the number of values in it - close to what moving the bytes costs.

        Files are written to NEW paths; the old ones are left alone for older
        snapshots to keep reading, and are reclaimed by the same sweep that
        reclaims dropped datasets. Nothing is ever mutated in place, so time
        travel keeps answering with the shape each snapshot was written under.

        Args:
            add: New columns, appended in order. Each is a stored-column dict
                (``{"name", "type", "element-type", "precision", "scale"}``)
                plus, only when existing rows are filled with a non-null value,
                a ``"donor"``: a one-column, one-row parquet file carrying that
                column's type and the fill value. Donors are built by the query
                engine, which owns the type vocabulary; the catalog only forwards
                them. With no donor on any added column (and nothing else to
                change) no file is written at all.
            drop: Column names to remove. Their pages are not carried over at
                all - the rewrite is a compaction that happens to drop a column.
            rename: ``{old_name: new_name}``. Touches no data whatsoever.
            retype: ``{name: {"type", ..., "donor": bytes}}``. The donor carries
                the TARGET type; its value is ignored.
            author: The identity making the change - None when unauthenticated,
                never substituted (see audit.emit_audit).
            commit_message: Optional message recorded on the snapshot.
            unset_properties: Dataset properties the commit removes in its own
                document write (``drop_embedding_column``).

        Raises:
            ValueError: If no author was given, or the requested change is not
                valid against the current schema (checked by the catalog before
                anything is written).
            AddFilesReadError: If a data file cannot be read to rewrite it.

        Note:
            On the rewrite path the schema document and the snapshot are two
            writes, and the catalog has no transaction spanning them. Between
            them the dataset names the new columns while its current snapshot
            still lists the old files. The window is one Firestore round trip;
            it is called out here rather than papered over. The schema-update
            path has no such window: pointer and schema move in one write.
        """
        if author is None:
            raise ValueError("author must be provided when altering columns")
        add = [dict(c) for c in (add or [])]
        drop = list(drop or [])
        rename = dict(rename or {})
        retype = {k: dict(v) for k, v in (retype or {}).items()}
        if not (add or drop or rename or retype):
            raise ValueError("alter_columns was given no changes to make")
        if self.catalog is None:
            raise ValueError("alter_columns needs an attached catalog to record the schema")

        # ADD with nothing to write into the files is a schema update: no file is
        # touched, and older files read the column as NULL.
        if add and not (drop or rename or retype) and all("donor" not in c for c in add):
            # Published on a freshly loaded copy (it may retry over other commits),
            # so this object's metadata is stale afterwards: load the dataset again.
            return self.catalog.add_dataset_columns(
                self.identifier, add, author=author, commit_message=commit_message
            )

        from rugo import parquet as _rugo_parquet

        # A rugo without the patcher cannot do this at all. Saying so beats the
        # bare ImportError the direct form would raise, which names a symbol
        # rather than the thing to upgrade.
        patch_columns = getattr(_rugo_parquet, "patch_columns", None)
        if patch_columns is None:
            raise RuntimeError(
                "Cannot alter columns: this deployment's rugo has no "
                "parquet.patch_columns. Upgrade rugo."
            )

        # Donors describe the FILES; everything else describes the SCHEMA. Split
        # them here so each half is handed only what it can act on.
        add_donors = [c.pop("donor", None) for c in add]
        retype_donors = {name: spec.pop("donor", None) for name, spec in retype.items()}
        for column, donor in zip(add, add_donors):
            if donor is None:
                raise ValueError(f"ADD COLUMN {column.get('name')!r} was given no donor file")
        for name, donor in retype_donors.items():
            if donor is None:
                raise ValueError(f"ALTER COLUMN {name!r} was given no donor file")

        # Check the change against the current schema BEFORE rewriting a single
        # file. The catalog validates it too, but only once the files are
        # written - so a typo'd column name would rewrite every file and then
        # fail in the parquet patcher, with a message about parquet rather than
        # about the column, leaving the rewritten files behind as orphans.
        schema = self.schema()
        known = {c.name for c in schema.columns} if schema is not None else set()
        if known:
            for name in list(drop) + list(rename) + list(retype):
                if name not in known:
                    raise ValueError(f"{self.identifier} has no column named '{name}'")
            surviving = {n for n in known if n not in drop}
            for old, new in rename.items():
                surviving.discard(old)
                if new in surviving:
                    raise ValueError(
                        f"renaming '{old}' to '{new}' would give {self.identifier} "
                        f"two columns called '{new}'"
                    )
                surviving.add(new)
            for column in add:
                if column.get("name") in surviving:
                    raise ValueError(
                        f"{self.identifier} already has a column called '{column.get('name')}'"
                    )
                surviving.add(column.get("name"))
            if not surviving:
                raise ValueError(
                    f"dropping every column of {self.identifier} would leave no relation"
                )

        prev = self.snapshot(None)
        prev_entries = []
        if prev and getattr(prev, "manifest_list", None):
            prev_entries = self._parent_manifest_entries(prev)
        current_files = [
            e.get("file_path") for e in prev_entries if isinstance(e, dict) and e.get("file_path")
        ]

        new_files = []
        for source_path in current_files:
            try:
                inp = self.io.new_input(source_path)
                with inp.open() as f:
                    data = f.read()
            except Exception as err:
                raise AddFilesReadError(
                    f"Cannot read {source_path} to alter {self.identifier}: {err}. "
                    "Refusing to commit a schema its own files do not match."
                ) from err

            # A file need not hold every column of the current schema: one
            # written before `declare_embedding_column` lacks the embedding
            # column (readers NULL-fill it). Dropping, renaming or retyping a
            # column a file does not have changes nothing in THAT file, so each
            # file is handed only the changes to columns it holds - the patcher
            # refuses a name it cannot find. A name missing from the SCHEMA was
            # already refused above, before any file was touched.
            from rugo.parquet import read_metadata_from_memoryview

            present = {
                column.name
                for column in read_metadata_from_memoryview(memoryview(data)).schema_columns
            }
            file_drop = [name for name in drop if name in present]
            file_rename = {old: new for old, new in rename.items() if old in present}
            file_retype = {name: d for name, d in retype_donors.items() if name in present}

            if file_drop or file_rename or file_retype or add_donors:
                patched = patch_columns(
                    data,
                    drop=file_drop or None,
                    rename=file_rename or None,
                    add=add_donors or None,
                    retype=file_retype or None,
                )
            else:
                # Nothing applies to this file: its bytes are already the new
                # shape. Written to a new path all the same, as every file this
                # method commits is - older snapshots keep what they named.
                patched = data

            fname = f"{time.time_ns():x}-{self._get_node()}.parquet"
            data_path = f"{self.metadata.location}/data/{fname}"
            out = self.io.new_output(data_path).create()
            out.write(patched)
            out.close()
            new_files.append(data_path)

        # Schema before snapshot: the manifest entries written below are keyed
        # by field id (`_field_id_by_name`), which has to resolve against the
        # schema the files now match, not the one they used to.
        schema_id = self.catalog.alter_dataset_schema(
            self.identifier,
            add=add or None,
            drop=drop or None,
            rename=rename or None,
            retype=retype or None,
            author=author,
        )
        self.metadata.current_schema_id = schema_id

        # truncate_and_add_files recomputes every statistic from the bytes it
        # just read, so nothing carries a stale bound from the old shape - the
        # positional remap a manifest-preserving commit would need does not
        # arise here at all.
        self.truncate_and_add_files(
            new_files,
            author=author,
            commit_message=commit_message,
            # It read this dataset's own files and nothing in the catalog, so
            # the receipt is empty - and `preserves_sources` because a column
            # change is not a change of origin: replacing the standing list
            # here would delete a true record because a type was widened.
            read_sources=[],
            preserves_sources=True,
            unset_properties=unset_properties,
        )

        emit_audit(
            "alter_columns",
            resource_type=ResourceType.DATASET,
            workspace=getattr(self.catalog, "workspace", None),
            resource=self.identifier,
            author=author,
            added=[c.get("name") for c in add],
            dropped=drop,
            renamed=rename,
            retyped=sorted(retype),
            files_rewritten=len(new_files),
        )
        return schema_id

    def overwrite(
        self,
        table: Any,
        author: str | None = None,
        commit_message: str | None = None,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
    ):
        """Replace the dataset entirely with `table` in a single snapshot.

        Semantics:
        - Write the provided table as new data file(s)
        - Create a new parquet manifest that contains only the new entries
        - Create a snapshot that records previous files as deleted and the
          new files as added (logical replace)
        """
        # Similar validation as append
        snapshot_id = self._allocate_snapshot_id()

        if not hasattr(table, "num_rows") or not hasattr(table, "column_names"):
            raise TypeError("overwrite() expects a draken.morsels.morsel.Morsel-like object")

        if author is None:
            raise ValueError("author must be provided when overwriting a dataset")

        # Write new data and build manifest entries (single table -> single entry)
        manifest_entry = self._write_table_and_build_entry(table)
        new_entries = [manifest_entry.to_dict()]

        # Write manifest containing only the new entries
        manifest_path = None
        if self.catalog and hasattr(self.catalog, "write_parquet_manifest"):
            manifest_path = self.catalog.write_parquet_manifest(
                snapshot_id, new_entries, self.metadata.location
            )

        # Compute deltas: previous manifest becomes deleted
        prev = self.snapshot(None)
        prev_total_files = 0
        prev_total_size = 0
        prev_total_data_size = 0
        prev_total_records = 0
        if prev and prev.summary:
            prev_total_files = int(prev.summary.get("total-data-files", 0))
            prev_total_size = int(prev.summary.get("total-files-size", 0))
            prev_total_data_size = int(prev.summary.get("total-data-size", 0))
            prev_total_records = int(prev.summary.get("total-records", 0))

        deleted_data_files = prev_total_files
        deleted_files_size = prev_total_size
        deleted_data_size = prev_total_data_size
        deleted_records = prev_total_records

        added_data_files = len(new_entries)
        added_files_size = sum(int(e.get("file_size_in_bytes") or 0) for e in new_entries)
        added_data_size = sum(int(e.get("uncompressed_size_in_bytes") or 0) for e in new_entries)
        added_records = sum(int(e.get("record_count") or 0) for e in new_entries)

        total_data_files = added_data_files
        total_files_size = added_files_size
        total_data_size = added_data_size
        total_records = added_records

        summary = {
            "added-data-files": added_data_files,
            "added-files-size": added_files_size,
            "added-data-size": added_data_size,
            "added-records": added_records,
            "deleted-data-files": deleted_data_files,
            "deleted-files-size": deleted_files_size,
            "deleted-data-size": deleted_data_size,
            "deleted-records": deleted_records,
            "total-data-files": total_data_files,
            "total-files-size": total_files_size,
            "total-data-size": total_data_size,
            "total-records": total_records,
        }

        # sequence number
        next_seq = self._next_sequence_number()

        parent_id = self.metadata.current_snapshot_id

        if commit_message is None:
            commit_message = f"overwrite by {author}"

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author=author,
            sequence_number=next_seq,
            user_created=True,
            operation_type="overwrite",
            parent_snapshot_id=parent_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=commit_message,
            summary=summary,
        )

        # Replace in-memory snapshots
        self._stamp_provenance(snap, read_sources, produced_by)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)

        self._publish(snap)

        self._after_commit(author, snap)

    @staticmethod
    def _manifest_entries(entries, manifest: bytes | None, operation: str):
        """A commit's prebuilt new entries: `entries` as given, or the rows of
        `manifest` - the new files' manifest parquet, built by the writer
        (opteryx-core computes every statistic natively and hands its files
        over in the manifest format itself). One or the other, never both."""
        if manifest is None:
            return entries
        if entries is not None:
            raise ValueError(f"{operation} takes entries OR manifest, not both")
        from .manifest import read_manifest_rows

        return read_manifest_rows(manifest)

    def _refuse_foreign_path(
        self, path, borrowed_paths=frozenset(), kind: str = "data file"
    ) -> None:
        """Refuse a path this commit may not register (`is_admissible_path`).

        `borrowed_paths` are the exception: files a fork's clone or resync took
        VERBATIM from the upstream manifest the catalog itself read and pinned.
        They are never caller-supplied.
        """
        if path in borrowed_paths or is_admissible_path(self.metadata.location, path):
            return
        raise ForeignFilePathError(
            f"Refusing to register {kind} {path!r} in {self.identifier}: it is not "
            f"under the dataset's location {self.metadata.location!r}. A dataset may "
            "only reference its own files."
        )

    def _entries_from_prebuilt(
        self,
        entries: list,
        existing_paths: set[str],
        borrowed_paths: frozenset[str] | set[str] = frozenset(),
    ) -> list[dict]:
        """Accept manifest entries a writer built as it wrote.

        The same admission rules as `_build_entries_for_files` - a path already
        in the manifest or named twice is taken once, only Parquet is accepted,
        a path outside the dataset's location is refused - without the
        read-back, because the producer had every row in hand. An entry without
        a path or a record count is refused: it cannot take part in the
        row-count invariant, and registering it would hand the planner a file
        it knows nothing about. Its delete-vector sidecar is held to the same
        location rule as its data file: scans read that too.
        """
        out: list[dict] = []
        seen: set = set()
        for entry in entries:
            row = entry.to_dict() if isinstance(entry, ParquetManifestEntry) else entry
            if not isinstance(row, dict):
                raise TypeError(
                    f"manifest entry must be a dict or ParquetManifestEntry, got {type(row).__name__}"
                )
            fp = row.get("file_path")
            if not fp:
                raise ValueError("manifest entry has no file_path")
            if row.get("record_count") is None:
                raise ValueError(f"manifest entry for {fp} has no record_count")
            if fp in existing_paths or fp in seen:
                continue
            if not fp.lower().endswith(".parquet"):
                continue
            self._refuse_foreign_path(fp, borrowed_paths)
            if row.get("delete_file_path"):
                self._refuse_foreign_path(row["delete_file_path"], borrowed_paths, "delete file")
            seen.add(fp)
            out.append(row)
        return out

    def _build_entries_for_files(
        self,
        files: list[str] | None,
        existing_paths: set[str],
        footer_only: bool = False,
    ) -> list[dict]:
        """Build manifest entries for files already written to storage.

        Shared by `add_files` and `merge_commit`, which differ in what else
        their snapshot carries but not in how a data file becomes an entry.

        Skips anything already in `existing_paths` (a re-added file must not
        appear twice in one manifest) and anything that is not Parquet. A path
        outside the dataset's location is refused before it is opened. A file
        that cannot be read stops the commit: registering an entry whose
        statistics are unknown would hand the planner fabricated pruning data.
        """
        entries: list[dict] = []
        seen: set = set()
        for fp in files or ():
            if not fp or fp in existing_paths or fp in seen:
                continue
            if not fp.lower().endswith(".parquet"):
                # only accept parquet files
                continue
            self._refuse_foreign_path(fp)
            seen.add(fp)

            # Read file and compute statistics (full, or footer-only — see docstring)
            try:
                inp = self.io.new_input(fp)
                with inp.open() as f:
                    data = f.read()

                if data:
                    file_size = len(data)
                    manifest_entry = build_parquet_manifest_entry_from_bytes(
                        data,
                        fp,
                        file_size,
                        field_id_by_name=self._field_id_by_name(),
                        footer_only=footer_only,
                    )
                else:
                    # A genuinely empty object is a real state, not a failure:
                    # it holds no rows, and a zero-row entry describes it
                    # honestly. Only an unreadable file goes to the handler.
                    manifest_entry = ParquetManifestEntry(
                        file_path=fp,
                        file_format="parquet",
                        record_count=0,
                        null_counts=[],
                        file_size_in_bytes=0,
                        uncompressed_size_in_bytes=0,
                        column_uncompressed_sizes_in_bytes=[],
                        min_k_hashes=[],
                        histogram_counts=[],
                        histogram_bins=0,
                        min_values=[],
                        max_values=[],
                        min_lengths=[],
                        max_lengths=[],
                    )
            except Exception as err:
                raise AddFilesReadError(
                    f"Cannot read {fp} to add it to {self.identifier}: {err}. "
                    "Refusing to register a file whose statistics are unknown."
                ) from err
            entries.append(manifest_entry.to_dict())
        return entries

    def add_files(
        self,
        files: list[str] | None = None,
        author: str | None = None,
        commit_message: str | None = None,
        footer_only: bool = False,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
        entries: Iterable[dict] | None = None,
        manifest: bytes | None = None,
    ):
        """Add data files to the dataset manifest without writing the files.

        The files arrive in ONE of two forms: ``entries``, manifest entry dicts
        the writer built as it wrote (``DataFileWriter.close().to_dict()``), or
        ``files``, paths already in storage that this method reads back and
        decodes to describe. A producer that has the entries passes them: the
        read-back is a full extra pass over every byte it just wrote.

        `read_sources` is the provenance receipt (PROVENANCE_DESIGN.md S2.1):
        every `(dataset, snapshot_id, resolved_by)` the statement that produced
        these files read, or `[]` for a statement that read no catalog
        relation. `None` means "not reported" and is treated as a defect - see
        `_stamp_provenance`. `produced_by` names the task or view that ran the
        statement, or None for a hand-run one.

        - `files` is a list of file paths (strings). Files are assumed to
          already exist in storage; this method only updates the manifest.
        - Does not add files that already appear in the current manifest
          (deduplicates by `file_path`).
        - Creates a cumulative manifest for the new snapshot (previous
          entries + new unique entries).
        - `footer_only`, when set, builds each new entry's stats from the
          parquet footer alone instead of decoding every row group — see
          `build_parquet_manifest_entry_from_bytes`'s `footer_only` doc for
          what that trades away (no min/max/null-count/histogram pruning
          stats). This still fully downloads each file via `self.io` first
          (there's no ranged/partial-read path in `FileIO` yet) — it saves
          decode CPU, not network transfer.
        """
        snap, new_entries = self._stage_add_files_entries(
            files=files,
            author=author,
            commit_message=commit_message,
            footer_only=footer_only,
            read_sources=read_sources,
            produced_by=produced_by,
            entries=entries,
            manifest=manifest,
        )
        for attempt in range(1, ADD_FILES_COMMIT_ATTEMPTS + 1):
            try:
                self._publish(snap)
                break
            except SnapshotRaceError:
                if attempt == ADD_FILES_COMMIT_ATTEMPTS or not self._rebase_onto_current():
                    raise
            # The entries built the first time are reused - index refs and all - so a rebase
            # never reads the files again; the new parent's manifest decides what is new.
            snap, new_entries = self._stage_add_files_entries(
                author=author,
                commit_message=commit_message,
                read_sources=read_sources,
                produced_by=produced_by,
                entries=new_entries,
            )

        self._after_commit(author, snap)

    def _rebase_onto_current(self) -> bool:
        """Re-read the dataset and take its current snapshot as this commit's parent - only
        when every commit that landed since the one this was built against is an append or
        changes no rows (`REBASE_SAFE_OPERATIONS`), and the schema has not moved - or moved
        only by ADDING columns, which leaves every field id this commit's manifest rows are
        keyed by in place; its files lack the added columns and read them as NULL, and the
        rebased snapshot names the new schema (architect, 2026-12-07).

        Appends commute with those: a reader of the rebased commit sees exactly the rows
        the winner published plus this commit's. Anything else (an overwrite, a truncate, a
        delete, a merge, an operation not listed) may have removed rows this commit's
        author saw, so the race stands (architect, 2026-11-03). The lost attempt's snapshot
        document stays behind unreferenced, as it does for any race.
        """
        built_against = self._expected_current_snapshot_id
        fresh = self.catalog.load_dataset(self.identifier)
        if fresh.metadata.current_schema_id != self.metadata.current_schema_id:
            if not _schema_only_adds_columns(self.schema(), fresh.schema()):
                return False
        sid = fresh.metadata.current_snapshot_id
        for _ in range(MAX_ANCESTOR_WALK):
            if sid == built_against:
                break
            snap = fresh.snapshot(sid) if sid is not None else None
            if snap is None or snap.operation_type not in REBASE_SAFE_OPERATIONS:
                return False
            sid = snap.parent_snapshot_id
        else:
            return False
        self._metadata = fresh.metadata
        self._expected_current_snapshot_id = _NO_SNAPSHOT_EXPECTATION
        return True

    def _stage_add_files(
        self,
        files: list[str] | None = None,
        author: str | None = None,
        commit_message: str | None = None,
        footer_only: bool = False,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
        entries: Iterable[dict] | None = None,
        manifest: bytes | None = None,
    ) -> Snapshot:
        """Build add_files' snapshot in memory - manifest written to storage, the
        snapshot appended and the pointer advanced on `self.metadata` - without
        persisting anything to the catalog. `add_files` persists it as a commit
        to an existing dataset; `OpteryxCatalog.create_dataset_with_files`
        persists it in the same transaction that creates the dataset.
        """
        return self._stage_add_files_entries(
            files=files,
            author=author,
            commit_message=commit_message,
            footer_only=footer_only,
            read_sources=read_sources,
            produced_by=produced_by,
            entries=entries,
            manifest=manifest,
        )[0]

    def _stage_add_files_entries(
        self,
        files: list[str] | None = None,
        author: str | None = None,
        commit_message: str | None = None,
        footer_only: bool = False,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
        entries: Iterable[dict] | None = None,
        manifest: bytes | None = None,
    ) -> tuple[Snapshot, list[dict]]:
        """`_stage_add_files`, also returning the entries the commit adds."""
        entries = self._manifest_entries(entries, manifest, "add_files")
        if author is None:
            raise ValueError("author must be provided when adding files to a dataset")

        snapshot_id = self._allocate_snapshot_id()

        # The parent manifest this commit appends to, as raw bytes: only its file
        # paths are decoded here, never its statistics. A previous manifest that
        # cannot be read stops the commit — see `_parent_manifest_entries`.
        prev = self.snapshot(None)
        parent = None
        parent_paths: list = []
        if prev and getattr(prev, "manifest_list", None):
            parent = self._parent_manifest_bytes(prev)
            parent_paths = manifest_file_paths(parent)
            self._warn_if_summary_disagrees(prev, parent_paths)

        existing = {p for p in parent_paths if p}

        if entries is not None and files:
            raise ValueError("add_files takes entries OR files, not both")
        if entries is not None:
            new_entries = self._entries_from_prebuilt(list(entries), existing)
        else:
            new_entries = self._build_entries_for_files(files, existing, footer_only=footer_only)

        # The cumulative manifest is the parent's row groups, copied, with the new
        # entries appended - its cost is the parent's compressed size, not its
        # decoded size (append_manifest_entries). `merged_entries` holds only the
        # columns the totals below are summed from.
        if parent is None:
            data = encode_parquet_manifest(new_entries)
            merged_entries = new_entries
        elif not new_entries and manifest_has_summary_columns(parent):
            data = parent
            merged_entries = manifest_summary_rows(parent)
        else:
            data = append_manifest_entries(parent, new_entries) if new_entries else None
            if data is not None:
                merged_entries = manifest_summary_rows(parent) + new_entries
            else:
                # An older encoder's manifest: re-encoded whole, once - the
                # manifest this writes is in the current schema, so the next
                # commit appends to it. A rugo without append_row_groups lands
                # here on every commit.
                logging.getLogger(__name__).warning(
                    "%s: cannot append to parent manifest %s (not in the current "
                    "manifest schema, or rugo has no append_row_groups); "
                    "re-encoding it whole instead",
                    self.identifier,
                    prev.manifest_list,
                )
                merged_entries = self._parent_manifest_entries(prev) + new_entries
                data = encode_parquet_manifest(merged_entries)

        manifest_path = None
        if self.catalog:
            manifest_path = self.catalog.write_manifest_bytes(
                snapshot_id, data, self.metadata.location
            )

        # Build summary deltas
        added_data_files = len(new_entries)
        added_files_size = 0
        added_data_size = 0
        added_records = 0
        # Sum statistics from new entries
        for entry in new_entries:
            added_files_size += int(entry.get("file_size_in_bytes") or 0)
            added_data_size += int(entry.get("uncompressed_size_in_bytes") or 0)
            added_records += int(entry.get("record_count") or 0)
        deleted_data_files = 0
        deleted_files_size = 0
        deleted_data_size = 0
        deleted_records = 0

        # Totals describe the manifest just written, so they are computed from
        # it rather than accumulated from the parent's counters.
        summary = {
            "added-data-files": added_data_files,
            "added-files-size": added_files_size,
            "added-data-size": added_data_size,
            "added-records": added_records,
            "deleted-data-files": deleted_data_files,
            "deleted-files-size": deleted_files_size,
            "deleted-data-size": deleted_data_size,
            "deleted-records": deleted_records,
            **self._totals_from_entries(merged_entries),
        }

        # Sequence number
        next_seq = self._next_sequence_number()

        parent_id = self.metadata.current_snapshot_id

        if commit_message is None:
            commit_message = f"add files by {author}"

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author=author,
            sequence_number=next_seq,
            user_created=True,
            operation_type="add-files",
            parent_snapshot_id=parent_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=commit_message,
            summary=summary,
        )

        self._stamp_provenance(snap, read_sources, produced_by)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)
        return snap, new_entries

    def truncate_and_add_files(
        self,
        files: list[str] | None = None,
        author: str | None = None,
        commit_message: str | None = None,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
        preserves_sources: bool = False,
        entries: Iterable[dict] | None = None,
        manifest: bytes | None = None,
        borrowed_paths: Iterable[str] | None = None,
        unset_properties: tuple = (),
    ):
        """Truncate dataset (logical) and set manifest to provided files.

        - Writes a manifest that contains exactly the unique files provided,
          given as ``entries`` (manifest rows the writer built as it wrote -
          no read-back) or as ``files`` (paths read back and decoded here).
        - Does not delete objects from storage.
        - Useful for replace/overwrite semantics.
        - Refuses any file outside this dataset's location, except
          ``borrowed_paths``: CATALOG-INTERNAL, for a fork's clone/resync, the
          paths the catalog itself read from the pinned upstream manifest.
          Never pass caller-supplied paths there.
        """
        borrowed = frozenset(borrowed_paths or ())
        entries = self._manifest_entries(entries, manifest, "truncate_and_add_files")
        if entries is not None and files:
            raise ValueError("truncate_and_add_files takes entries OR files, not both")
        if author is None:
            raise ValueError("author must be provided when truncating/adding files")

        snapshot_id = self._allocate_snapshot_id()

        # Read previous summary for reporting deleted counts
        prev = self.snapshot(None)
        prev_total_files = 0
        prev_total_size = 0
        prev_total_records = 0
        if prev and prev.summary:
            # Reporting-only: these feed the "deleted-*" counters in the new
            # snapshot's summary. An unparseable value is worth 0 rather than a
            # failed truncate, because the totals that matter are derived from
            # the manifest actually written (see `_totals_from_entries`).
            prev_total_files = _as_int(prev.summary.get("total-data-files")) or 0
            prev_total_size = _as_int(prev.summary.get("total-files-size")) or 0
            prev_total_records = _as_int(prev.summary.get("total-records")) or 0

        if entries is not None:
            new_entries = self._entries_from_prebuilt(list(entries), set(), borrowed)
        else:
            # Build unique new entries (ignore duplicates in input). Only accept
            # parquet files and compute full statistics for each file.
            new_entries = []
            seen = set()
            for fp in files or ():
                if not fp or fp in seen:
                    continue
                if not fp.lower().endswith(".parquet"):
                    continue
                self._refuse_foreign_path(fp, borrowed)
                seen.add(fp)

                try:
                    data = None
                    if self.io and hasattr(self.io, "new_input"):
                        inp = self.io.new_input(fp)
                        with inp.open() as f:
                            data = f.read()
                    else:
                        if (
                            self.catalog
                            and getattr(self.catalog, "_storage_client", None)
                            and getattr(self.catalog, "gcs_bucket", None)
                        ):
                            bucket = self.catalog._storage_client.bucket(self.catalog.gcs_bucket)
                            parsed = fp
                            if parsed.startswith("gs://"):
                                parsed = parsed[5 + len(self.catalog.gcs_bucket) + 1 :]
                            blob = bucket.blob(parsed)
                            data = blob.download_as_bytes()

                    if data:
                        # Compute statistics using a single read of the compressed bytes
                        file_size = len(data)
                        manifest_entry = build_parquet_manifest_entry_from_bytes(
                            data, fp, file_size, field_id_by_name=self._field_id_by_name()
                        )
                    else:
                        # A genuinely empty object is a real state, not a failure:
                        # it holds no rows, and a zero-row entry describes it
                        # honestly. Only an unreadable file goes to the handler.
                        manifest_entry = ParquetManifestEntry(
                            file_path=fp,
                            file_format="parquet",
                            record_count=0,
                            null_counts=[],
                            file_size_in_bytes=0,
                            uncompressed_size_in_bytes=0,
                            column_uncompressed_sizes_in_bytes=[],
                            min_k_hashes=[],
                            histogram_counts=[],
                            histogram_bins=0,
                            min_values=[],
                            max_values=[],
                            min_lengths=[],
                            max_lengths=[],
                        )
                except Exception as err:
                    raise AddFilesReadError(
                        f"Cannot read {fp} to add it to {self.identifier}: {err}. "
                        "Refusing to register a file whose statistics are unknown."
                    ) from err
                new_entries.append(manifest_entry.to_dict())

        manifest_path = None
        if self.catalog and hasattr(self.catalog, "write_parquet_manifest"):
            manifest_path = self.catalog.write_parquet_manifest(
                snapshot_id, new_entries, self.metadata.location
            )

        # Build summary: previous entries become deleted
        deleted_data_files = prev_total_files
        deleted_files_size = prev_total_size
        deleted_data_size = (
            int(prev.summary.get("total-data-size", 0)) if prev and prev.summary else 0
        )
        deleted_records = prev_total_records

        added_data_files = len(new_entries)
        added_files_size = 0
        added_data_size = 0
        added_records = 0
        # Sum statistics from new entries
        for entry in new_entries:
            added_files_size += int(entry.get("file_size_in_bytes") or 0)
            added_data_size += int(entry.get("uncompressed_size_in_bytes") or 0)
            added_records += int(entry.get("record_count") or 0)

        total_data_files = added_data_files
        total_files_size = added_files_size
        total_data_size = added_data_size
        total_records = added_records

        summary = {
            "added-data-files": added_data_files,
            "added-files-size": added_files_size,
            "added-data-size": added_data_size,
            "added-records": added_records,
            "deleted-data-files": deleted_data_files,
            "deleted-files-size": deleted_files_size,
            "deleted-data-size": deleted_data_size,
            "deleted-records": deleted_records,
            "total-data-files": total_data_files,
            "total-files-size": total_files_size,
            "total-data-size": total_data_size,
            "total-records": total_records,
        }

        # Sequence number
        next_seq = self._next_sequence_number()

        parent_id = self.metadata.current_snapshot_id

        if commit_message is None:
            commit_message = f"truncate and add files by {author}"

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author=author,
            sequence_number=next_seq,
            user_created=True,
            operation_type="truncate-and-add-files",
            parent_snapshot_id=parent_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=commit_message,
            summary=summary,
        )

        # Replace in-memory snapshots: append snapshot and update current id
        self._stamp_provenance(snap, read_sources, produced_by, preserves_sources)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)

        for name in unset_properties:
            self.metadata.properties.pop(name, None)
        self._publish(snap, unset_properties=unset_properties)

        self._after_commit(author, snap)

    # ------------------------------------------------------------------
    # Merge-on-read deletes (see catalog/deletes.py and docs/design/MOR_DELETES_DESIGN.md)
    # ------------------------------------------------------------------

    def _advance_current_snapshot(self, snapshot_id: int) -> None:
        """Point the dataset at a new snapshot, remembering what it pointed at.

        The parent is captured here rather than re-read at save time because by
        then it is gone: `_persist_metadata` needs the value the commit was
        BUILT against, which is exactly what this call overwrites.
        """
        self._expected_current_snapshot_id = self.metadata.current_snapshot_id
        self.metadata.current_snapshot_id = snapshot_id

    def _persist_metadata(
        self, set_properties: dict | None = None, unset_properties: tuple = ()
    ) -> None:
        """Write the dataset document, conditional on the pointer not having moved.

        The condition is the whole point: every commit builds its manifest from a
        parent it read, and a writer that lost the race would otherwise publish a
        manifest that silently drops whatever the winner added. See
        SnapshotRaceError.

        A save that did not advance the pointer (an annotation, a description)
        passes no expectation - it is not racing anything.

        `set_properties` are property keys this commit sets on purpose; the
        catalog merges them onto the STORED properties in the same transaction
        (a commit never writes `metadata.properties` whole). Passed only when
        there are some, so a catalog stand-in without the keyword still works
        for every other commit.
        """
        if not (self.catalog and hasattr(self.catalog, "save_dataset_metadata")):
            return
        extra = {"set_properties": dict(set_properties)} if set_properties else {}
        if unset_properties:
            extra["unset_properties"] = tuple(unset_properties)
        self.catalog.save_dataset_metadata(
            self.identifier,
            self.metadata,
            expected_current_snapshot_id=getattr(
                self, "_expected_current_snapshot_id", _NO_SNAPSHOT_EXPECTATION
            ),
            **extra,
        )
        self._expected_current_snapshot_id = _NO_SNAPSHOT_EXPECTATION

    def _publish(
        self, snap: Snapshot, set_properties: dict | None = None, unset_properties: tuple = ()
    ) -> None:
        """Commit `snap`: move the pointer (conditionally), THEN write its snapshot document.

        The order is the fix for a lost update. Two writers that build on the same head in
        the same millisecond allocate the same id, and the snapshot document used to be
        written BEFORE the pointer swap - so the loser of the swap overwrote the winner's
        document with its own manifest, which never held the winner's files, and then
        rebased onto that. A commit that loses the swap now writes nothing at all.

        The Firestore catalog writes the head snapshot document inside the swap's own
        transaction (and refuses an id that is already taken), so the pointer never names a
        document that is missing or another writer's; the `save_snapshot` here is then a
        same-content rewrite, kept for catalogs that store snapshots only through it.
        """
        self._persist_metadata(set_properties=set_properties, unset_properties=unset_properties)
        if self.catalog and hasattr(self.catalog, "save_snapshot"):
            self.catalog.save_snapshot(self.identifier, snap)

    def _allocate_snapshot_id(self) -> int:
        """A snapshot id strictly greater than every one already recorded.

        Snapshot ids are wall-clock milliseconds by convention, but two
        commits in the same millisecond would collide — and for a delete
        commit the id also names the sidecar
        (``metadata/deletes-<id>.parquet``), so a collision silently
        overwrites the previous commit's delete state rather than merely
        racing a snapshot document.

        This is unique within ONE writer's view of the dataset only. Two
        writers on the same head can draw the same id; what makes the stored
        ids unique is that an id is claimed only by the commit that wins the
        pointer swap (`_publish`), and the swap refuses an id whose document
        already exists. The loser re-draws on its rebase, from a head that now
        includes the winner.
        """
        snapshot_id = int(time.time() * 1000)
        highest = max((s.snapshot_id for s in self.metadata.snapshots), default=0)
        return max(snapshot_id, highest + 1)

    def _read_current_delete_vectors(self, entries: list[dict]) -> dict[str, list[int]]:
        """Resolve the delete state the current manifest describes.

        Fail-closed on the same doctrine as `_parent_manifest_entries`: a
        sidecar the manifest references but cannot be read stops the commit,
        because merging against "no deletes" would silently resurrect rows.
        """
        from .deletes import read_delete_vectors_for_entries

        return read_delete_vectors_for_entries(self.io, entries)

    def _commit_delete_snapshot(
        self,
        *,
        new_entries: list[dict],
        author: str,
        commit_message: str,
        removed_entries: list[dict],
        newly_deleted_records: int,
        snapshot_id: int,
        audit_detail: dict,
        added_entries: Iterable[dict] = (),
        operation_type: str = "delete",
        audit_action: str = "delete",
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
    ) -> Snapshot:
        """Shared tail of delete_rows/delete_files/merge_commit: manifest,
        snapshot, persist.

        `new_entries` is always the COMPLETE entry list for the new manifest.
        `added_entries` is the subset of it that this commit newly registered —
        it exists only so the summary's `added-*` counters can be computed, and
        it stays empty for the two delete paths, whose snapshots add nothing.
        A merge is the only caller that both adds files and marks rows deleted
        in one snapshot, which is exactly the atomicity MERGE requires: a reader
        must never see the deletes without the appends."""
        manifest_path = None
        if self.catalog and hasattr(self.catalog, "write_parquet_manifest"):
            manifest_path = self.catalog.write_parquet_manifest(
                snapshot_id, new_entries, self.metadata.location
            )

        self.metadata.author = author
        self.metadata.timestamp_ms = snapshot_id

        removed_files_size = sum(int(e.get("file_size_in_bytes") or 0) for e in removed_entries)
        removed_data_size = sum(
            int(e.get("uncompressed_size_in_bytes") or 0) for e in removed_entries
        )
        total_deleted_records = sum(int(e.get("deleted_record_count") or 0) for e in new_entries)

        added_entries = list(added_entries)
        summary = {
            "added-data-files": len(added_entries),
            "added-files-size": sum(int(e.get("file_size_in_bytes") or 0) for e in added_entries),
            "added-data-size": sum(
                int(e.get("uncompressed_size_in_bytes") or 0) for e in added_entries
            ),
            "added-records": sum(int(e.get("record_count") or 0) for e in added_entries),
            "deleted-data-files": len(removed_entries),
            "deleted-files-size": removed_files_size,
            "deleted-data-size": removed_data_size,
            # Rows removed by THIS commit, computed by the caller: newly
            # marked positions (delete_rows — a fully-deleted file's rows are
            # all marked, so dropping its entry adds nothing more) or the
            # dropped files' remaining LIVE rows (delete_files).
            "deleted-records": newly_deleted_records,
            **self._totals_from_entries(new_entries),
            # Totals above are PHYSICAL (they describe the manifest's bytes,
            # which delete vectors do not change). Live rows for the snapshot
            # are total-records minus this.
            "total-deleted-records": total_deleted_records,
        }

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author=author,
            sequence_number=self._next_sequence_number(),
            user_created=True,
            operation_type=operation_type,
            parent_snapshot_id=self.metadata.current_snapshot_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=commit_message,
            summary=summary,
        )

        self._stamp_provenance(snap, read_sources, produced_by)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)

        self._publish(snap)

        self._emit_audit(
            audit_action,
            author=author,
            snapshot_id=snapshot_id,
            **audit_detail,
        )
        self._after_commit(author, snap)
        return snap

    def delete_rows(
        self,
        positions: dict[str, Iterable[int]],
        author: str | None = None,
        commit_message: str | None = None,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
    ) -> Snapshot:
        """Merge-on-read delete: mark row ordinals of named data files deleted.

        `positions` maps data-file paths (as they appear in the current
        manifest) to file-local, zero-based row ordinals in physical row
        order. No data file is rewritten: the positions are merged into each
        file's existing delete vector and written as one sidecar for this
        snapshot (`metadata/deletes-<snapshot_id>.parquet`), which the new
        manifest references per file. Readers subtract the vector; compaction
        eventually materialises it.

        A file whose every row ends up deleted is dropped from the manifest
        outright — an all-deleted file must never reach a reader.

        Ordinals already deleted are tolerated (idempotent re-delete). An
        ordinal out of range, a file not in the current manifest, or an
        unreadable current sidecar each abort the whole commit.
        """
        from .deletes import DELETE_FILE_PATH_KEY
        from .deletes import DELETED_RECORD_COUNT_KEY
        from .deletes import delete_vector_path
        from .deletes import write_delete_vector_file

        if author is None:
            raise ValueError("author must be provided when deleting from a dataset")
        if not positions:
            raise ValueError("delete_rows requires at least one file's positions")

        prev_snap = self.snapshot(None)
        if prev_snap is None or not getattr(prev_snap, "manifest_list", None):
            raise ValueError(f"{self.identifier} has no current manifest to delete from")

        entries = self._parent_manifest_entries(prev_snap)
        by_path = {e.get("file_path"): e for e in entries}

        missing = [p for p in positions if p not in by_path]
        if missing:
            raise ValueError(
                f"delete_rows: file(s) not in the current manifest of {self.identifier}: "
                f"{sorted(missing)}. The dataset may have been compacted or overwritten "
                "since the positions were computed; recompute against the current snapshot."
            )

        # Current delete state (fail-closed), then merge the new positions in.
        vectors = self._read_current_delete_vectors(entries)
        newly_deleted = 0
        for file_path, ordinals in positions.items():
            entry = by_path[file_path]
            record_count = int(entry.get("record_count") or 0)
            new_positions = {int(o) for o in ordinals}
            if not new_positions:
                continue
            out_of_range = [o for o in new_positions if o < 0 or o >= record_count]
            if out_of_range:
                raise ValueError(
                    f"delete_rows: position(s) {sorted(out_of_range)[:5]} out of range "
                    f"for {file_path} ({record_count} rows)"
                )
            existing = set(vectors.get(file_path, ()))
            added = new_positions - existing
            if not added:
                continue
            newly_deleted += len(added)
            vectors[file_path] = sorted(existing | added)

        if newly_deleted == 0:
            raise ValueError("delete_rows: every named position is already deleted")

        snapshot_id = self._allocate_snapshot_id()

        # Fully-deleted files leave the manifest (and the sidecar) entirely.
        removed_entries = []
        for file_path in list(vectors):
            entry = by_path.get(file_path)
            if entry is not None and len(vectors[file_path]) >= int(entry.get("record_count") or 0):
                removed_entries.append(entry)
                del vectors[file_path]
        removed_paths = {e.get("file_path") for e in removed_entries}

        # One sidecar per snapshot holds ALL live delete state — touched files
        # merged, untouched vectors copied forward — so a snapshot's deletes
        # are addressable through exactly one object (time travel reads the
        # snapshot's own sidecar, nothing older).
        sidecar_path = None
        if vectors:
            sidecar_path = delete_vector_path(self.metadata.location, snapshot_id)
            write_delete_vector_file(self.io, sidecar_path, vectors)

        new_entries = []
        for entry in entries:
            file_path = entry.get("file_path")
            if file_path in removed_paths:
                continue
            e = dict(entry)
            if file_path in vectors:
                e[DELETE_FILE_PATH_KEY] = sidecar_path
                e[DELETED_RECORD_COUNT_KEY] = len(vectors[file_path])
            else:
                e[DELETE_FILE_PATH_KEY] = None
                e[DELETED_RECORD_COUNT_KEY] = 0
            new_entries.append(e)

        if commit_message is None:
            files_touched = len(positions)
            commit_message = (
                f"delete {newly_deleted} row(s) across {files_touched} file(s) by {author}"
            )

        return self._commit_delete_snapshot(
            new_entries=new_entries,
            author=author,
            commit_message=commit_message,
            read_sources=read_sources,
            produced_by=produced_by,
            removed_entries=removed_entries,
            newly_deleted_records=newly_deleted,
            snapshot_id=snapshot_id,
            audit_detail={
                "mode": "positions",
                "rows_deleted": newly_deleted,
                "files_touched": len(positions),
                "files_removed": len(removed_entries),
                "delete_vector": sidecar_path,
            },
        )

    # What a merge_commit may call itself in the snapshot log and the audit
    # trail. MERGE, UPDATE and DELETE are the SAME physical operation - retire
    # addresses, append files - but they are not the same statement, and a
    # reader of the history cannot tell which one ran if all three say "merge".
    # A closed set rather than a free string: this is a vocabulary other tools
    # read, so a caller must not be able to coin a word in it. "delete" is the
    # word `delete_rows` already uses, deliberately reused rather than doubled.
    MERGE_OPERATIONS = ("merge", "update", "delete")

    def compaction_commit(
        self,
        files: Iterable[str] | None = None,
        retired_files: Iterable[str] | None = None,
        author: str | None = None,
        baseline_snapshot_id: int | None = None,
        commit_message: str | None = None,
        agent: str = "opteryx-engine",
        entries: Iterable[dict] | None = None,
        manifest: bytes | None = None,
    ):
        """Retire whole data files and add their replacements, in ONE snapshot.

        The commit half of compaction. The replacements arrive in ONE of two
        forms: ``entries``, manifest entry dicts the writer built as it wrote
        (``DataFileWriter.close().to_dict()``), or ``files``, paths already
        written to storage that this method reads back and decodes to build
        entries for. A producer that has the entries passes them: reading a
        4 GB output back to describe it is a full extra pass over every byte
        compaction just wrote. ``retired_files`` are the paths the outputs
        replace. Both halves land together because a reader that saw either
        alone would see those rows twice or not at all.

        WHOLE-FILE retirement, deliberately distinct from ``merge_commit``'s
        row-ordinal form. Compaction replaces files wholesale, and saying that by
        naming every ordinal would mean 30.9M integers to retire two
        nyc_taxicab files — and would leave the retirement to be INFERRED by
        noticing a file's ordinals happened to cover all its rows, rather than
        stated.

        ⛔ THE ROW-COUNT INVARIANT IS THE POINT OF THIS METHOD. Compaction only
        ever rewrites rows, so the outputs must hold exactly as many LIVE records
        as the inputs did. An inverted predicate, a reader regression on some
        column type, a mis-derived chunk group: every one of them shows up here
        as a count mismatch, and without the check they are silent data loss.
        LIVE rows, because merge-on-read deletes are MATERIALISED by a rewrite —
        a compacted output carries no delete vector, so it holds the input's
        ``record_count`` minus its ``deleted_record_count``.

        Raises rather than returning None on a failed invariant. The caller wrote
        files before calling and only the caller knows how to remove them; a
        silent None would leave them orphaned, which is exactly how the previous
        compactor leaked one output per timed-out pass.

        A head that moved since ``baseline_snapshot_id`` (the snapshot the pass was
        planned against) is committed over when every commit since added rows or changed
        none (`_only_safe_commits_since`), and refused otherwise. A lost pointer swap
        is rebuilt on the new head once, under the same check (COMPACTION_COMMIT_ATTEMPTS).
        """
        entries = self._manifest_entries(entries, manifest, "compaction_commit")

        if author is None:
            raise ValueError("author must be provided when compacting a dataset")

        retired = {path for path in (retired_files or []) if path}
        if not retired:
            raise ValueError("compaction_commit retires no files; nothing to replace")
        if entries is not None and files is not None:
            raise ValueError("compaction_commit takes entries OR files, not both")

        for attempt in range(1, COMPACTION_COMMIT_ATTEMPTS + 1):
            snap, new_entries, replaced = self._stage_compaction(
                retired,
                author=author,
                baseline_snapshot_id=baseline_snapshot_id,
                commit_message=commit_message,
                agent=agent,
                entries=entries,
                files=files,
            )
            try:
                self._publish(snap)
                break
            except SnapshotRaceError:
                if attempt == COMPACTION_COMMIT_ATTEMPTS:
                    raise
            # Lost the pointer swap to a commit that landed after this was staged. Rebuild
            # once on the new head, checked exactly as a moved baseline is: the head this
            # attempt was built on becomes the baseline. The entries built the first time
            # are reused, so the outputs are never read back twice.
            baseline_snapshot_id = self._expected_current_snapshot_id
            self._metadata = self.catalog.load_dataset(self.identifier).metadata
            self._expected_current_snapshot_id = _NO_SNAPSHOT_EXPECTATION
            entries, files = new_entries, None

        self._emit_audit(
            "compact",
            author=author,
            snapshot_id=snap.snapshot_id,
            files_added=len(new_entries),
            files_removed=len(replaced),
            bytes_added=snap.summary["added-files-size"],
            bytes_removed=snap.summary["deleted-files-size"],
            records_added=snap.summary["added-records"],
            records_removed=snap.summary["deleted-records"],
        )
        self._record_compaction(snap)
        self._after_commit(author, snap)
        return snap

    def _record_compaction(self, snap: Snapshot) -> None:
        """Tell commit-time compaction requests what this compaction left, so they count
        from here (`auto_compaction`). Never raises: the compaction has landed."""
        if self.catalog is None or not hasattr(self.catalog, "record_compaction"):
            return
        small = (snap.summary or {}).get("small-data-files")
        if small is None:
            return
        try:
            self.catalog.record_compaction(self.identifier, int(small))
        except Exception as exc:  # noqa: BLE001 - the commit already landed
            _alert(
                exc,
                note="could not record a compaction for commit-time requests",
                fingerprint=("auto-compaction-record", self.identifier),
                context={"dataset": self.identifier},
            )

    def _only_safe_commits_since(self, baseline_snapshot_id: int) -> bool:
        """Whether a compaction or a merge planned against `baseline_snapshot_id` may
        commit on the current head instead.

        The mirror of an append's rebase (`_rebase_onto_current`), and the same list:
        every commit since the baseline must add rows or change none
        (`REBASE_SAFE_OPERATIONS`), and the schema may have moved only by ADDING columns
        - the compacted files lack them and read them as NULL, as an appended file would.
        A streaming table takes an append every minute or so, and refusing on any moved
        head meant its compaction lost that race on most passes (opteryx.fleet.metrics,
        2026-12-08: three of four).

        A MERGE, UPDATE or DELETE asks the same question (`merge_commit`): over a commit
        that changed or removed rows it would keep its own copy of a row beside the
        winner's (architect, 2026-12-29).

        Being allowed over the commits is half of it. `_stage_compaction` still requires
        every retired file to be in the CURRENT manifest (a compaction in between that
        took one is refused there) and balances the row count against the current
        manifest's live rows (a delete in between could not get past it either, though
        this walk refuses one first).
        """
        sid = self.metadata.current_snapshot_id
        for _ in range(MAX_ANCESTOR_WALK):
            if sid == baseline_snapshot_id:
                break
            snap = self.snapshot(sid) if sid is not None else None
            if snap is None or snap.operation_type not in REBASE_SAFE_OPERATIONS:
                return False
            sid = snap.parent_snapshot_id
        else:
            return False
        base = self.snapshot(baseline_snapshot_id)
        if base is None:
            return False
        if base.schema_id != self.metadata.current_schema_id:
            return _schema_only_adds_columns(self.schema(base.schema_id), self.schema())
        return True

    def _stage_compaction(
        self,
        retired: set,
        *,
        author: str,
        baseline_snapshot_id: int | None,
        commit_message: str | None,
        agent: str,
        entries: list | None,
        files: Iterable[str] | None,
    ):
        """Build compaction's snapshot on the current head - manifest written, snapshot
        appended and the pointer advanced on `self.metadata` - without persisting it.
        Returns the snapshot, the output entries and the manifest entries they replace."""
        from opteryx_catalog.exceptions import CompactionInvariantError

        prev = self.snapshot(None)
        if prev is None:
            raise CompactionInvariantError("cannot compact a dataset with no committed snapshot")

        # A commit that landed between planning and here is one the outputs never saw. One
        # that only added rows (or changed none) is carried forward untouched; anything
        # else may have removed rows the pass read, so the pass refuses BEFORE its outputs
        # are counted as progress.
        if (
            baseline_snapshot_id is not None
            and self.metadata.current_snapshot_id != baseline_snapshot_id
            and not self._only_safe_commits_since(baseline_snapshot_id)
        ):
            raise CompactionInvariantError(
                "dataset changed during compaction; refusing to overwrite a concurrent commit"
            )

        prev_entries = self._parent_manifest_entries(prev)
        retained = [
            e for e in prev_entries if isinstance(e, dict) and e.get("file_path") not in retired
        ]
        replaced = [
            e for e in prev_entries if isinstance(e, dict) and e.get("file_path") in retired
        ]
        if len(replaced) != len(retired):
            missing = sorted(retired - {e.get("file_path") for e in replaced})
            raise CompactionInvariantError(
                f"compaction_commit names {len(missing)} file(s) not in the current "
                f"manifest: {missing[:3]}"
            )

        existing = {e.get("file_path") for e in retained if e.get("file_path")}
        if entries is not None:
            new_entries = self._entries_from_prebuilt(list(entries), existing)
        else:
            new_entries = self._build_entries_for_files(list(files or ()), existing)
        if not new_entries:
            raise CompactionInvariantError("compaction_commit wrote no readable output files")

        live_in = sum(
            int(e.get("record_count") or 0) - int(e.get("deleted_record_count") or 0)
            for e in replaced
        )
        rows_out = sum(int(e.get("record_count") or 0) for e in new_entries)
        if live_in != rows_out:
            raise CompactionInvariantError(
                f"compaction would change the row count: {live_in} live rows in, "
                f"{rows_out} rows out. Refusing the commit; the inputs are untouched."
            )

        merged_entries = retained + new_entries
        snapshot_id = self._allocate_snapshot_id()
        manifest_path = None
        if self.catalog and hasattr(self.catalog, "write_parquet_manifest"):
            manifest_path = self.catalog.write_parquet_manifest(
                snapshot_id, merged_entries, self.metadata.location
            )

        added_size = sum(int(e.get("file_size_in_bytes") or 0) for e in new_entries)
        added_data = sum(int(e.get("uncompressed_size_in_bytes") or 0) for e in new_entries)
        removed_size = sum(int(e.get("file_size_in_bytes") or 0) for e in replaced)
        removed_data = sum(int(e.get("uncompressed_size_in_bytes") or 0) for e in replaced)

        summary = {
            "added-data-files": len(new_entries),
            "added-files-size": added_size,
            "added-data-size": added_data,
            "added-records": rows_out,
            "deleted-data-files": len(replaced),
            "deleted-files-size": removed_size,
            "deleted-data-size": removed_data,
            "deleted-records": live_in,
            **self._totals_from_entries(merged_entries),
            "agent_meta": {"committer": agent},
        }

        if commit_message is None:
            commit_message = f"Compaction: {len(replaced)} files -> {len(new_entries)} files"
        # Maintenance reads its own parent and nothing else: an empty receipt,
        # asserted here rather than left to a caller, and no effect on `sources`.
        read_sources: list = []
        produced_by = None

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author=author,
            sequence_number=self._next_sequence_number(),
            user_created=False,
            operation_type="compact",
            parent_snapshot_id=self.metadata.current_snapshot_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=commit_message,
            summary=summary,
        )

        self._stamp_provenance(snap, read_sources, produced_by)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)
        return snap, new_entries, replaced

    def merge_commit(
        self,
        files: Iterable[str] | None = None,
        positions: dict[str, Iterable[int]] | None = None,
        author: str | None = None,
        commit_message: str | None = None,
        footer_only: bool = False,
        operation: str = "merge",
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
        entries: Iterable[dict] | None = None,
        manifest: bytes | None = None,
        baseline_snapshot_id: Any = _NO_SNAPSHOT_EXPECTATION,
    ) -> Snapshot:
        """Register data files AND mark row ordinals deleted, in ONE snapshot.

        This is `add_files` and `delete_rows` fused, and the fusion is the
        point rather than a convenience: MERGE replaces a row by marking the
        old ordinal deleted and appending its replacement, and a reader that
        observed either half alone would see the row twice or not at all.
        Neither existing primitive can express that — `add_files` marks nothing
        deleted, and a `delete_rows` snapshot adds no files.

        A target with no snapshots at all is a valid destination: there is
        nothing to carry forward and the merge writes the dataset's FIRST
        snapshot, which is how an insert-only MERGE bootstraps a relation that
        was created but never written to.

        The files to add arrive as `entries` (manifest rows the writer built
        as it wrote - no read-back) or as `files`, paths already written to
        storage that are read back and decoded here, as `add_files` takes
        them. `positions` maps data-file paths in the CURRENT manifest to
        file-local, zero-based ordinals in physical row order, as `delete_rows`
        takes them. Either may be empty — an insert-only merge names no
        positions, a delete-only merge names no files — but not both.

        Unlike `delete_rows`, positions that are all already deleted are NOT an
        error: a merge whose deletes are entirely redundant may still have rows
        to append, and refusing it would fail a statement that has real work to
        do. A merge that is a complete no-op is still refused, since it would
        write a snapshot describing nothing.

        A file whose every row ends up deleted is dropped from the manifest
        outright — an all-deleted file must never reach a reader.

        `operation` names the STATEMENT for the snapshot log and the audit
        trail, and must be one of `MERGE_OPERATIONS`. It changes nothing about
        what is committed — UPDATE and DELETE are MERGE with a degenerate
        source, and reach here through this same method — only what the history
        says ran.

        `baseline_snapshot_id` is the snapshot the statement READ (None: the dataset
        had none). If the head has moved since, the commit is refused with
        `SnapshotRaceError` unless every commit in between added rows or changed none
        (`_only_safe_commits_since`) and left every file in `positions` in place. An
        insert-only merge names no positions, so only this can tell that another
        writer already inserted its rows. Not stated, nothing is checked: an engine
        older than the argument.
        """
        entries = self._manifest_entries(entries, manifest, "merge_commit")
        if operation not in self.MERGE_OPERATIONS:
            raise ValueError(
                f"merge_commit: operation must be one of {self.MERGE_OPERATIONS}, got {operation!r}"
            )
        from .deletes import DELETE_FILE_PATH_KEY
        from .deletes import DELETED_RECORD_COUNT_KEY
        from .deletes import delete_vector_path
        from .deletes import write_delete_vector_file

        if author is None:
            raise ValueError("author must be provided when merging into a dataset")

        files = list(files or ())
        positions = positions or {}
        if entries is not None and files:
            raise ValueError("merge_commit takes entries OR files, not both")
        prebuilt = list(entries) if entries is not None else None
        if not files and not prebuilt and not positions:
            raise ValueError("merge_commit requires files to add, positions to delete, or both")

        # A relation that exists but has never been committed to has NO parent
        # snapshot and therefore nothing to carry forward. That is the state
        # `add_files` already commits into (see its `prev_entries = []`), and an
        # insert-only MERGE - a statement whose only reachable arm is WHEN NOT
        # MATCHED THEN INSERT - is exactly how such a target is bootstrapped.
        # Refusing it was an asymmetry rather than a rule: the same MERGE
        # against a TRUNCATEd relation already commits, because truncate leaves
        # a snapshot whose manifest is empty rather than absent, and the two
        # states are identical in data.
        #
        # Nothing is relaxed for the delete half. With no entries, `by_path` is
        # empty and every named position falls into the `missing` check below,
        # so a merge that claims to retire a row of a relation holding no files
        # still fails, loudly, naming the files it could not find.
        #
        # A snapshot that exists but names no manifest is NOT this case - that
        # is a broken commit, not a fresh relation - and keeps refusing.
        head = self.metadata.current_snapshot_id
        moved = (
            baseline_snapshot_id is not _NO_SNAPSHOT_EXPECTATION and head != baseline_snapshot_id
        )
        # A None baseline names no schema to compare the current one with, so it is refused.
        if moved and (
            baseline_snapshot_id is None or not self._only_safe_commits_since(baseline_snapshot_id)
        ):
            raise SnapshotRaceError(
                f"{self.identifier} moved from snapshot {baseline_snapshot_id} to {head} during "
                f"this {operation}, by a commit that may have changed the rows it read"
            )

        prev_snap = self.snapshot(None)
        entries: list[dict] = []
        if prev_snap is not None:
            if not getattr(prev_snap, "manifest_list", None):
                raise ValueError(f"{self.identifier} has no current manifest to merge into")
            entries = self._parent_manifest_entries(prev_snap)
            self._warn_if_summary_disagrees(prev_snap, entries)
        by_path = {e.get("file_path"): e for e in entries}

        missing = [p for p in positions if p not in by_path]
        if missing and moved:
            raise SnapshotRaceError(
                f"{self.identifier} moved from snapshot {baseline_snapshot_id} to {head} during "
                f"this {operation}, which removed file(s) it read: {sorted(missing)[:3]}"
            )
        if missing:
            raise ValueError(
                f"merge_commit: file(s) not in the current manifest of {self.identifier}: "
                f"{sorted(missing)}. The dataset may have been compacted or overwritten "
                "since the positions were computed; recompute against the current snapshot."
            )

        # Current delete state (fail-closed), then merge the new positions in.
        vectors = self._read_current_delete_vectors(entries)
        newly_deleted = 0
        for file_path, ordinals in positions.items():
            entry = by_path[file_path]
            record_count = int(entry.get("record_count") or 0)
            new_positions = {int(o) for o in ordinals}
            if not new_positions:
                continue
            out_of_range = [o for o in new_positions if o < 0 or o >= record_count]
            if out_of_range:
                raise ValueError(
                    f"merge_commit: position(s) {sorted(out_of_range)[:5]} out of range "
                    f"for {file_path} ({record_count} rows)"
                )
            existing_positions = set(vectors.get(file_path, ()))
            added = new_positions - existing_positions
            if not added:
                continue
            newly_deleted += len(added)
            vectors[file_path] = sorted(existing_positions | added)

        snapshot_id = self._allocate_snapshot_id()

        # Fully-deleted files leave the manifest (and the sidecar) entirely.
        removed_entries = []
        for file_path in list(vectors):
            entry = by_path.get(file_path)
            if entry is not None and len(vectors[file_path]) >= int(entry.get("record_count") or 0):
                removed_entries.append(entry)
                del vectors[file_path]
        removed_paths = {e.get("file_path") for e in removed_entries}

        # One sidecar per snapshot holds ALL live delete state — touched files
        # merged, untouched vectors copied forward — so a snapshot's deletes
        # are addressable through exactly one object.
        sidecar_path = None
        if vectors:
            sidecar_path = delete_vector_path(self.metadata.location, snapshot_id)
            write_delete_vector_file(self.io, sidecar_path, vectors)

        carried_entries = []
        for entry in entries:
            file_path = entry.get("file_path")
            if file_path in removed_paths:
                continue
            e = dict(entry)
            if file_path in vectors:
                e[DELETE_FILE_PATH_KEY] = sidecar_path
                e[DELETED_RECORD_COUNT_KEY] = len(vectors[file_path])
            else:
                e[DELETE_FILE_PATH_KEY] = None
                e[DELETED_RECORD_COUNT_KEY] = 0
            carried_entries.append(e)

        # New files carry no delete debt: nothing can have marked a row of a
        # file that did not exist until this commit.
        if prebuilt is not None:
            added_entries = self._entries_from_prebuilt(prebuilt, set(by_path))
        else:
            added_entries = self._build_entries_for_files(
                files, set(by_path), footer_only=footer_only
            )

        if not added_entries and newly_deleted == 0 and not removed_entries:
            raise ValueError(
                "merge_commit: nothing to commit — no new files registered and every "
                "named position is already deleted"
            )

        if commit_message is None:
            commit_message = (
                f"{operation}: {len(added_entries)} file(s) added, {newly_deleted} "
                f"row(s) deleted across {len(positions)} file(s) by {author}"
            )

        return self._commit_delete_snapshot(
            new_entries=carried_entries + added_entries,
            added_entries=added_entries,
            operation_type=operation,
            audit_action=operation,
            read_sources=read_sources,
            produced_by=produced_by,
            author=author,
            commit_message=commit_message,
            removed_entries=removed_entries,
            newly_deleted_records=newly_deleted,
            snapshot_id=snapshot_id,
            audit_detail={
                "files_added": len(added_entries),
                "rows_deleted": newly_deleted,
                "files_touched": len(positions),
                "files_removed": len(removed_entries),
                "delete_vector": sidecar_path,
            },
        )

    def delete_files(
        self,
        paths: Iterable[str],
        author: str | None = None,
        commit_message: str | None = None,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
    ) -> Snapshot:
        """Copy-on-write whole-file delete: drop named data files from the manifest.

        The cheap path for a delete that provably covers whole files (e.g. a
        partition-aligned predicate settled from manifest bounds): one
        manifest write, no data read, no delete-vector debt. The files' bytes
        stay in storage for older snapshots; the reclamation sweeps collect
        them once no retained snapshot references them.
        """
        from .deletes import DELETE_FILE_PATH_KEY
        from .deletes import DELETED_RECORD_COUNT_KEY
        from .deletes import delete_vector_path
        from .deletes import write_delete_vector_file

        if author is None:
            raise ValueError("author must be provided when deleting from a dataset")
        target_paths = set(paths)
        if not target_paths:
            raise ValueError("delete_files requires at least one path")

        prev_snap = self.snapshot(None)
        if prev_snap is None or not getattr(prev_snap, "manifest_list", None):
            raise ValueError(f"{self.identifier} has no current manifest to delete from")

        entries = self._parent_manifest_entries(prev_snap)
        by_path = {e.get("file_path"): e for e in entries}
        missing = [p for p in target_paths if p not in by_path]
        if missing:
            raise ValueError(
                f"delete_files: file(s) not in the current manifest of {self.identifier}: "
                f"{sorted(missing)}"
            )

        removed_entries = [by_path[p] for p in sorted(target_paths)]
        snapshot_id = self._allocate_snapshot_id()

        # Carry surviving files' delete vectors forward into this snapshot's
        # own sidecar (dropped files' vectors die with their entries).
        vectors = self._read_current_delete_vectors(
            [e for e in entries if e.get("file_path") not in target_paths]
        )
        sidecar_path = None
        if vectors:
            sidecar_path = delete_vector_path(self.metadata.location, snapshot_id)
            write_delete_vector_file(self.io, sidecar_path, vectors)

        new_entries = []
        for entry in entries:
            file_path = entry.get("file_path")
            if file_path in target_paths:
                continue
            e = dict(entry)
            if file_path in vectors:
                e[DELETE_FILE_PATH_KEY] = sidecar_path
                e[DELETED_RECORD_COUNT_KEY] = len(vectors[file_path])
            else:
                e[DELETE_FILE_PATH_KEY] = None
                e[DELETED_RECORD_COUNT_KEY] = 0
            new_entries.append(e)

        if commit_message is None:
            commit_message = f"delete {len(removed_entries)} file(s) by {author}"

        removed_live_records = sum(
            int(e.get("record_count") or 0) - int(e.get("deleted_record_count") or 0)
            for e in removed_entries
        )

        return self._commit_delete_snapshot(
            new_entries=new_entries,
            author=author,
            commit_message=commit_message,
            read_sources=read_sources,
            produced_by=produced_by,
            removed_entries=removed_entries,
            newly_deleted_records=removed_live_records,
            snapshot_id=snapshot_id,
            audit_detail={
                "mode": "files",
                "files_removed": len(removed_entries),
                "delete_vector": sidecar_path,
            },
        )

    def delete_vectors(self, snapshot_id: int | None = None) -> dict[str, list[int]]:
        """The delete state a snapshot's manifest describes.

        Returns ``{data_file_path: sorted deleted row ordinals}`` for exactly
        the files the manifest attributes deletes to — empty for a dataset
        with no delete debt. This is the read-side entry point: a scan
        subtracts these ordinals from each file. Raises if a referenced
        sidecar cannot be read (serving unfiltered rows would silently
        resurrect deleted data).
        """
        from .deletes import read_delete_vectors_for_entries

        snap = self.snapshot(snapshot_id)
        if snap is None or not getattr(snap, "manifest_list", None):
            return {}
        from .manifest import get_parsed_manifest

        entries = get_parsed_manifest(self.io, snap.manifest_list)
        return read_delete_vectors_for_entries(self.io, entries)

    def delete_vectors_for(self, entries: Iterable[Any]) -> dict[str, list[int]]:
        """The delete state of manifest rows the caller already holds - see
        `Dataset.delete_vectors_for`. The planner decodes the manifest itself
        (`manifest_bytes`), so resolving deletes must not parse it again."""
        from .deletes import read_delete_vectors_for_entries

        return read_delete_vectors_for_entries(self.io, entries)

    def manifest_bytes(self, snapshot_id: int | None = None) -> bytes | None:
        """The raw manifest parquet of a snapshot - see `Dataset.manifest_bytes`.

        Read through `self.io`, so a caller that wraps the FileIO with a cache
        (opteryx-core's CachingFileIO) serves it from there. Nothing is parsed
        here: the reader decodes it."""
        snap = self.snapshot(snapshot_id)
        if snap is None or not getattr(snap, "manifest_list", None):
            return None
        with self.io.new_input(snap.manifest_list).open() as f:
            return f.read()

    def scan(self, row_filter=None, snapshot_id: int | None = None) -> Iterable[Datafile]:
        """Return Datafile objects for the given snapshot.

        - If `snapshot_id` is None, use the current snapshot.

        A snapshot carrying no manifest is an empty dataset. A snapshot whose
        manifest exists but cannot be read is a failure, and raises: yielding
        no rows would be indistinguishable from an empty dataset.
        """
        # Determine snapshot to read using the dataset-level helper which
        # prefers the in-memory current snapshot and otherwise performs a
        # backend lookup for the requested id.
        snap = self.snapshot(snapshot_id)

        if snap is None or not getattr(snap, "manifest_list", None):
            return

        # Use Arrow-native manifest retrieval (30-50% faster than to_pylist)
        from .manifest_arrow import get_arrow_manifest_rows

        for r in get_arrow_manifest_rows(self.io, snap.manifest_list):
            yield Datafile(entry=r)

    def manifest_sketch_vectors(self, snapshot_id: int | None = None) -> dict:
        """Whole-column native draken Vectors for the sketch columns of a snapshot.

        Returns ``{column_name: Vector}`` for ``min_k_hashes`` / ``histogram_counts``
        so the planner can reduce them with native kernels instead of the per-file
        boxed lists. Reads through the same cached manifest retrieval as ``scan``
        (a cache hit when scan ran first), so this adds no extra decode. Empty dict
        when the snapshot has no manifest.
        """
        snap = self.snapshot(snapshot_id)
        if snap is None or not getattr(snap, "manifest_list", None):
            return {}
        from .manifest_arrow import get_arrow_manifest

        return get_arrow_manifest(self.io, snap.manifest_list).sketch_vectors

    def describe(self, snapshot_id: int | None = None, bins: int = 10) -> dict:
        """Describe all schema columns for the given snapshot.

        Returns a dict mapping column name -> statistics (same shape as
        the previous `describe` per-column output).
        """
        snap = self.snapshot(snapshot_id)
        manifest_path = getattr(snap, "manifest_list", None) if snap is not None else None
        # A dataset PROJECTED from an external catalog has no snapshots -
        # nothing commits to it, so there is no version history for a
        # pointer to hang off - but it may still carry a statistics
        # manifest, recorded on the document itself by the refresh that
        # wrote it (opteryx_catalog.stub_projection's `manifest-list`).
        # Same format, same reader; only the pointer lives elsewhere.
        #
        # Only when no snapshot was ASKED for: `describe(snapshot_id=...)`
        # is a question about one point in history, and answering it with a
        # statistics file that describes the source as it is now would be a
        # different question's answer.
        if not manifest_path and snapshot_id is None:
            manifest_path = getattr(self.metadata, "manifest_list", None)
        if not manifest_path:
            raise ValueError("No manifest available for this dataset/snapshot")

        # Read manifest once using Arrow-native retrieval (30-50% faster)
        from .manifest_arrow import get_arrow_manifest

        manifest = get_arrow_manifest(self.io, manifest_path)
        entries = manifest.to_pylist()  # Convert to list only when needed
        if not entries:
            raise ValueError("Empty manifest data")

        # Resolve schema and describe all columns. A schema that cannot be
        # fetched used to be flattened into the same bare "Schema unavailable"
        # as a dataset that genuinely has none, which sent people looking for a
        # missing schema when the real answer was a Firestore permission or
        # transport error. Chain the cause instead.
        try:
            relation_schema = self.schema()
        except Exception as err:
            raise ValueError(
                f"Schema for {self.identifier} could not be read; cannot describe all columns"
            ) from err

        if relation_schema is None:
            raise ValueError("Schema unavailable; cannot describe all columns")

        # A PROJECTED dataset stores its schema INLINE on the document - a plain
        # list of stored-spelling column dicts (stub_projection's SCHEMA_FIELD) -
        # because it has no schema history to point at: the external catalog owns
        # evolution and a projection of one version is all there is. `schema()`
        # has no `current_schema_id` to resolve for one, so it returns that list
        # verbatim, and everything below wants `.columns`. Normalise the two
        # shapes here rather than at each use.
        schema_columns = getattr(relation_schema, "columns", None)
        if schema_columns is None and isinstance(relation_schema, (list, tuple)):
            schema_columns = list(relation_schema)
        elif schema_columns is None and isinstance(relation_schema, dict):
            schema_columns = relation_schema.get("columns") or []
        if not schema_columns:
            raise ValueError("Schema unavailable; cannot describe all columns")

        # Inline columns are dicts; a resolved schema's are objects.
        def _column_name(column):
            return column["name"] if isinstance(column, dict) else column.name

        # Map column name -> index for every schema column
        col_to_idx: dict[str, int] = {_column_name(c): i for i, c in enumerate(schema_columns)}

        # Map column name -> stable field id, where the schema has one. An
        # entry's per-column lists are in the order of the FILE that produced
        # it (`field_ids[i]` names the column behind `min_values[i]`), and a
        # file need not share the schema's column order: an upload whose
        # columns arrive in another order is written exactly as it arrived.
        # Reading such an entry by schema position put one column's bounds on
        # another - public.github.events reported `created_at` with the text
        # ordinal of a URL ("https:/") as its maximum and `actor_id` with that
        # of the `payload` column ("{}"). Positions are only the fallback for
        # entries written before field ids existed.
        def _column_field_id(column):
            fid = column.get("id") if isinstance(column, dict) else getattr(column, "id", None)
            return _as_int(fid)

        col_to_fid: dict[str, int | None] = {
            _column_name(c): _column_field_id(c) for c in schema_columns
        }

        def _entry_positions(ent: dict) -> dict[str, int | None]:
            """Schema column -> position in this entry's lists; None = absent."""
            entry_fids = ent.get("field_ids")
            if not isinstance(entry_fids, (list, tuple)) or not entry_fids:
                return col_to_idx
            position_of_fid: dict[int, int] = {}
            for position, fid in enumerate(entry_fids):
                fid = _as_int(fid)
                if fid is not None and fid not in position_of_fid:
                    position_of_fid[fid] = position
            if not position_of_fid:
                return col_to_idx
            positions: dict[str, int | None] = {}
            for name, schema_idx in col_to_idx.items():
                fid = col_to_fid.get(name)
                # A schema with no ids cannot be matched by id: keep position.
                positions[name] = schema_idx if fid is None else position_of_fid.get(fid)
            return positions

        # The stored type spelling per column, which is what turns an ordinal key
        # back into a value. Read from the same two shapes the columns come in.
        # An UNDECLARED type is None here, not a spelling: see
        # `SchemaColumn.type_is_declared`. `_from_ordinal` treats None as "no
        # reinterpretation", which is exactly the behaviour a column with no
        # stored type had before ordinal decoding existed.
        column_types: dict[str, str | None] = {}
        for column in schema_columns:
            if isinstance(column, dict):
                column_types[column["name"]] = (
                    _stored_type_display(column) if column.get("type") is not None else None
                )
            else:
                column_types[column.name] = column.type if column.type_is_declared else None

        # Initialize accumulators per column
        stats: dict[str, dict] = {}
        for name in col_to_idx:
            stats[name] = {
                "null_count": 0,
                "mins": [],
                "maxs": [],
                "hashes": set(),
                "file_hist_infos": [],
                "uncompressed_bytes": 0,
                # ARRAY only: the same sketch and bounds every column gets,
                # computed over the flat child vector rather than the rows.
                "element_hashes": set(),
                "element_mins": [],
                "element_maxs": [],
                # Text columns only: the shortest and longest value, in bytes.
                # `lengths_known` goes False the moment one file that holds a
                # value for this column has no length for it - see
                # `_merge_file_lengths`.
                "min_length": None,
                "max_length": None,
                "lengths_known": True,
                # Text columns only: summed content profiles, and whether
                # every file holding a value had one. See
                # `_merge_file_profile`.
                "content": content_types.ProfileSum(),
                "content_known": True,
            }
        length_columns = {name for name in col_to_idx if _has_byte_lengths(column_types.get(name))}

        total_rows = 0

        # Single pass through entries updating per-column accumulators
        for ent in entries:
            if not isinstance(ent, dict):
                continue
            total_rows += int(ent.get("record_count") or 0)

            # prefetch lists
            ncounts = ent.get("null_counts") or []
            mks = ent.get("min_k_hashes") or []
            hists = ent.get("histogram_counts") or []
            mv = ent.get("min_values") or []
            xv = ent.get("max_values") or []
            col_sizes = ent.get("column_uncompressed_sizes_in_bytes") or []
            emv = ent.get("element_min_values") or []
            exv = ent.get("element_max_values") or []
            emks = ent.get("element_min_k_hashes") or []
            minls = ent.get("min_lengths") or []
            maxls = ent.get("max_lengths") or []
            profiles = ent.get("content_profiles") or []
            file_rows = _as_int(ent.get("record_count")) or 0

            for cname, cidx in _entry_positions(ent).items():
                if cidx is None:
                    # The file carries no such field (written before the
                    # column was added): it holds no values for it.
                    continue
                # nulls
                null_count = _as_int(_at(ncounts, cidx))
                if null_count is not None:
                    stats[cname]["null_count"] += null_count

                # mins/maxs
                dmin = _decode_minmax(_at(mv, cidx))
                dmax = _decode_minmax(_at(xv, cidx))
                if dmin is not None:
                    stats[cname]["mins"].append(dmin)
                if dmax is not None:
                    stats[cname]["maxs"].append(dmax)

                # ARRAY element bounds and sketch
                element_min = _decode_minmax(_at(emv, cidx))
                element_max = _decode_minmax(_at(exv, cidx))
                if element_min is not None:
                    stats[cname]["element_mins"].append(element_min)
                if element_max is not None:
                    stats[cname]["element_maxs"].append(element_max)
                col_emk = _at(emks, cidx)
                if isinstance(col_emk, (int, float, bytes, bytearray, memoryview, str)):
                    col_emk = (col_emk,)
                elif col_emk is None:
                    col_emk = ()
                for h in col_emk:
                    hashed = _as_int(h)
                    if hashed is not None:
                        stats[cname]["element_hashes"].add(hashed)

                # min-k hashes (tolerant to scalar/list/tuple shapes)
                col_mk = _at(mks, cidx)
                if isinstance(col_mk, (int, float, bytes, bytearray, memoryview, str)):
                    col_mk = (col_mk,)
                elif col_mk is None:
                    col_mk = ()
                for h in col_mk:
                    hashed = _as_int(h)
                    if hashed is not None:
                        stats[cname]["hashes"].add(hashed)

                # histograms (tolerant to scalar/list/tuple)
                col_hist = _at(hists, cidx)
                if isinstance(col_hist, (int, float, str)):
                    col_hist = (col_hist,)
                elif col_hist is None:
                    col_hist = ()
                if col_hist and dmin is not None and dmax is not None and dmin != dmax:
                    # A string column reaches here with text min/max and has no
                    # numeric range to bucket; it keeps its mins/maxs and simply
                    # contributes no histogram.
                    with suppress(TypeError, ValueError):
                        stats[cname]["file_hist_infos"].append(
                            (float(dmin), float(dmax), list(col_hist))
                        )

                # uncompressed bytes for this column (sum across files)
                column_bytes = _as_int(_at(col_sizes, cidx))
                if column_bytes is not None:
                    stats[cname]["uncompressed_bytes"] += column_bytes

                # value lengths (text columns)
                if cname in length_columns:
                    _merge_file_lengths(stats[cname], minls, maxls, cidx, file_rows, null_count)
                    _merge_file_profile(stats[cname], profiles, cidx, file_rows, null_count)

        # Build results per column
        results: dict[str, dict] = {}
        for cname, cidx in col_to_idx.items():
            s = stats[cname]
            # Handle mixed types: separate strings from numbers
            mins_filtered = [v for v in s["mins"] if v is not None]
            maxs_filtered = [v for v in s["maxs"] if v is not None]

            # Group by type: strings vs numbers
            str_mins = [v for v in mins_filtered if isinstance(v, str)]
            num_mins = [v for v in mins_filtered if not isinstance(v, str)]
            str_maxs = [v for v in maxs_filtered if isinstance(v, str)]
            num_maxs = [v for v in maxs_filtered if not isinstance(v, str)]

            # Use whichever type has values (strings take precedence for text columns)
            global_min = None
            global_max = None
            if str_mins:
                global_min = min(str_mins)
            elif num_mins:
                global_min = min(num_mins)

            if str_maxs:
                global_max = max(str_maxs)
            elif num_maxs:
                global_max = max(num_maxs)

            # kmv approx
            cardinality, cardinality_is_exact = _kmv_cardinality(s["hashes"])

            # distribution via distogram
            distribution = None
            # A column with fewer distinct values than requested buckets doesn't have
            # enough real data to fill `bins` slots -- interpolating across `bins`
            # anyway manufactures empty/fractional buckets that don't correspond to
            # any actual value. Only shrink using an exact cardinality: an estimate
            # can undercount, and shrinking on it would truncate a wider distribution.
            effective_bins = bins
            if cardinality_is_exact and cardinality > 0:
                effective_bins = min(bins, cardinality)
            if (
                s["file_hist_infos"]
                and global_min is not None
                and global_max is not None
                and global_max > global_min
            ):
                distribution = _merged_distribution(
                    s["file_hist_infos"], global_min, global_max, effective_bins
                )

            element_cardinality, element_cardinality_is_exact = _kmv_cardinality(
                s["element_hashes"]
            )
            element_mins = [v for v in s["element_mins"] if v is not None]
            element_maxs = [v for v in s["element_maxs"] if v is not None]

            # Bounds are stored as ordinal KEYS; report the values they stand
            # for. See `_from_ordinal` - without this every non-integer column's
            # min/max was a number that was not the answer.
            column_type_name = column_types.get(cname)
            res = {
                "dataset": self.identifier,
                "description": getattr(self.metadata, "description", None),
                "row_count": total_rows,
                "column": cname,
                "min": _from_ordinal(global_min, column_type_name),
                "max": _from_ordinal(global_max, column_type_name),
                "null_count": s["null_count"],
                "uncompressed_bytes": s["uncompressed_bytes"],
                "cardinality": cardinality,
                "cardinality_is_exact": cardinality_is_exact,
                "distribution": distribution,
                # ARRAY only, 0/None elsewhere: statistics over the elements
                # pooled across every row's list, which is the only thing an
                # array column can be summarised or pruned by. The bounds are
                # the child's ORDINAL encoding, so they are a pruning key, not
                # a displayable value -- the same caveat every non-integer
                # column's min/max carries.
                "element_cardinality": element_cardinality,
                "element_cardinality_is_exact": element_cardinality_is_exact,
                "element_min": min(element_mins) if element_mins else None,
                "element_max": max(element_maxs) if element_maxs else None,
            }

            # A TEXT column's bounds cannot be published as values (see
            # `_from_ordinal`), but the ordinal still carries the leading bytes
            # of each, and a prefix is exactly what a display channel is for.
            #
            # This channel previously read `min_displays`/`max_displays`, which
            # nothing ever appended to - no manifest field carries a display
            # string - so `min_display`/`max_display` were unreachable and every
            # text column described itself with no bound at all. The accumulator
            # went with this change; the ordinal is the source now.
            # Shortest and longest value, in BYTES of the stored encoding (UTF-8
            # for text), not characters: a byte count is never smaller than
            # the character count, so it is a safe upper bound for anyone
            # sizing a display. Absent - never 0 - when any file holding a
            # value for this column carries no length for it.
            if cname in length_columns and s["lengths_known"] and s["max_length"] is not None:
                res["min_length"] = s["min_length"]
                res["max_length"] = s["max_length"]

            # What the column holds (catalog/content_types.py): a content
            # type, a list delimiter and the shares behind them. Absent when
            # any file holding a value has no readable profile.
            if cname in length_columns and s["content_known"]:
                res.update(content_types.classify(s["content"]))

            if _is_text_type(column_type_name):
                min_disp = _ordinal_text_prefix(global_min)
                max_disp = _ordinal_text_prefix(global_max)
                if min_disp is not None or max_disp is not None:
                    res["min_display"] = min_disp
                    res["max_display"] = max_disp

            results[cname] = res

        return results

    def commit_schema_only(
        self,
        schema_id: str,
        author: str,
        properties: dict | None = None,
        commit_message: str | None = None,
    ) -> Snapshot | None:
        """Publish an already-written schema as a new snapshot over the SAME files.

        For a change that alters the schema and nothing else (declaring an
        embedding column): readers resolve a dataset's columns from its current
        snapshot's ``schema_id``, so a schema the head snapshot does not name is
        invisible until the next write. This takes a snapshot that names it.

        The snapshot REUSES the parent's manifest path - no data file and no
        manifest is written. Sharing is safe: a manifest is reclaimed only when
        NO snapshot references it (``DatasetDeepClean.get_orphaned_manifests``).
        Its summary carries the parent's totals with nothing added or deleted.
        Files written under the old schema lack the new column; readers
        NULL-fill it.

        `properties`, when given, are merged onto the dataset's STORED properties
        by the SAME conditional document write that moves `current-snapshot-id`
        and `current-schema-id` (`_persist_metadata(set_properties=...)`), so a
        property another writer set since this dataset was loaded survives.

        Returns the new snapshot, or None when the dataset has no snapshot yet -
        then there is nothing to re-point, and the caller publishes the schema
        by pointer alone.

        Operation ``schema``, ``user_created=False``: it changes no rows, so it
        fires no triggers (`_after_commit` is not called) and leaves `sources`
        unchanged.
        """
        if author is None:
            raise ValueError("author must be provided when committing a schema change")
        prev = self.snapshot(None)
        if prev is None:
            return None

        snapshot_id = self._allocate_snapshot_id()
        parent_summary = dict(getattr(prev, "summary", None) or {})
        summary = {key: value for key, value in parent_summary.items() if key.startswith("total-")}
        summary.update(
            {
                "added-data-files": 0,
                "added-files-size": 0,
                "added-data-size": 0,
                "added-records": 0,
                "deleted-data-files": 0,
                "deleted-files-size": 0,
                "deleted-data-size": 0,
                "deleted-records": 0,
            }
        )

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=int(time.time() * 1000),
            author=author,
            sequence_number=self._next_sequence_number(),
            user_created=False,
            operation_type="schema",
            parent_snapshot_id=self.metadata.current_snapshot_id,
            manifest_list=prev.manifest_list,
            schema_id=schema_id,
            commit_message=commit_message or f"schema change by {author}",
            summary=summary,
        )

        # Reads nothing and changes no origin: an empty receipt, and the
        # standing source list stays as it is.
        self._stamp_provenance(snap, [], None, preserves_sources=True)
        self.metadata.current_schema_id = schema_id
        if properties:
            self.metadata.properties = {**(self.metadata.properties or {}), **properties}
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)

        self._publish(snap, set_properties=properties)
        return snap

    def refresh_manifest(self, agent: str, author: str | None = None) -> int:
        """Refresh manifest statistics and create a new snapshot.

        - `agent`: identifier for the agent performing the refresh (string)
        - `author`: optional author to record; if omitted uses current snapshot author

        This recalculates per-file statistics (min/max, record counts, sizes,
        null counts, histograms, char-class byte stats) for every file in the
        current manifest, writes a new manifest and creates a new snapshot
        with `user_created=False` and `operation_type='statistics-refresh'`.

        Returns the new `snapshot_id`.

        Raises `ManifestRefreshError` if the current manifest cannot be read,
        or if ANY file's statistics cannot be recomputed — naming every file
        that failed. No snapshot is committed in that case: a manifest mixing
        freshly-computed statistics with silently-retained stale ones is
        indistinguishable downstream from a fully-successful refresh, so this
        fails whole rather than committing a partial result.
        """
        from opteryx_catalog.exceptions import ManifestRefreshError

        prev = self.snapshot(None)
        if prev is None or not getattr(prev, "manifest_list", None):
            raise ValueError("No current manifest available to refresh")

        # Use same author/commit-timestamp as previous snapshot unless overridden
        use_author = author if author is not None else getattr(prev, "author", None)

        snapshot_id = self._allocate_snapshot_id()

        # Rebuild manifest entries by re-reading each data file
        entries = []
        try:
            # Read the manifest bytes UNCACHED, on purpose: this is a repair
            # path, and the write path seeds the manifest caches - so a cached
            # read can succeed for a manifest storage has lost, and the whole
            # point of refresh is to verify what storage actually holds.
            from .manifest import read_manifest_rows

            with self.io.new_input(prev.manifest_list).open() as f:
                prev_rows = read_manifest_rows(f.read())
        except Exception as exc:
            # An unreadable manifest previously degraded to `prev_rows = []`,
            # which then "refreshed" zero files and committed a snapshot that
            # looked successful while describing nothing.
            raise ManifestRefreshError(
                f"refresh_manifest: could not read the current manifest "
                f"{prev.manifest_list!r}; no snapshot was committed. Cause: {exc}"
            ) from exc

        total_files = 0
        total_size = 0
        total_data_size = 0
        total_records = 0
        failures: list = []

        for ent in prev_rows:
            if not isinstance(ent, dict):
                continue
            fp = ent.get("file_path")
            if not fp:
                continue
            try:
                inp = self.io.new_input(fp)
                with inp.open() as f:
                    data = f.read()
                # Full statistics including histograms and k-hashes
                file_size = len(data)
                manifest_entry = build_parquet_manifest_entry_from_bytes(
                    data, fp, file_size, field_id_by_name=self._field_id_by_name()
                )
                dent = manifest_entry.to_dict()
                # The rebuild reads the DATA file, which knows nothing about
                # merge-on-read deletes — dropping the delete columns here
                # would silently resurrect every deleted row of this file.
                # Carry them over from the entry being replaced.
                for key in ("delete_file_path", "deleted_record_count"):
                    if ent.get(key):
                        dent[key] = ent.get(key)
            except Exception as exc:  # noqa: BLE001 - collected, then raised below
                # Collect and keep going: a bad batch write or bucket issue
                # usually affects many files at once, and surfacing them one
                # per re-run would take N runs to discover N bad files. Nothing
                # is swallowed - `failures` is what decides whether this pass
                # commits at all.
                failures.append((fp, exc))
                continue

            entries.append(dent)
            total_files += 1
            total_size += int(dent.get("file_size_in_bytes") or 0)
            total_data_size += int(dent.get("uncompressed_size_in_bytes") or 0)
            total_records += int(dent.get("record_count") or 0)

        if failures:
            detail = "; ".join(f"{fp}: {exc}" for fp, exc in failures)
            raise ManifestRefreshError(
                f"refresh_manifest: failed to recompute statistics for "
                f"{len(failures)} of {len(prev_rows)} file(s); no snapshot was "
                f"committed. Failures: {detail}"
            )

        # write new manifest
        manifest_path = self.catalog.write_parquet_manifest(
            snapshot_id, entries, self.metadata.location
        )

        # Build summary
        summary = {
            "added-data-files": 0,
            "added-files-size": 0,
            "added-data-size": 0,
            "added-records": 0,
            "deleted-data-files": 0,
            "deleted-files-size": 0,
            "deleted-data-size": 0,
            "deleted-records": 0,
            "total-data-files": total_files,
            "total-files-size": total_size,
            "total-data-size": total_data_size,
            "total-records": total_records,
        }

        # sequence number
        next_seq = self._next_sequence_number()

        parent_id = self.metadata.current_snapshot_id

        # Agent committer metadata
        agent_meta = {
            "timestamp": int(time.time() * 1000),
            "action": "statistics-refresh",
            "agent": agent,
        }

        # A statistics refresh rewrites no data: an empty receipt, asserted
        # here, and no effect on `sources`.
        read_sources: list = []
        produced_by = None

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=getattr(prev, "timestamp_ms", snapshot_id),
            author=use_author,
            sequence_number=next_seq,
            user_created=False,
            operation_type="statistics-refresh",
            parent_snapshot_id=parent_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=getattr(prev, "commit_message", "statistics refresh"),
            summary=summary,
        )

        # attach agent metadata under summary
        if snap.summary is None:
            snap.summary = {}
        snap.summary["agent-committer"] = agent_meta

        # update in-memory metadata
        self._stamp_provenance(snap, read_sources, produced_by)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)

        # persist
        self._publish(snap)

        return snapshot_id

    def statistics_to_refresh(self) -> tuple[list[dict], list[dict]]:
        """(every current manifest entry, the entries missing a statistic today's
        builders write - see `_entry_lacks_statistics`). Reads the manifest
        uncached; reads no data file."""
        from .manifest import read_manifest_rows

        prev = self.snapshot(None)
        if prev is None or not getattr(prev, "manifest_list", None):
            return [], []
        with self.io.new_input(prev.manifest_list).open() as f:
            rows = read_manifest_rows(f.read())
        wanted = []
        schema = self.schema()
        for position, column in enumerate(schema.columns if schema is not None else ()):
            base = _type_base_name(getattr(column, "type", None))
            kind = (
                "profile"
                if base in _PROFILED_TYPE_NAMES
                else "sum"
                if base in _SUMMED_TYPE_NAMES
                else None
            )
            if kind is not None:
                wanted.append((getattr(column, "id", None), position, kind))
        return rows, [row for row in rows if _entry_lacks_statistics(row, wanted)]

    def refresh_stale_statistics(
        self,
        agent: str,
        workers: int = 8,
        processes: bool = False,
        progress=None,
        worker_io=None,
        max_inflight_bytes: int | None = None,
    ) -> int | None:
        """Recompute the statistics of every file whose manifest entry lacks one
        today's builders write (content profiles, exact sums), and commit them -
        ANALYZE for only the files that need it, read in parallel.

        `refresh_manifest` re-reads EVERY file, one at a time, and commits on the
        head it started from: on a large dataset that is hours, and any commit
        landing meanwhile throws all of it away. Here only stale files are read,
        `workers` at a time (memory: about `workers` data files at once), and
        `processes=True` reads them in a process pool instead of threads: the
        builder holds the GIL for most of a file (8 threads measured 1.7x one),
        so only processes use a large machine; each worker makes its own IO
        by calling `worker_io` (a no-argument factory; `type(self.io)` by default).
        `max_inflight_bytes` caps the data-file bytes being read at once (largest
        files first); without it, memory is about `workers` files. The commit is rebuilt on whatever the head is when the reads finish: the
        current manifest with each refreshed file's entry substituted, matched
        by path and size, so files added meanwhile keep theirs and files removed
        meanwhile stay removed. A lost pointer race re-commits; it never re-reads.

        The whole manifest is re-encoded, so this also leaves it in the current
        layout (`migrate_manifest_schema`). Returns the new snapshot id, or None
        when there was nothing to refresh and the layout was already current.

        Raises ManifestRefreshError, committing nothing, if any stale file cannot
        be read; RuntimeError if this process cannot compute content profiles
        (no tyran) while a string column needs them.
        """
        from concurrent.futures import FIRST_COMPLETED
        from concurrent.futures import ProcessPoolExecutor
        from concurrent.futures import ThreadPoolExecutor
        from concurrent.futures import wait

        from opteryx_catalog.exceptions import ManifestRefreshError

        _, stale = self.statistics_to_refresh()
        if not stale:
            return self.migrate_manifest_schema(agent=agent)
        if content_types.profile_config() is None:
            raise RuntimeError(
                f"{self.identifier}: this process has no tyran pattern set, so a "
                "refresh would compute no content profiles; run it where tyran and "
                "a draken with pattern_profile are installed"
            )

        field_id_by_name = self._field_id_by_name()

        refreshed: dict[str, dict] = {}
        failures: list = []
        if processes:
            import multiprocessing

            # Never fork: the parent holds Firestore/GCS client threads, and a
            # forked child inherits their locks mid-use. forkserver where the
            # platform has it (Linux), else spawn.
            methods = multiprocessing.get_all_start_methods()
            context = multiprocessing.get_context(
                "forkserver" if "forkserver" in methods else "spawn"
            )
            pool = ProcessPoolExecutor(max_workers=max(1, int(workers)), mp_context=context)
            io_class = worker_io or type(self.io)

            def _submit(e):
                return pool.submit(
                    _fresh_entry_for_file, io_class, e["file_path"], field_id_by_name
                )
        else:
            pool = ThreadPoolExecutor(max_workers=max(1, int(workers)))

            def _submit(e):
                return pool.submit(_fresh_entry_from_io, self.io, e["file_path"], field_id_by_name)

        # Memory follows the files being read, not the worker count: a reader
        # holds its whole file and decodes it, so sixteen 3 GB TPC-H files at
        # once is far past a 64 GB machine. Admit files while the bytes in
        # flight stay under the budget (always at least one, so a file bigger
        # than the budget still runs - alone).
        budget = int(max_inflight_bytes) if max_inflight_bytes else None
        queue = sorted(stale, key=lambda e: -int(e.get("file_size_in_bytes") or 0))
        in_flight: dict = {}
        inflight_bytes = 0
        done_count = 0
        with pool:
            while queue or in_flight:
                while queue and len(in_flight) < max(1, int(workers)):
                    size = int(queue[0].get("file_size_in_bytes") or 0)
                    if budget is not None and in_flight and inflight_bytes + size > budget:
                        break
                    entry = queue.pop(0)
                    in_flight[_submit(entry)] = (entry, size)
                    inflight_bytes += size
                finished, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                for future in finished:
                    entry, size = in_flight.pop(future)
                    inflight_bytes -= size
                    done_count += 1
                    try:
                        refreshed[entry["file_path"]] = future.result()
                    except Exception as exc:  # noqa: BLE001 - collected, then raised below
                        failures.append((entry["file_path"], exc))
                    if progress is not None:
                        progress(done_count, len(stale))
        if failures:
            detail = "; ".join(f"{path}: {exc}" for path, exc in failures[:20])
            raise ManifestRefreshError(
                f"refresh_stale_statistics: {len(failures)} of {len(stale)} file(s) "
                f"could not be read; nothing was committed. {detail}"
            )
        return self._commit_refreshed_statistics(refreshed, agent)

    def _commit_refreshed_statistics(self, refreshed: dict[str, dict], agent: str) -> int | None:
        """Commit `refreshed` (path -> fresh entry) onto the CURRENT head,
        re-reading the head after every lost race. None when no refreshed file
        is in the head any more."""
        from .manifest import read_manifest_rows

        dataset = self
        for attempt in range(1, ADD_FILES_COMMIT_ATTEMPTS + 3):
            if attempt > 1:
                dataset = self.catalog.load_dataset(self.identifier)
            head = dataset.snapshot(None)
            with dataset.io.new_input(head.manifest_list).open() as f:
                rows = read_manifest_rows(f.read())
            entries, replaced = [], 0
            for row in rows:
                fresh = refreshed.get(row.get("file_path"))
                if fresh is not None and int(fresh.get("file_size_in_bytes") or 0) == int(
                    row.get("file_size_in_bytes") or 0
                ):
                    fresh = dict(fresh)
                    fresh["delete_file_path"] = row.get("delete_file_path")
                    fresh["deleted_record_count"] = row.get("deleted_record_count") or 0
                    entries.append(fresh)
                    replaced += 1
                else:
                    entries.append(row)
            if not replaced:
                return None

            snapshot_id = dataset._allocate_snapshot_id()
            manifest_path = dataset.catalog.write_manifest_bytes(
                snapshot_id, encode_parquet_manifest(entries), dataset.metadata.location
            )
            summary = {
                "added-data-files": 0,
                "added-files-size": 0,
                "added-data-size": 0,
                "added-records": 0,
                "deleted-data-files": 0,
                "deleted-files-size": 0,
                "deleted-data-size": 0,
                "deleted-records": 0,
                **dataset._totals_from_entries(entries),
                "agent-committer": {
                    "timestamp": int(time.time() * 1000),
                    "action": "statistics-refresh",
                    "agent": agent,
                    "refreshed-files": replaced,
                },
            }
            snap = Snapshot(
                snapshot_id=snapshot_id,
                timestamp_ms=getattr(head, "timestamp_ms", snapshot_id),
                author=getattr(head, "author", None),
                sequence_number=dataset._next_sequence_number(),
                user_created=False,
                operation_type="statistics-refresh",
                parent_snapshot_id=dataset.metadata.current_snapshot_id,
                manifest_list=manifest_path,
                schema_id=dataset.metadata.current_schema_id,
                commit_message=f"statistics refreshed for {replaced} file(s)",
                summary=summary,
            )
            dataset._stamp_provenance(snap, [], None)
            dataset.metadata.snapshots.append(snap)
            dataset._advance_current_snapshot(snapshot_id)
            try:
                dataset._publish(snap)
            except SnapshotRaceError:
                logger.info("%s: statistics refresh lost a race; re-committing", self.identifier)
                continue
            if dataset is not self:
                self._metadata = dataset.metadata
            return snapshot_id
        raise SnapshotRaceError(
            f"{self.identifier}: the statistics refresh lost every race; nothing was committed"
        )

    def migrate_manifest_schema(self, agent: str) -> int | None:
        """Re-encode the current manifest in today's manifest layout, over the
        SAME files, as a new snapshot. Returns its id, or None when the manifest
        is already current (or the dataset has none).

        When the encoder's column set changes, the next commit to a dataset can
        no longer append to its manifest and decodes and re-encodes it whole
        (`add_files`). For a very large manifest that is gigabytes of memory in
        whichever service happens to commit next. This does that re-encode once,
        on purpose, somewhere sized for it (scripts/migrate_manifest_schema.py).

        No data file is read and no statistic is recomputed: every row is
        carried as stored, columns the old layout lacked become "not computed".
        The rows are checked before anything is written - same files, same
        order, and the result in the current layout.

        Operation ``statistics-refresh``, ``user_created=False``: it changes no
        rows, so it fires no triggers, and it is rebase-safe for a concurrent
        append. A concurrent commit that moves the pointer first makes this one
        raise SnapshotRaceError and write no snapshot; reload and call again.
        """
        from .manifest import encode_parquet_manifest
        from .manifest import manifest_file_paths
        from .manifest import manifest_needs_migration
        from .manifest import read_manifest_rows

        prev = self.snapshot(None)
        if prev is None or not getattr(prev, "manifest_list", None):
            return None
        # Uncached, like refresh_manifest: this is what storage holds.
        with self.io.new_input(prev.manifest_list).open() as f:
            data = f.read()
        if not manifest_needs_migration(data):
            return None

        rows = read_manifest_rows(data)
        paths = manifest_file_paths(data)
        del data
        migrated = encode_parquet_manifest(rows)
        if manifest_file_paths(migrated) != paths:
            raise ValueError(
                f"{self.identifier}: the re-encoded manifest does not hold the same "
                "files in the same order; nothing was written"
            )
        if manifest_needs_migration(migrated):
            raise ValueError(
                f"{self.identifier}: the re-encoded manifest is still not in the "
                "current layout; nothing was written"
            )
        del rows

        snapshot_id = self._allocate_snapshot_id()
        manifest_path = self.catalog.write_manifest_bytes(
            snapshot_id, migrated, self.metadata.location
        )
        del migrated

        parent_summary = dict(getattr(prev, "summary", None) or {})
        summary = {key: value for key, value in parent_summary.items() if key.startswith("total-")}
        summary.update(
            {
                "added-data-files": 0,
                "added-files-size": 0,
                "added-data-size": 0,
                "added-records": 0,
                "deleted-data-files": 0,
                "deleted-files-size": 0,
                "deleted-data-size": 0,
                "deleted-records": 0,
                "agent-committer": {
                    "timestamp": int(time.time() * 1000),
                    "action": "manifest-schema-migration",
                    "agent": agent,
                },
            }
        )
        snap = Snapshot(
            snapshot_id=snapshot_id,
            # The same instant as the parent, as refresh_manifest does: the
            # data did not change, so time travel to any moment answers as before.
            timestamp_ms=getattr(prev, "timestamp_ms", snapshot_id),
            author=getattr(prev, "author", None),
            sequence_number=self._next_sequence_number(),
            user_created=False,
            operation_type="statistics-refresh",
            parent_snapshot_id=self.metadata.current_snapshot_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message="manifest re-encoded in the current manifest layout",
            summary=summary,
        )
        self._stamp_provenance(snap, [], None)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)
        self._publish(snap)
        return snapshot_id

    def truncate(
        self,
        author: str | None = None,
        commit_message: str | None = None,
        commit_truncation: bool = False,
    ) -> None:
        """Delete all data files and manifests for this dataset.

        This attempts to delete every data file referenced by existing
        Parquet manifests and then delete the manifest files themselves.
        Finally it clears the in-memory snapshot list and persists the
        empty snapshot set via the attached `catalog` (if available).

        `commit_truncation` defaults to `False`, which preserves this
        method's existing behavior: the new snapshot is saved via
        `save_snapshot`, but the dataset document's `current-snapshot-id`
        pointer is NOT updated via `save_dataset_metadata`, so a fresh
        `load_dataset()` will still return the pre-truncate snapshot.
        This default is kept for backward compatibility with callers that
        rely on the current semantics (e.g. performing further in-memory
        mutations before a single final metadata save). Pass
        `commit_truncation=True` to also persist the updated dataset
        metadata immediately, so the truncation is visible to a subsequent
        `load_dataset()` call.
        """
        from .manifest import read_manifest_rows

        io = self.io
        # Collect files referenced by existing manifests but do NOT delete
        # them from storage. Instead we will write a new empty manifest and
        # create a truncate snapshot that records these files as deleted.
        snaps = list(self.metadata.snapshots)
        removed_files = []
        removed_total_size = 0
        removed_data_size = 0

        for snap in snaps:
            manifest_path = getattr(snap, "manifest_list", None)
            if not manifest_path:
                continue

            # Read manifest via FileIO if available
            rows = []
            try:
                inp = io.new_input(manifest_path)
                with inp.open() as f:
                    data = f.read()
                rows = read_manifest_rows(data)
            except Exception as exc:  # noqa: BLE001 - historical manifest, reporting only
                # This walks EVERY snapshot to tally what the truncate is
                # removing, and old snapshots legitimately outlive their
                # manifests once expiration has purged them - so one that will
                # not read cannot fail the truncate. It does undercount the
                # "deleted-*" figures in the resulting summary, which is worth
                # a line in the log rather than silence.
                logger.warning(
                    "Manifest %s of %s unreadable (%s); its files are missing from the "
                    "truncate summary",
                    manifest_path,
                    self.identifier,
                    exc,
                )
                rows = []

            for r in rows:
                fp = None
                fsize = 0
                data_size = 0
                if isinstance(r, dict):
                    fp = r.get("file_path")
                    fsize = int(r.get("file_size_in_bytes") or 0)
                    data_size = int(r.get("uncompressed_size_in_bytes") or 0)
                    if not fp and "data_file" in r and isinstance(r["data_file"], dict):
                        fp = r["data_file"].get("file_path") or r["data_file"].get("path")
                        fsize = int(r["data_file"].get("file_size_in_bytes") or 0)
                        data_size = int(r["data_file"].get("uncompressed_size_in_bytes") or 0)

                if fp:
                    removed_files.append(fp)
                    removed_total_size += fsize
                    removed_data_size += data_size

        # Create a new empty Parquet manifest (entries=[]) to represent the
        # truncated dataset for the new snapshot. Do not delete objects.
        snapshot_id = self._allocate_snapshot_id()

        # Do NOT write an empty Parquet manifest when there are no entries.
        # Per policy, create the snapshot without a manifest so older
        # snapshots remain readable and we avoid creating empty manifest files.
        manifest_path = None

        # Build summary reflecting deleted files (tracked, not removed)
        deleted_count = len(removed_files)
        deleted_size = removed_total_size

        summary = {
            "added-data-files": 0,
            "added-files-size": 0,
            "added-data-size": 0,
            "added-records": 0,
            "deleted-data-files": deleted_count,
            "deleted-files-size": deleted_size,
            "deleted-data-size": removed_data_size,
            "deleted-records": 0,
            "total-data-files": 0,
            "total-files-size": 0,
            "total-data-size": 0,
            "total-records": 0,
        }

        # Sequence number
        next_seq = self._next_sequence_number()

        if author is None:
            raise ValueError(
                "truncate() must be called with an explicit author; use truncate(author=...) in caller"
            )
        # update metadata author/timestamp for this truncate
        self.metadata.author = author
        self.metadata.timestamp_ms = snapshot_id
        # default commit message
        if commit_message is None:
            commit_message = f"commit by {author}"

        parent_id = self.metadata.current_snapshot_id

        # A truncate reads nothing and leaves nothing: an empty receipt, and
        # the source list is cleared (PROVENANCE_DESIGN.md S2.2).
        read_sources: list = []
        produced_by = None

        snap = Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author=author,
            sequence_number=next_seq,
            user_created=True,
            operation_type="truncate",
            parent_snapshot_id=parent_id,
            manifest_list=manifest_path,
            schema_id=self.metadata.current_schema_id,
            commit_message=commit_message,
            summary=summary,
        )

        # Append new snapshot and update current snapshot id
        self._stamp_provenance(snap, read_sources, produced_by)
        self.metadata.snapshots.append(snap)
        self._advance_current_snapshot(snapshot_id)

        if commit_truncation:
            # Conditional like every other commit. A truncate's manifest does not depend on
            # its parent, but its ancestry does: an unconditional write dropped whatever
            # landed after the truncate read the head out of the dataset's history.
            self._publish(snap)
        elif self.catalog and hasattr(self.catalog, "save_snapshot"):
            self.catalog.save_snapshot(self.identifier, snap)

        self._emit_audit(
            "truncate",
            author=author,
            snapshot_id=snapshot_id,
            files_removed=deleted_count,
            bytes_removed=removed_total_size,
        )

        # An uncommitted truncation moved no version pointer - nothing for a
        # trigger to react to yet.
        if commit_truncation:
            self._after_commit(author, snap)
