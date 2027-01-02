"""Stub dataset projections: making a bound workspace's tables *listable*.

A workspace bound to an external catalog (see `binding.py`) has a shell
`$properties` document and no dataset documents at all - its tables live in
someone else's Iceberg catalog. The engine reaches them fine, and permissions
never enumerate anything, but LISTING is a Firestore collection-group query
over dataset docs (`odata.opteryx`'s service document), so those tables are
invisible to every catalogue-browsing surface.

This module closes that gap the way docs/design/WORKSPACE_CATALOG_RESOLUTION.md section 5
settled it: project the external catalog's listing into Firestore as *stub*
dataset documents. Each carries

    workspace / collection / name / external-catalog: true

plus, when the caller collected them, an inline `schema`, a `statistics`
block, and the structural facts a foreign catalog's own metadata already
knows: `timestamp-ms` (last modified), `description`, `sort-orders` and
`partition-columns`. The last two are spelled the way odata already reads them, so an external
table reports its last-modified time and its `ordered`/`orderBy` with no
special case anywhere and no extra read. The `external-catalog` marker is what keeps everything snapshot-hungry
(compaction, the dropped sweep, `DatasetInfo` sort-order resolution) from
mistaking a stub for a real dataset, and it is also this module's delete
guard: reconciliation only ever removes documents that carry it, so a stub
projection can never eat a real dataset document that happens to share a name.

**Names were the original scope; the rest was added deliberately, and the
line is drawn at what the catalog gives away.** A name-only projection costs
one `list_tables` per namespace. Everything above costs one table load per
TABLE - and a load hands back a metadata document that already contains the
schema, the row/file/size/delete counts, the last-updated time, the sort order
and the partition spec. Taking those is free.

What is deliberately NOT taken is per-column min/max, null counts and column
sizes. Those live in the manifests, a further read per table that scales with
the table's file COUNT rather than its size, and nothing in the product reads
them. A cost with no reader is not worth charging a customer's catalog for on
every refresh.

Schema earned its place because odata's `$metadata` emits no EntityType for a
dataset with no resolvable columns: a name-only stub appeared in the service
document and vanished from `$metadata` - visible to a browser, invisible to
Excel and Power BI. The counts earned theirs because a listing with no row
counts cannot answer the first question anyone asks of a table they have just
found.

Everything beyond the four identity fields is OPTIONAL and independently
degradable. A caller that could not load one table still projects its name;
a caller that could not read one table's manifests still projects its schema.
A stub with no schema is exactly the original name-only stub, and still
correct - just invisible to `$metadata`, as it always was.

Nothing here is authoritative. The external catalog remains the source of
truth for reads: a query resolves the live schema through the engine's own
connector and never consults these documents. What is stored here is a
point-in-time projection for LISTING, and its age is the binding block's
`listing-synced-at-ms` - which is why the per-document statistics carry no
timestamp of their own. One freshness stamp, one meaning.

Staleness is a listing-only concern - queries and permissions consult the
external catalog, never these stubs. Two things keep them current. A table
Opteryx itself writes has its one stub rewritten as the write lands
(`list_table`), from metadata the writer already holds, so that costs the
customer's catalog nothing. Changes made by anything else are only found by
re-listing every namespace, which is COST-IMPACTING, so that is never
scheduled and never auto-triggered: it runs when a person asks for it, through
control.opteryx's `POST /v1/workspaces/{name}/catalog/sync`. Code that notices
a stale-looking listing may RECOMMEND a refresh; it must not call one.

Producing the listing is the caller's job - this module knows nothing about
Iceberg, credentials or namespaces. It takes `[(collection, name), ...]` or
`[(collection, name, detail), ...]` and reconciles.

The freshness stamp lives on the binding block, not here as a separate
document: `catalog.listing-synced-at-ms` and `catalog.listing-count` are
written by the same call that reconciles, and surfaced by control.opteryx's
`GET /v1/workspaces/{name}/catalog`. Without them a UI cannot say when the
list was last refreshed, and a refresh button with no "last refreshed" beside
it is a button people press repeatedly to find out whether they needed to -
which is exactly the cost this design is trying not to incur.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from typing import NamedTuple

from opteryx_catalog.exceptions import InvalidCatalogBinding
from opteryx_catalog.exceptions import WorkspaceNotFound

PROPERTIES_DOC = "$properties"
DATASETS_SUBCOLLECTION = "datasets"

# The field that marks a document as a projection rather than a dataset this
# catalog owns. Everything in this module keys off it.
STUB_MARKER = "external-catalog"

# The two optional blocks. `schema` is spelled INLINE rather than as a
# `schemas` subcollection with a `current-schema-id` pointer, which is how the
# native path stores it, for two reasons: a stub has no schema HISTORY to keep
# (the external catalog owns evolution, and a projection of one version is all
# there is), and odata's `$metadata` reads an inline schema straight off the
# document it already fetched while a schema id costs it a second read per
# dataset. The stored column spelling is the native one either way, so
# `_stored_type_display` renders a stub's column exactly as it renders a real
# one.
SCHEMA_FIELD = "schema"
STATISTICS_FIELD = "statistics"

# What a caller's `detail` may carry, and the document field each lands in:
# python_key -> stored kebab-case field. Explicit rather than a passthrough of
# whatever the caller hands over, because these documents are read by services
# that key off exact field names - odata's `$metadata` reads `timestamp-ms` for
# last-modified and its service document reads `sort-orders` for `ordered` /
# `orderBy`. A typo in a caller would otherwise be a field silently ignored by
# every reader, which is indistinguishable from "the catalog did not say".
PROJECTED_FIELDS = {
    "schema": SCHEMA_FIELD,
    "statistics": STATISTICS_FIELD,
    "timestamp_ms": "timestamp-ms",
    "sort_orders": "sort-orders",
    "partition_columns": "partition-columns",
    "description": "description",
    # Where this dataset's statistics manifest is, spelled the way a SNAPSHOT
    # spells it, because it is the same thing in the same format read by the
    # same code - `Dataset.describe` resolves a snapshot's `manifest_list` and
    # falls back to this when there is no snapshot to resolve.
    #
    # A stub has no snapshots: nothing commits to it, so there is no version
    # history for a pointer to hang off. Without this field a projected
    # dataset's per-column statistics were unreachable to everything except the
    # engine's own connector, which computes the path itself - so OData's
    # `Custom.Statistics.*` annotations and the Studio came back empty for a
    # dataset whose statistics had in fact been collected and written.
    "manifest_list": "manifest-list",
}

# A detail key meaning "I listed this table but could not look inside it this
# time - keep whatever detail is already stored." It exists because the
# alternative is worse in the case that actually happens: one table failing to
# load during an otherwise good refresh would erase a schema that is almost
# certainly still correct, and a dataset with no columns is dropped from
# odata's `$metadata` entirely. A schema we could not RE-read is stale at
# worst; a schema we deleted is a table that vanished from Excel because of a
# transient error. Retention is explicit rather than the default for absent
# detail, so a name-only projection stays exactly what it always was.
RETAIN_DETAIL = "retain-detail"


class StubSyncResult(NamedTuple):
    """What one reconciliation did.

    `added`/`removed` are the pair the plan specifies; `total` and
    `synced_at_ms` come along because they are what was WRITTEN to the binding
    block, and the endpoint reports the same numbers the document now holds
    rather than recomputing them and risking a quiet disagreement.

    `updated` counts stubs that were already listed but whose projected
    content changed - a column added externally, a row count moved. It exists
    because carrying schema and statistics means a re-sync of an unchanged
    NAME list is no longer necessarily a no-op, and a caller that reported
    only added/removed would describe such a run as "nothing happened" while
    it rewrote half the workspace.
    """

    added: int
    removed: int
    updated: int
    total: int
    synced_at_ms: int


def _properties_ref(firestore_client, workspace: str):
    return firestore_client.collection(workspace).document(PROPERTIES_DOC)


def _normalize(listing: Iterable[tuple]) -> dict:
    """`[(collection, name[, detail]), ...]` -> `{(collection, name): detail}`.

    Both segments become Firestore document ids, so an empty or slash-bearing
    one is rejected here rather than at the write, where the failure would be
    a Firestore error naming neither the workspace nor the offending table.
    A dot in `name` is fine and expected - a nested external namespace
    `a.b.table` maps onto collection `a`, dataset `b.table`, matching the
    left-anchored split the rest of the catalog uses for qualified names. A
    dot in `collection` is not, for that same reason.

    `detail` is optional and may carry `schema` and/or `statistics`; a
    two-element entry is the original name-only projection and stays exactly
    that. A later duplicate of the same (collection, name) wins, so a caller
    that lists a table twice - once with detail, once without - does not get a
    result that depends on set iteration order.
    """
    normalized: dict = {}
    for entry in listing:
        if isinstance(entry, (str, bytes)) or not isinstance(entry, (tuple, list)):
            # ValueError, not TypeError, on purpose: every rejection this
            # function makes is "your listing is malformed", one thing the
            # caller handles one way (control.opteryx answers 409), and
            # splitting it by whether the defect is shape or type would make
            # that caller catch both to say the same sentence.
            raise ValueError(  # noqa: TRY004
                f"stub listing entries must be (collection, name[, detail]) tuples, got {entry!r}"
            )
        if len(entry) == 2:
            collection, name = entry
            detail = None
        elif len(entry) == 3:
            collection, name, detail = entry
        else:
            raise ValueError(
                f"stub listing entries must be (collection, name[, detail]) tuples, got {entry!r}"
            )
        collection = str(collection).strip()
        name = str(name).strip()
        for segment, label in ((collection, "collection"), (name, "name")):
            if not segment or "/" in segment or segment.startswith("$"):
                raise ValueError(
                    f"stub listing carries an unusable {label} {segment!r} for entry {entry!r}"
                )
        if "." in collection:
            raise ValueError(
                f"stub listing collection {collection!r} contains a dot - qualified names "
                "are split left-anchored, so a dotted collection would be ambiguous"
            )
        if detail is not None and not isinstance(detail, dict):
            raise ValueError(
                f"stub listing detail for {collection}.{name} must be a dict, got "
                f"{type(detail).__name__}"
            )
        normalized[(collection, name)] = detail or {}
    return normalized


def firestore_safe(value):
    """One projected statistic, in a spelling Firestore will actually store.

    Everything here is derived from a foreign catalog's own metadata, and a
    catalog is free to hand back types Firestore will not store - `Decimal`,
    `date`, `UUID`, an enum, a transform object. Left alone they fail the
    write, which would lose an entire table's projection over one stray value.
    This is a boundary guard rather than a hot path: the fields projected today
    are numbers, strings and lists.

    `Decimal` becomes a STRING rather than a float, deliberately: these are
    bounds on a decimal column, and rendering `0.1` as 0.1000000000000000055
    would make the stored bound disagree with the data it describes. A reader
    wanting arithmetic can parse it back exactly; a reader wanting a float
    could not have recovered the digits.

    `datetime` passes through untouched (Firestore stores it natively), while
    a bare `date` - which Firestore does not accept - becomes its ISO form.
    Anything else unrecognised is rendered with `str()` rather than dropped:
    "we could not type this bound" is more useful to a reader than a silently
    absent one.
    """
    import datetime
    import decimal
    import uuid

    if value is None or isinstance(value, (bool, int, float, str, bytes)):
        return value
    if isinstance(value, datetime.datetime):
        return value
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (list, tuple, set)):
        return [firestore_safe(item) for item in value]
    if isinstance(value, dict):
        return {str(key): firestore_safe(item) for key, item in value.items()}
    return str(value)


def _stub_document(
    workspace: str, collection: str, name: str, detail: dict, stored: dict | None = None
) -> dict:
    """The document one listed table projects to.

    The four identity fields are always present; `schema` and `statistics`
    appear only when the caller collected them. An absent block is written as
    an ABSENT KEY rather than an explicit null - "we did not collect this" and
    "this table has no columns" are different statements, and a null would
    make every reader distinguish them by hand.

    With `RETAIN_DETAIL` set, the blocks are carried over from `stored`
    instead: the caller listed the table but could not look inside it, and
    what is already on file is better than nothing. Retaining from a document
    that has nothing to retain is simply a name-only stub.
    """
    document = {
        "workspace": workspace,
        "collection": collection,
        "name": name,
        STUB_MARKER: True,
    }
    if detail.get(RETAIN_DETAIL):
        for field in PROJECTED_FIELDS.values():
            carried = (stored or {}).get(field)
            if carried is not None:
                document[field] = carried
        return document

    unknown = sorted(set(detail) - set(PROJECTED_FIELDS) - {RETAIN_DETAIL})
    if unknown:
        raise ValueError(
            f"stub detail for {collection}.{name} carries unknown key(s) {unknown} - "
            f"projected fields are {sorted(PROJECTED_FIELDS)}"
        )

    for key, field in PROJECTED_FIELDS.items():
        value = detail.get(key)
        if value:
            document[field] = firestore_safe(value)
    return document


def _existing_datasets(firestore_client, workspace: str) -> dict:
    """Every dataset document in the workspace -> its stored document.

    The stored document comes back so an unchanged stub can be recognised
    WITHOUT writing it - now that a stub carries schema and statistics,
    "already listed" is no longer the same question as "already correct", and
    blind re-writing would turn every refresh into one write per table forever.

    An externally-bound workspace cannot domicile datasets of this catalog's
    own: every relation-scoped write against one is routed at its bound
    metastore, which refuses. So every document here is a stub, and one that
    is not means that routing has been breached somewhere upstream. That is
    raised, not handled: this function's next act would be to overwrite or
    delete the document, and doing either to a real dataset loses data. There
    is no safe way to carry on, and carrying on quietly is how it would go
    unnoticed.
    """
    found = {}
    workspace_ref = firestore_client.collection(workspace)
    for collection_doc in workspace_ref.list_documents():
        if collection_doc.id.startswith("$"):
            continue
        for snapshot in collection_doc.collection(DATASETS_SUBCOLLECTION).stream():
            data = snapshot.to_dict() or {}
            if not data.get(STUB_MARKER):
                raise InvalidCatalogBinding(
                    f"workspace {workspace!r} is externally bound but "
                    f"{collection_doc.id}.{snapshot.id} is a dataset this catalog "
                    "owns, which a bound workspace cannot hold - refusing to "
                    "project stubs over it"
                )
            found[(collection_doc.id, snapshot.id)] = data
    return found


def sync_stub_datasets(
    firestore_client,
    workspace: str,
    listing: Iterable[tuple],
) -> StubSyncResult:
    """Reconcile `workspace`'s stub documents to `listing`; stamp the binding.

    `listing` is `[(collection, name), ...]` as read from the external
    catalog, or `[(collection, name, detail), ...]` where `detail` may carry
    `schema` (a list of stored-spelling column dicts) and `statistics`. The
    two forms mix freely in one call, which is what lets a caller project a
    table it could list but could not load. Returns what changed.

    Reconciliation, in one pass:

    - listed and absent              -> a stub is written
    - listed, a stub, unchanged      -> left alone (no write, no churn)
    - listed, a stub, now different  -> rewritten, counted as `updated`
    - a stub no longer listed        -> deleted

    Every dataset document in a bound workspace is a stub - see
    `_existing_datasets`, which refuses outright if it finds one that is not.

    Raises `WorkspaceNotFound` if the workspace has no `$properties` document
    and `InvalidCatalogBinding` if it has one with no `catalog` block: a stub
    projection is only meaningful for a workspace whose datasets live
    somewhere else, and writing stubs into a native workspace would put
    unqueryable names into its listing.

    Plain writes rather than a batch, matching the rest of this library, and
    the steady state is zero writes - only the difference costs anything.
    """
    desired = _normalize(listing)

    reference = _properties_ref(firestore_client, workspace)
    snapshot = reference.get()
    if not snapshot.exists:
        raise WorkspaceNotFound(f"Workspace does not exist: {workspace}")
    if not (snapshot.to_dict() or {}).get("catalog"):
        raise InvalidCatalogBinding(
            f"workspace {workspace!r} has no catalog binding - its datasets are already "
            "listed from this catalog, so there is nothing to project"
        )

    existing = _existing_datasets(firestore_client, workspace)
    workspace_ref = firestore_client.collection(workspace)

    added = 0
    updated = 0
    for key in sorted(desired):
        collection, name = key
        stored = existing.get(key)
        document = _stub_document(workspace, collection, name, desired[key], stored)
        if key in existing:
            if stored == document:
                continue  # already exactly this - no write, no churn
            updated += 1
        else:
            added += 1
        workspace_ref.document(collection).collection(DATASETS_SUBCOLLECTION).document(name).set(
            document
        )

    removed = 0
    for key in sorted(set(existing) - set(desired)):
        collection, name = key
        workspace_ref.document(collection).collection(DATASETS_SUBCOLLECTION).document(
            name
        ).delete()
        removed += 1

    synced_at_ms = int(time.time() * 1000)
    total = len(desired)
    # Targeted field paths rather than rewriting the whole `catalog` map: the
    # stamp must not clobber a binding write that landed between the read
    # above and this update. The names are kebab-case, so they are escaped
    # through FieldPath rather than spelled as a dotted string.
    from google.cloud.firestore_v1.field_path import FieldPath

    reference.update(
        {
            FieldPath("catalog", "listing-synced-at-ms").to_api_repr(): synced_at_ms,
            FieldPath("catalog", "listing-count").to_api_repr(): total,
        }
    )

    return StubSyncResult(
        added=added,
        removed=removed,
        updated=updated,
        total=total,
        synced_at_ms=synced_at_ms,
    )


# ── one table, as Opteryx writes it ───────────────────────────────────────────

# Iceberg's snapshot-summary key -> the statistic it is stored as.
_SUMMARY_STATISTICS = {
    "total-records": "row-count",
    "total-data-files": "data-file-count",
    "total-files-size": "total-file-size-bytes",
    "total-delete-files": "delete-file-count",
    "total-position-deletes": "position-delete-count",
    "total-equality-deletes": "equality-delete-count",
}


def table_detail(dataset) -> dict:
    """The `detail` of a loaded external table, all of it from the metadata document that
    loading or committing already fetched: no manifest or data file is read.

    Iceberg's `total-records` counts the rows of the table's data files, those its delete
    files have since removed included, so they are taken off."""
    metadata = dataset.metadata
    snapshot = metadata.current_snapshot()
    summary = {} if snapshot is None else dict(snapshot.summary or {})
    try:
        columns = dataset.schema().columns
    except Exception:  # noqa: BLE001 - a type with no spelling here; the table still lists
        columns = []
    statistics = {
        stored: int(summary[key])
        for key, stored in _SUMMARY_STATISTICS.items()
        if str(summary.get(key, "")).isdigit()
    }
    if "row-count" in statistics:
        statistics["row-count"] -= statistics.get("position-delete-count", 0)
    return {
        "schema": [_stored_column(column, at) for at, column in enumerate(columns, start=1)],
        "statistics": statistics,
        "timestamp_ms": metadata.last_updated_ms,
        "sort_orders": _sort_orders(metadata, columns),
        "partition_columns": _partition_columns(metadata),
        "description": getattr(metadata, "description", None),
    }


def _stored_column(column, position: int) -> dict:
    entry = {
        "id": getattr(column, "id", None) or position,
        "name": column.name,
        "type": column.type,
        "nullable": bool(getattr(column, "nullable", True)),
    }
    for attribute in ("element_type", "precision", "scale"):
        value = getattr(column, attribute, None)
        if value is not None:
            entry[attribute.replace("_", "-")] = value
    return entry


def _current(entries, current_id, attribute: str):
    """The entry a `default-*-id` names, or the first."""
    entries = list(entries or [])
    named = [entry for entry in entries if getattr(entry, attribute, None) == current_id]
    return next(iter(named or entries), None)


def _sort_orders(metadata, columns) -> list:
    """The sort order with its columns NAMED: a stub has no schema document to look an id
    up in. Empty for a table with no order."""
    order = _current(metadata.sort_orders, metadata.default_sort_order_id, "order_id")
    names = {getattr(column, "id", None): column.name for column in columns}
    fields = []
    for field in getattr(order, "fields", None) or []:
        direction = getattr(field.direction, "value", field.direction)
        entry = {"source-id": field.source_id, "direction": str(direction or "asc").lower()}
        if names.get(field.source_id):
            entry["name"] = names[field.source_id]
        if getattr(field, "transform", None) is not None:
            entry["transform"] = str(field.transform)
        fields.append(entry)
    return [{"order-id": order.order_id, "fields": fields}] if fields else []


def _partition_columns(metadata) -> list:
    spec = _current(metadata.partition_specs, metadata.default_spec_id, "spec_id")
    return [field.name for field in getattr(spec, "fields", None) or [] if field.name]


def list_table(firestore_client, workspace: str, collection: str, name: str, detail: dict) -> None:
    """Write one table's stub, as the write that changed it lands.

    An older version never replaces a newer one: two commits land in one order and may
    report in the other."""
    _replace_stub(firestore_client, workspace, collection, name, detail)


def unlist_table(firestore_client, workspace: str, collection: str, name: str) -> dict | None:
    """Remove a table's stub. Returns the document it was, or None if there was none."""
    return _replace_stub(firestore_client, workspace, collection, name, None)


def _replace_stub(firestore_client, workspace, collection, name, detail) -> dict | None:
    """Put `detail`'s stub (None: no stub) where the table's is, keeping the binding
    block's count of them right. Returns the stub that was there.

    Does nothing in a workspace bound to no catalog, or over a document that is not a stub."""
    from google.cloud import firestore
    from google.cloud.firestore_v1.field_path import FieldPath

    properties = _properties_ref(firestore_client, workspace)
    reference = (
        firestore_client.collection(workspace)
        .document(collection)
        .collection(DATASETS_SUBCOLLECTION)
        .document(name)
    )

    @firestore.transactional
    def _replace(transaction) -> dict | None:
        found = reference.get(transaction=transaction)
        stored = (found.to_dict() or {}) if found.exists else None
        block = (properties.get(transaction=transaction).to_dict() or {}).get("catalog")
        if not block or (stored is not None and not stored.get(STUB_MARKER)):
            return None
        change = 0
        if detail is None:
            if stored is not None:
                transaction.delete(reference)
                change = -1
        else:
            document = _stub_document(workspace, collection, name, detail, stored)
            if stored is None:
                change = 1
            elif stored == document or (stored.get("timestamp-ms") or 0) > (
                document.get("timestamp-ms") or 0
            ):
                return stored
            transaction.set(reference, document)
        count = block.get("listing-count")
        if change and isinstance(count, int):
            path = FieldPath("catalog", "listing-count").to_api_repr()
            transaction.update(properties, {path: max(0, count + change)})
        return stored

    return _replace(firestore_client.transaction())
