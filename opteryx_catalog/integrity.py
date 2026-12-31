"""Find catalog debris Firestore itself will never surface.

Firestore does not cascade deletes: removing a document leaves its
subcollections fully addressable, reachable only by `list_documents()`, and
invisible to every `stream()` in the catalog. A crash or race in any
delete path therefore leaves GHOSTS - paths like `datasets/create` that hold
no document but still carry a `triggers` subcollection - and nothing in
normal operation ever reads them again. The one found in production (a
day-one refresh trigger surviving under a long-dropped dataset) sat
undetected for three weeks precisely because no read path can see a ghost.

This module is the detection side of that problem: a read-only sweep of one
workspace that reports every inconsistency the write paths promise not to
create. Run it from `scripts/find_catalog_orphans.py`, on a schedule or
after an incident. It never repairs anything - a finding names a path and a
reason, and deleting is a decision for whoever reads the report.

Finding kinds:

- ``ghost-dataset``: a dataset path with no document, kept addressable by
  leftover subcollection documents (the production incident's shape).
- ``dangling-trigger``: a trigger on a live dataset whose target view or
  task no longer exists - it will fire, fail, and alert forever.
- ``missing-source-trigger``: a materialized view with a source that
  carries no refresh trigger pointing back at it - the MV silently never
  refreshes from that source.
- ``ghost-task``: a task path with no document, kept addressable by a
  leftover `triggers` subcollection - the same shape as a ghost dataset,
  reachable the same way, since a task holds its own schedule or signal
  trigger.
- ``stale-schedule``: a schedule trigger whose due instant is more than a
  day in the past and which is not suspended. The clock (dispatch.opteryx)
  advances the instant when it claims a tick, so one that has not moved is
  the clock having stopped - or never having been pointed at this database.
- ``dangling-window-source``: a task-held trigger windowed OVER a dataset
  that no longer exists. It fires, fails binding the window, and alerts on
  every tick.
- ``trigger-cycle``: refresh triggers that close a loop. The trigger
  graph is the one that fires, and it must be a DAG - a cycle in it
  refreshes forever, since nothing at run time carries a hop count.
  `create_trigger` refuses to close one, but two concurrent writes can
  each read a graph that is still acyclic.

- ``duplicate-location``: two or more live datasets record the same storage
  location. Dropping either would reclaim the other's files. A rename moves
  no bytes, so this is the invariant a metadata-only rename rests on: it
  holds only while no writer derives a location from a name. Reported on
  every claimant.

Provenance (PROVENANCE_DESIGN.md S3), checked on each dataset's CURRENT
snapshot only - one document get per dataset, where streaming every
snapshot of a 15-minutely dataset would be the whole sweep's cost:

- ``missing-receipt``: the current snapshot was committed after receipts
  became required and carries none. A writer that was not updated, or an
  engine older than the catalog; the commit path alerted at the time, this
  is the standing record of it.
- ``receipt-outside-declaration``: the current snapshot names the task or
  view that produced it, and its receipt reads a dataset that definition
  does not declare - a stale registration, or a read through a view that
  was redefined. Skipped for a task with no `reads` recorded yet.
- ``window-overrun``: the current snapshot was produced by a windowed task
  and its receipt read the window source at a version PAST the one the fire
  bound. A commit landed between the fire and the bind, and the next window
  will bind those rows again. Only the forward direction is reported: a
  receipt BEHIND the task's `last-window-to` is indistinguishable from an
  older run's snapshot still being current.
"""

from __future__ import annotations

import time
from typing import Any

from .opteryx_catalog import EXTERNAL_TABLES_SUBCOLLECTION
from .opteryx_catalog import MATERIALIZED_VIEW_TYPE
from .opteryx_catalog import MV_REFRESH_TRIGGER_KIND
from .opteryx_catalog import PLATFORM_IDENTITIES
from .opteryx_catalog import SCHEDULE_EVENT_KIND
from .opteryx_catalog import TASKS_SUBCOLLECTION
from .opteryx_catalog import TRIGGERS_SUBCOLLECTION

__all__ = ["audit_workspace"]


def _split_target(name: str, default_workspace: str) -> tuple[str, str, str] | None:
    """(workspace, collection, leaf) for a trigger target, however qualified.

    Trigger records written today carry the full three-part form, but records
    from before `_qualify` was the rule are two-part and relative - the live
    orphan's was - so both must resolve. Left-anchored split, matching
    `_split_qualified`: only the leaf may contain dots.
    """
    parts = name.split(".", 2)
    if len(parts) == 2:
        return default_workspace, parts[0], parts[1]
    if len(parts) == 3:
        return parts[0], parts[1], parts[2]
    return None


def _finding(kind: str, path: str, detail: str) -> dict[str, str]:
    return {"kind": kind, "path": path, "detail": detail}


def _table_ref(client, workspace: str, collection: str, dataset: str):
    """The document a table's triggers hang off: for a table in the catalog a workspace is
    bound to, its `external-tables` one, beside which its dataset document is a listing."""
    parent = client.collection(workspace).document(collection)
    external = parent.collection(EXTERNAL_TABLES_SUBCOLLECTION).document(dataset)
    return external if external.get().exists else parent.collection("datasets").document(dataset)


def _dataset_exists(client, workspace: str, collection: str, dataset: str) -> bool:
    return _table_ref(client, workspace, collection, dataset).get().exists


def _task_exists(client, workspace: str, collection: str, task: str) -> bool:
    return (
        client.collection(workspace)
        .document(collection)
        .collection(TASKS_SUBCOLLECTION)
        .document(task)
        .get()
        .exists
    )


def _leftover_subcollections(dataset_ref) -> list[str]:
    """Names of the subcollections keeping a ghost dataset path addressable."""
    names = []
    for sub in dataset_ref.collections():
        if any(True for _ in sub.list_documents()):
            names.append(sub.id)
    return sorted(names)


def _check_trigger(
    client, workspace: str, dataset_path: str, trigger: dict[str, Any]
) -> dict[str, str] | None:
    """A finding for a trigger whose target is gone, or None if it resolves."""
    name = trigger.get("name") or "?"
    target_view = trigger.get("target-view")
    target_task = trigger.get("target-task")
    target, exists_check = (
        (target_view, _dataset_exists) if target_view else (target_task, _task_exists)
    )
    if not target:
        return _finding(
            "dangling-trigger",
            f"{dataset_path}/triggers/{name}",
            "trigger has neither target-view nor target-task",
        )
    parts = _split_target(target, workspace)
    if parts is None or not exists_check(client, *parts):
        return _finding(
            "dangling-trigger",
            f"{dataset_path}/triggers/{name}",
            f"target {target} does not exist",
        )
    return None


def _check_trigger_owner(dataset_path: str, trigger: dict[str, Any]) -> dict[str, str] | None:
    """A finding for a trigger pinned to an identity nothing can bill.

    `create_trigger` and `set_trigger_owner` refuse a platform identity, but
    they refuse it going FORWARD: documents written before that gate existed
    keep whatever they were given, and they keep firing, because the fire path
    reads `runs-as` without re-judging it. Deliberately so - a rule that
    retroactively stopped live ingest the moment it shipped would take an
    outage to enforce a billing question.

    That leaves the grandfathered rows, which are exactly the ones nobody will
    notice: they work. This is where they surface, alongside the dangling
    targets, so "which triggers are running on an identity nobody pays for" is
    a question the audit answers rather than one someone has to think to ask.

    Every kind. A view's refresh triggers carry their own `runs-as` like any
    other trigger; they used to be exempt here because the identity lived on
    the view, and that is no longer where a refresh reads it.
    """
    owner = trigger.get("runs-as")
    if owner and owner.strip().lower() in PLATFORM_IDENTITIES:
        return _finding(
            "platform-identity-owner",
            f"{dataset_path}/triggers/{trigger.get('name') or '?'}",
            f"unattended runs execute as {owner}, a platform identity that nothing "
            "bills; transfer it to an account with ALTER TRIGGER ... OWNER TO",
        )
    return None


# A schedule whose due instant is this far behind is one the clock is not
# advancing. A day rather than a few minutes: the audit is a periodic sweep, not
# the live heartbeat dispatch.opteryx keeps, and a finding here should mean
# "stopped", not "busy".
STALE_SCHEDULE_MS = 24 * 60 * 60 * 1000


def _check_schedule_stale(
    holder_path: str, trigger: dict[str, Any], now_ms: int
) -> dict[str, str] | None:
    """A finding for a live schedule trigger the clock has stopped advancing."""
    if trigger.get("event-kind") != SCHEDULE_EVENT_KIND or trigger.get("suspended-at-ms"):
        return None
    due = trigger.get("next-due-at-ms")
    if due is None:
        return _finding(
            "stale-schedule",
            f"{holder_path}/triggers/{trigger.get('name') or '?'}",
            "schedule trigger has no next-due-at-ms; it can never be found due",
        )
    if now_ms - int(due) > STALE_SCHEDULE_MS:
        behind = (now_ms - int(due)) // (60 * 60 * 1000)
        return _finding(
            "stale-schedule",
            f"{holder_path}/triggers/{trigger.get('name') or '?'}",
            f"due {behind}h ago and never claimed; the clock is not advancing it",
        )
    return None


def _check_window_source(
    client, workspace: str, holder_path: str, trigger: dict[str, Any]
) -> dict[str, str] | None:
    """A finding for a task-held trigger whose OVER dataset is gone."""
    source = trigger.get("window-source")
    if not source:
        return None
    parts = _split_target(source, workspace)
    if parts is None or not _dataset_exists(client, *parts):
        return _finding(
            "dangling-window-source",
            f"{holder_path}/triggers/{trigger.get('name') or '?'}",
            f"windowed OVER {source}, which does not exist",
        )
    return None


def _check_table_triggers(
    client, workspace: str, table_path: str, table_ref, edges: list[str]
) -> list[dict[str, str]]:
    """Findings for the triggers a table carries; its refresh targets are added to `edges`."""
    findings = []
    for doc in table_ref.collection(TRIGGERS_SUBCOLLECTION).stream():
        trigger = doc.to_dict() or {}
        for finding in (
            _check_trigger(client, workspace, table_path, trigger),
            _check_trigger_owner(table_path, trigger),
        ):
            if finding:
                findings.append(finding)
        if trigger.get("kind") == MV_REFRESH_TRIGGER_KIND:
            target = _split_target(trigger.get("target-view") or "", workspace)
            if target is not None:
                edges.append(".".join(target))
    return findings


def _check_mv_sources(
    client, workspace: str, view_path: str, view: str, data: dict[str, Any]
) -> list[dict[str, str]]:
    """Findings for MV sources missing their refresh trigger.

    Matched by TARGET, not by trigger name: `_mv_trigger_name` has changed
    shape before (the digest suffix is newer than the oldest live triggers),
    and a name-based check would flag every trigger written under the old
    scheme. What actually matters is that SOME refresh trigger on the source
    points back at this view.
    """
    findings = []
    mv_qualified = view
    for source in data.get("source-tables") or []:
        parts = _split_target(source, workspace)
        if parts is None:
            continue
        src_ws, src_coll, src_name = parts
        source_ref = _table_ref(client, src_ws, src_coll, src_name)
        if not source_ref.get().exists:
            findings.append(
                _finding(
                    "missing-source-trigger",
                    view_path,
                    f"source {source} does not exist",
                )
            )
            continue
        pointed_back = False
        for doc in source_ref.collection(TRIGGERS_SUBCOLLECTION).stream():
            trigger = doc.to_dict() or {}
            if trigger.get("kind") != MV_REFRESH_TRIGGER_KIND:
                continue
            target = _split_target(trigger.get("target-view") or "", src_ws)
            if target and ".".join(target) == mv_qualified:
                pointed_back = True
                break
        if not pointed_back:
            findings.append(
                _finding(
                    "missing-source-trigger",
                    view_path,
                    f"source {source} has no refresh trigger targeting {mv_qualified}",
                )
            )
    return findings


def _check_provenance(
    client, workspace: str, collection_id: str, dataset_id: str, dataset_ref, data: dict[str, Any]
) -> list[dict[str, str]]:
    """Findings for the dataset's current snapshot's receipt (see module doc)."""
    from .catalog.metadata import PRODUCED_BY_KEY
    from .catalog.metadata import READ_SOURCES_KEY
    from .catalog.provenance import RECEIPTS_REQUIRED_SINCE_MS
    from .catalog.provenance import is_self

    current = data.get("current-snapshot-id")
    if current is None:
        return []
    snapshot_doc = dataset_ref.collection("snapshots").document(str(current)).get()
    if not snapshot_doc.exists:
        return []
    snapshot = snapshot_doc.to_dict() or {}
    path = f"{workspace}/{collection_id}/datasets/{dataset_id}/snapshots/{current}"
    qualified = f"{workspace}.{collection_id}.{dataset_id}"
    findings: list[dict[str, str]] = []

    receipt = snapshot.get(READ_SOURCES_KEY)
    if receipt is None:
        committed = snapshot.get("timestamp-ms")
        if committed is not None and int(committed) >= RECEIPTS_REQUIRED_SINCE_MS:
            findings.append(
                _finding(
                    "missing-receipt",
                    path,
                    f"{snapshot.get('operation-type') or 'commit'} landed with no read-sources",
                )
            )
        return findings

    produced_by = snapshot.get(PRODUCED_BY_KEY) or ""
    kind, _, producer = produced_by.partition(":")
    read_names = [
        entry.get("dataset")
        for entry in receipt
        if entry.get("dataset")
        and not is_self(entry["dataset"], f"{collection_id}.{dataset_id}", workspace)
    ]

    if kind == "task" and producer:
        parts = _split_target(producer, workspace)
        if parts is None:
            return findings
        task_doc = (
            client.collection(parts[0])
            .document(parts[1])
            .collection(TASKS_SUBCOLLECTION)
            .document(parts[2])
            .get()
        )
        if not task_doc.exists:
            return findings
        task = task_doc.to_dict() or {}
        declared = task.get("reads") or []
        if declared:
            for name in read_names:
                if name not in declared:
                    findings.append(
                        _finding(
                            "receipt-outside-declaration",
                            path,
                            f"read {name}, which task {producer} does not declare in reads",
                        )
                    )
        findings.extend(_check_window_overrun(client, workspace, path, producer, task, receipt))
    elif kind == "view" and producer:
        declared = [
            ".".join(target)
            for target in (_split_target(s, workspace) for s in data.get("source-tables") or [])
            if target is not None
        ]
        if declared:
            for name in read_names:
                if name not in declared:
                    findings.append(
                        _finding(
                            "receipt-outside-declaration",
                            path,
                            f"read {name}, which view {qualified} does not declare in source-tables",
                        )
                    )
    return findings


def _check_window_overrun(
    client, workspace: str, path: str, producer: str, task: dict[str, Any], receipt: list[dict]
) -> list[dict[str, str]]:
    """The receipt's version of the window source against the fire's."""
    last_window_to = task.get("last-window-to")
    pointer = task.get("trigger") or {}
    holder = pointer.get("source") if isinstance(pointer, dict) else None
    if last_window_to is None or not holder:
        return []
    holder_parts = _split_target(holder, workspace)
    if holder_parts is None:
        return []
    # The window source is the trigger's OVER dataset for a task-held trigger,
    # and the holder dataset itself for a commit trigger.
    window_source = ".".join(holder_parts)
    trigger_name = pointer.get("name")
    if trigger_name:
        for parent in ("datasets", TASKS_SUBCOLLECTION):
            trigger_doc = (
                client.collection(holder_parts[0])
                .document(holder_parts[1])
                .collection(parent)
                .document(holder_parts[2])
                .collection(TRIGGERS_SUBCOLLECTION)
                .document(str(trigger_name))
                .get()
            )
            if trigger_doc.exists:
                over = (trigger_doc.to_dict() or {}).get("window-source")
                if over:
                    over_parts = _split_target(over, holder_parts[0])
                    if over_parts is not None:
                        window_source = ".".join(over_parts)
                break
    for entry in receipt:
        if entry.get("dataset") != window_source or entry.get("snapshot-id") is None:
            continue
        if int(entry["snapshot-id"]) > int(last_window_to):
            return [
                _finding(
                    "window-overrun",
                    path,
                    f"task {producer} read {window_source} at {entry['snapshot-id']}, past "
                    f"the window it was fired for (last-window-to {last_window_to})",
                )
            ]
    return []


def _check_trigger_cycles(edges: dict[str, list[str]]) -> list[dict[str, str]]:
    """Findings for loops in the trigger graph.

    The graph that fires: a node is a dataset, an edge D -> V a refresh trigger
    on D targeting view V. `create_trigger` refuses to close a cycle, so this
    is the backstop for what a single write cannot see - two triggers created
    concurrently, each reading a graph that is still acyclic, and documents
    edited out of band.

    Built from trigger documents the sweep already reads, so it costs no extra
    Firestore reads. Only edges whose target is a dataset in this workspace are
    followed: a foreign target's triggers are not ours to read, and a loop
    through another workspace would surface in that workspace's own audit.
    Task triggers are not edges - a task records its SQL, never what the SQL
    writes, so a loop through a task is not representable here.

    One finding per cycle, keyed by its member set, so a loop is not reported
    once per dataset on it.
    """
    findings: list[dict[str, str]] = []
    reported: set[frozenset[str]] = set()
    visiting: set[str] = set()
    done: set[str] = set()

    def walk(node: str, path: list[str]) -> None:
        if node in done:
            return
        if node in visiting:
            cycle = path[path.index(node) :]
            key = frozenset(cycle)
            if key not in reported:
                reported.add(key)
                workspace, collection, dataset = node.split(".", 2)
                findings.append(
                    _finding(
                        "trigger-cycle",
                        f"{workspace}/{collection}/datasets/{dataset}",
                        "refresh triggers form a cycle: " + " -> ".join([*cycle, node]),
                    )
                )
            return
        visiting.add(node)
        path.append(node)
        for target in edges.get(node, ()):
            if target in edges:
                walk(target, path)
        path.pop()
        visiting.discard(node)
        done.add(node)

    for node in sorted(edges):
        walk(node, [])
    return findings


def audit_workspace(client, workspace: str) -> list[dict[str, str]]:
    """Every integrity finding in one workspace, as `{kind, path, detail}` rows.

    Read-only. Walks with `list_documents()` throughout, because that is the
    ONLY Firestore read that returns a ghost - `stream()` skips documents that
    do not exist, which is exactly what makes ghosts invisible everywhere else.
    """
    findings: list[dict[str, str]] = []
    # The trigger graph, accumulated as the sweep reads each dataset's triggers,
    # so the cycle walk at the end needs no further reads. Every live dataset is
    # a node, including the ones with no triggers - a node with no outgoing edge
    # is where a walk terminates.
    trigger_edges: dict[str, list[str]] = {}
    # location -> the dataset paths that record it.
    claims: dict[str, list[str]] = {}
    for collection_ref in client.collection(workspace).list_documents():
        if collection_ref.id.startswith("$"):
            continue
        for dataset_ref in collection_ref.collection("datasets").list_documents():
            dataset_path = f"{workspace}/{collection_ref.id}/datasets/{dataset_ref.id}"
            snapshot = dataset_ref.get()
            if not snapshot.exists:
                leftovers = _leftover_subcollections(dataset_ref)
                findings.append(
                    _finding(
                        "ghost-dataset",
                        dataset_path,
                        "no document; kept addressable by subcollection(s): "
                        + (", ".join(leftovers) or "unknown"),
                    )
                )
                continue
            data = snapshot.to_dict() or {}
            if data.get("location"):
                claims.setdefault(data["location"], []).append(dataset_path)
            qualified = f"{workspace}.{collection_ref.id}.{dataset_ref.id}"
            trigger_edges.setdefault(qualified, [])
            findings.extend(
                _check_table_triggers(
                    client, workspace, dataset_path, dataset_ref, trigger_edges[qualified]
                )
            )
            if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
                findings.extend(_check_mv_sources(client, workspace, dataset_path, qualified, data))
            findings.extend(
                _check_provenance(
                    client, workspace, collection_ref.id, dataset_ref.id, dataset_ref, data
                )
            )
        # The same for tables in the catalog the workspace is bound to. Whether the table
        # itself is still there is that catalog's to say, and is not asked.
        for record_ref in collection_ref.collection(EXTERNAL_TABLES_SUBCOLLECTION).list_documents():
            record_path = (
                f"{workspace}/{collection_ref.id}/{EXTERNAL_TABLES_SUBCOLLECTION}/{record_ref.id}"
            )
            snapshot = record_ref.get()
            if not snapshot.exists:
                findings.append(
                    _finding(
                        "ghost-dataset",
                        record_path,
                        "no document; kept addressable by subcollection(s): "
                        + (", ".join(_leftover_subcollections(record_ref)) or "unknown"),
                    )
                )
                continue
            data = snapshot.to_dict() or {}
            qualified = f"{workspace}.{collection_ref.id}.{record_ref.id}"
            edges = trigger_edges.setdefault(qualified, [])
            findings.extend(
                _check_table_triggers(client, workspace, record_path, record_ref, edges)
            )
            if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
                findings.extend(_check_mv_sources(client, workspace, record_path, qualified, data))
        # Task-held triggers: the schedule or signal that fires each task. Walked
        # with `list_documents()` for the same reason datasets are - a dropped
        # task whose trigger survived is a ghost only that read can see.
        now_ms = int(time.time() * 1000)
        for task_ref in collection_ref.collection(TASKS_SUBCOLLECTION).list_documents():
            task_path = f"{workspace}/{collection_ref.id}/{TASKS_SUBCOLLECTION}/{task_ref.id}"
            if not task_ref.get().exists:
                leftovers = _leftover_subcollections(task_ref)
                findings.append(
                    _finding(
                        "ghost-task",
                        task_path,
                        "no document; kept addressable by subcollection(s): "
                        + (", ".join(leftovers) or "unknown"),
                    )
                )
                continue
            for doc in task_ref.collection(TRIGGERS_SUBCOLLECTION).stream():
                trigger = doc.to_dict() or {}
                for finding in (
                    _check_trigger(client, workspace, task_path, trigger),
                    _check_trigger_owner(task_path, trigger),
                    _check_schedule_stale(task_path, trigger, now_ms),
                    _check_window_source(client, workspace, task_path, trigger),
                ):
                    if finding:
                        findings.append(finding)
    findings.extend(_check_trigger_cycles(trigger_edges))
    for location, paths in sorted(claims.items()):
        if len(paths) > 1:
            for path in paths:
                findings.append(
                    _finding(
                        "duplicate-location",
                        path,
                        f"shares location {location} with "
                        + ", ".join(other for other in paths if other != path),
                    )
                )
    return findings
