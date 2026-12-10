"""Compact a dataset when it has taken enough small writes, not only on the clock.

The scheduled compaction (xb500's `daily-compaction`, every six hours) suits a dataset
loaded now and then. A streaming dataset takes a one-file commit every minute or so:
opteryx.fleet.metrics gathers ~290 small files between passes, and every read and every
pass pays for them. This asks for a compaction when a dataset has gathered `n` more
small files since its last one, and the six-hourly pass stays for everything else.

WHAT IS COUNTED. Sub-floor files in the manifest - under 512 MiB uncompressed, the files
the engine's rule A merges without sorting (opteryx-core `MIN_FILE_SIZE_BYTES`) - as the
commit's own summary total `small-data-files`, derived from the manifest like every
other total. Files, not commits: one commit of one large file needs no merge, and fifty
commits of one tiny file each are exactly the problem.

WHEN. The count must have grown by `n` past a reference, and the dataset may be asked
at most once per interval:

- the reference is the count a compaction left behind, when a compaction is the newest
  thing recorded (`record_compaction`, called by every compaction commit);
- otherwise it is the count at the last request. A request that compacted nothing - the
  files could not be merged, or the job failed - so raises the bar by another `n`
  instead of asking again every interval for ever;
- a dataset never asked and never compacted starts from zero.

A compaction is found in the SNAPSHOT HISTORY as well as in that record. The record is
written by the compacting process's catalog, so a compaction run through a library that
predates it, or made with the catalog directly, leaves none - and the bar stayed at the
count of the request that started it, so a streaming dataset went unasked for hours
(opteryx.fleet.metrics, 2026-12-10: compacted 153 -> 1 at 21:35 by a 0.4.214 worker, not
asked again until it was 203). So when the newest recorded event is a request, the claim
also reads the dataset's `compact` snapshots (`compaction_from_history`): the newest one
after the request is the newest compaction, and is written back as the record.

The request is CLAIMED in one Firestore transaction on the dataset's
`maintenance/auto-compaction` document (`OpteryxCatalog.claim_auto_compaction`), the
`claim_trigger_fire` pattern: of a burst of commits that all cross the line, one asks.

WHO. The statement is submitted to jobs.opteryx as `federator`, exactly as the
scheduled pass submits it, and only for a dataset whose workspace has maintenance ON -
`federator` holding `writer` (or `owner`) over the dataset (see opteryx-access
`set_workspace_maintenance`). A workspace that has not opted in is never compacted by
this, as it is never compacted by the clock.

Compaction's own commits are not user-created, so they never reach here
(`SimpleDataset._after_commit`) and cannot ask for another compaction.

Never raises into the commit: the commit has landed, and a request that failed is
alerted and audited, as a trigger fire is. `OPTERYX_TRIGGER_FIRING=0` turns this off
with the rest of commit-time firing; `OPTERYX_AUTO_COMPACTION=0` turns off this alone.
A dataset sets its own `n` with `maintenance-policy` key `auto-compaction-files`;
0 turns it off for that dataset.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from .alerts import report as _alert
from .audit import write_audit_record

# Sub-floor: the engine's rule A threshold (opteryx-core
# planner/compaction/constants.py `MIN_FILE_SIZE_BYTES`), in uncompressed bytes.
SMALL_FILE_BYTES = 512 * 1024 * 1024

# Small files gathered since the last compaction before one is asked for.
DEFAULT_FILES = 50

# At most one request per dataset per this many seconds, whatever the count.
MINIMUM_INTERVAL_SECONDS = 1800

POLICY_KEY = "auto-compaction-files"
STATE_DOCUMENT = "auto-compaction"
_KILL_SWITCH_ENV = "OPTERYX_AUTO_COMPACTION"
_IDENTITY_ENV = "COMPACTION_IDENTITY"
_GRANTING_ROLES = frozenset({"writer", "owner"})


def enabled() -> bool:
    """Whether commit-time compaction requests are on. Defaults to ON, and follows the
    trigger-firing kill switch as well as its own."""
    from .trigger_firing import firing_enabled

    value = os.environ.get(_KILL_SWITCH_ENV, "1").strip().lower()
    return firing_enabled() and value not in ("0", "false", "no", "off")


def maintenance_identity() -> str:
    """The identity compaction runs as - opteryx-access's `maintenance_identity`, read
    the same way (env `COMPACTION_IDENTITY`, default `federator`)."""
    return (os.environ.get(_IDENTITY_ENV, "").strip() or "federator").lower()


def small_file_count(entries) -> int:
    """Sub-floor files among manifest entries. An entry with no recorded size counts as
    small: a file written before sizes were recorded is old and unmerged."""
    count = 0
    for entry in entries:
        size = entry.get("uncompressed_size_in_bytes")
        if size is None or int(size) < SMALL_FILE_BYTES:
            count += 1
    return count


def threshold_for(maintenance_policy: dict | None) -> int:
    """The dataset's `n`: its `maintenance-policy` override, else the default. 0 = off."""
    value = (maintenance_policy or {}).get(POLICY_KEY)
    if value is None:
        return DEFAULT_FILES
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return DEFAULT_FILES


@dataclass(frozen=True)
class Decision:
    granted: bool
    reference: int
    reason: str


COMPACT_OPERATION = "compact"


def needs_history(state: dict | None) -> int | None:
    """When the newest recorded event is a request, the time to read history from:
    a compaction after it would not be in the record if its library predates
    `record_compaction`. None when the record already ends in a compaction, or nothing
    was ever requested (that dataset counts from zero whichever way, and reading its
    whole history on a commit would cost more than the answer is worth)."""
    state = state or {}
    claimed_at = state.get("claimed-at-ms")
    if claimed_at is None:
        return None
    compacted_at = state.get("compacted-at-ms")
    if compacted_at is not None and int(compacted_at) >= int(claimed_at):
        return None
    return int(claimed_at)


def compaction_from_history(compactions, since_ms: int) -> dict | None:
    """The newest compaction after `since_ms`, as the record `record_compaction` would
    have written: `compacted-at-ms` and `small-files-after-compaction`.

    `compactions` are the dataset's `compact` snapshot documents (`timestamp-ms`,
    `summary`). What the compaction left is its own `small-data-files` total; one written
    before that total existed carries none and counts as 0 - a compaction leaves a file
    or two, so the next request comes at most that early, and the interval still holds.
    """
    newest = None
    for doc in compactions or ():
        at = doc.get("timestamp-ms")
        if at is None or int(at) <= since_ms:
            continue
        if newest is None or int(at) > int(newest["timestamp-ms"]):
            newest = doc
    if newest is None:
        return None
    left = (newest.get("summary") or {}).get("small-data-files")
    return {
        "compacted-at-ms": int(newest["timestamp-ms"]),
        "small-files-after-compaction": int(left or 0),
    }


def decide(state: dict | None, small: int, threshold: int, now_ms: int) -> Decision:
    """Whether a dataset with `small` sub-floor files may ask for a compaction now.

    `state` is the `maintenance/auto-compaction` document: `claimed-at-ms` and
    `small-files-at-claim` from the last request, `compacted-at-ms` and
    `small-files-after-compaction` from the last compaction. Pure, so the rule is
    tested without Firestore; the transaction applies it and writes the claim.
    """
    state = state or {}
    claimed_at = state.get("claimed-at-ms")
    compacted_at = state.get("compacted-at-ms")

    if compacted_at is not None and (claimed_at is None or int(compacted_at) >= int(claimed_at)):
        reference = int(state.get("small-files-after-compaction") or 0)
    elif claimed_at is not None:
        reference = int(state.get("small-files-at-claim") or 0)
    else:
        reference = 0

    if threshold <= 0:
        return Decision(False, reference, "off")
    if small - reference < threshold:
        return Decision(False, reference, "below-threshold")
    if claimed_at is not None and now_ms - int(claimed_at) < MINIMUM_INTERVAL_SECONDS * 1000:
        return Decision(False, reference, "within-interval")
    return Decision(True, reference, "granted")


def maintenance_on(catalog, collection: str, dataset_name: str) -> bool:
    """Whether the compaction identity may WRITE this dataset by a policy that covers it:
    the workspace (`ws.*`, which is what `maintenance ON` writes), the collection or the
    dataset. Read at request time, so turning maintenance off stops the next request."""
    from .trigger_firing import policies_for

    workspace = catalog.workspace
    covering = {
        "*",
        f"{workspace}.*",
        f"{workspace}.{collection}.*",
        f"{workspace}.{collection}.{dataset_name}",
    }
    for policy in policies_for(catalog, maintenance_identity(), [workspace]) or ():
        if policy.get("role") in _GRANTING_ROLES and policy.get("pattern") in covering:
            return True
    return False


def request_compaction(catalog, dataset_identifier: str, snapshot, maintenance_policy) -> str:
    """After a user-created commit: ask for a compaction if the dataset has earned one.

    Returns what happened, for tests and the audit record - `off`, `unknown`,
    `below-threshold`, `within-interval`, `not-maintained`, `submitted` or `error`.
    Never raises.
    """
    try:
        if not enabled():
            return "off"
        threshold = threshold_for(maintenance_policy)
        if threshold <= 0:
            return "off"
        small = (getattr(snapshot, "summary", None) or {}).get("small-data-files")
        if small is None:
            # A commit path that does not derive its totals from the manifest.
            return "unknown"
        small = int(small)
        if small < threshold:
            # Cheapest refusal first: nothing below `n` can have grown by `n`.
            return "below-threshold"

        collection, dataset_name = catalog._local_parts(dataset_identifier)
        decision = catalog.claim_auto_compaction(dataset_identifier, small, threshold)
        if not decision.granted:
            return decision.reason

        fqn = f"{catalog.workspace}.{collection}.{dataset_name}"
        audit: dict[str, Any] = {
            "event": "compaction.requested",
            "workspace": catalog.workspace,
            "dataset": fqn,
            "small_files": small,
            "reference": decision.reference,
            "threshold": threshold,
            "snapshot_id": getattr(snapshot, "snapshot_id", None),
        }
        # The claim is kept when the dataset is not maintained: the bar rises by `n`
        # and the interval applies, so an unmaintained dataset is checked rarely,
        # not on every commit.
        if not maintenance_on(catalog, collection, dataset_name):
            write_audit_record({**audit, "outcome": "not-maintained"})
            return "not-maintained"

        from .trigger_firing import _post_job

        body = _post_job({"sql_text": f"OPTIMIZE TABLE {fqn}"})
        write_audit_record(
            {**audit, "outcome": "submitted", "execution_id": body.get("execution_id")}
        )
        return "submitted"
    except Exception as exc:  # noqa: BLE001 - the commit already landed
        _alert(
            exc,
            note="auto compaction request failed after commit",
            fingerprint=("auto-compaction", dataset_identifier),
            context={"dataset": dataset_identifier},
        )
        return "error"
