from __future__ import annotations

import hashlib
import logging
import re
import secrets
import threading
import time
import uuid
from collections.abc import Callable
from collections.abc import Iterable
from dataclasses import dataclass
from graphlib import CycleError
from graphlib import TopologicalSorter
from typing import Any

from google.api_core.exceptions import InvalidArgument
from google.cloud import firestore

from .alerts import report as _alert
from .audit import emit_audit
from .billing_index import BILLING_ACCOUNT_SUBCOLLECTION
from .billing_index import BILLING_DOC
from .billing_index import clear_billing_index
from .billing_index import write_billing_index

# The "no expectation" sentinel for save_dataset_metadata, defined with the
# commit paths that pass it (catalog/dataset.py).
from .catalog.dataset import _NO_SNAPSHOT_EXPECTATION
from .catalog.dataset import SimpleDataset
from .catalog.dataset import _as_int
from .catalog.dataset import open_data_file_writer_at
from .catalog.dataset import relation_schema_from_stored
from .catalog.deletes import DELETE_FILE_PATH_KEY
from .catalog.maintenance_lease import LEASE_DOCUMENT
from .catalog.maintenance_lease import MaintenanceLease
from .catalog.maintenance_lease import describe_holder
from .catalog.maintenance_lease import validate_lease_request
from .catalog.metadata import SNAPSHOT_EXPIRED_AT_KEY
from .catalog.metadata import DatasetMetadata
from .catalog.metadata import Fork
from .catalog.metadata import ForkSource
from .catalog.metadata import ForkTarget
from .catalog.metadata import Snapshot
from .catalog.metadata import provenance_document_fields
from .catalog.metadata import provenance_fields_from_document
from .catalog.metadata import snapshot_is_tombstoned
from .catalog.metastore import Metastore
from .catalog.metastore import TableVersion
from .catalog.orphan_quarantine import MAINTENANCE_SUBCOLLECTION
from .catalog.ownership import is_own_path
from .catalog.view import View as CatalogView
from .clients import shared_firestore_client
from .clients import shared_storage_client
from .exceptions import CollectionAlreadyExists
from .exceptions import CollectionLocked
from .exceptions import CollectionNotEmpty
from .exceptions import CollectionNotFound
from .exceptions import ConstraintNotFound
from .exceptions import DatasetAlreadyExists
from .exceptions import DatasetLocationReusable
from .exceptions import DatasetLocked
from .exceptions import DatasetNotFound
from .exceptions import EgressRestricted
from .exceptions import ForkError
from .exceptions import ListenerAlreadyExists
from .exceptions import ListenerNotFound
from .exceptions import MaintenanceLeaseHeld
from .exceptions import MaintenanceLeaseLost
from .exceptions import MaterializedViewError
from .exceptions import NameInUse
from .exceptions import PlatformIdentityOwnerRefused
from .exceptions import PropertyGraphAlreadyExists
from .exceptions import PropertyGraphNotFound
from .exceptions import RenameTooLarge
from .exceptions import SnapshotAncestryTooDeep
from .exceptions import SnapshotMissingError
from .exceptions import TagAlreadyExists
from .exceptions import TagLimitExceeded
from .exceptions import TagNotFound
from .exceptions import TaskAlreadyExists
from .exceptions import TaskNotFound
from .exceptions import TriggerNotFound
from .exceptions import ViewAlreadyExists
from .exceptions import ViewNotFound
from .exceptions import WorkspaceDeletionProtected
from .exceptions import WorkspaceNotFound
from .exceptions import WorkspaceStorageReclaimFailed
from .favourites import FAVOURITES_DOC
from .favourites import STARRED_SUBCOLLECTION

# Fieldnotes (control.opteryx `routes/v1/fieldnotes.py`), cleared with the
# workspace. Their reader and writer live in control; only the name is here.
FIELDNOTES_DOC = "$fieldnotes"

# A collection name nothing may create, because grants already use it for
# something that is not data: `{ws}.fieldnotes.{name}` names fieldnote `{name}`
# (opteryx_access `FIELDNOTES_COLLECTION` / `fieldnote_resource`), so an owner
# publishes a fieldnote with an ordinary grant. A real collection by this name
# would put its tables under the same patterns - a grant meant for one would
# open the other. Spelled here rather than imported: this package does not
# depend on opteryx_access (see `favourites.py`).
RESERVED_COLLECTIONS = frozenset({"fieldnotes"})
from .iops.base import FileIO
from .resource_types import ResourceType
from .schedules import next_due_ms
from .schedules import occurrences_between
from .schedules import validate_schedule
from .secrets.store import SecretsMixin
from .stub_projection import PROJECTED_FIELDS
from .stub_projection import STUB_MARKER
from .stub_projection import list_table
from .stub_projection import table_detail
from .stub_projection import unlist_table
from .webhooks import send_webhook
from .webhooks.events import dataset_created_payload
from .webhooks.events import dataset_deleted_payload
from .webhooks.events import dataset_renamed_payload
from .webhooks.events import view_created_payload
from .webhooks.events import view_deleted_payload
from .webhooks.events import workspace_deleted_payload
from .webhooks.events import workspace_locked_payload
from .webhooks.events import workspace_unlocked_payload

logger = logging.getLogger(__name__)

# Guards the per-identifier location reservations (see `_reserve_location`).
_RESERVATION_LOCK = threading.Lock()

# Subcollection under a dataset document holding that dataset's triggers - one
# document per trigger, keyed by trigger name. A subcollection rather than a
# doc field for the same reason as `maintenance`: `load_dataset` reads the
# dataset document on every call and must not pay for opt-in state. The commit
# path reads this subcollection to decide what to fire.
TRIGGERS_SUBCOLLECTION = "triggers"

# What an externally-bound workspace records ABOUT a table that lives in the bound
# catalog: its triggers, its declared relationships and, for a materialized view, its
# registration. Kept apart from
# the `datasets` subcollection, whose documents in such a workspace are a projection of
# the bound catalog's listing (stub_projection) that every refresh rewrites and deletes.
EXTERNAL_TABLES_SUBCOLLECTION = "external-tables"

# How many fired windows a task remembers the order of (`note_task_window`). A window is
# forgotten when a run consumes it or a later one, so this many failures in a row is what
# it takes to lose one.
TASK_WINDOWS_KEPT = 200


TASK_WINDOWS_FIELD = "fired-windows"


def _version_fields(name: str, version: TableVersion, id_field: str | None = None) -> dict:
    return {
        id_field or f"{name}-snapshot-id": version.snapshot_id,
        f"{name}-order": version.order,
        f"{name}-sequence": version.sequence,
    }


def _stored_version(data: dict, name: str, id_field: str | None = None) -> TableVersion | None:
    """The version `_version_fields` stored, or None if none was."""
    snapshot_id = data.get(id_field or f"{name}-snapshot-id")
    order = data.get(f"{name}-order")
    if snapshot_id is None or order is None:
        return None
    return TableVersion(int(snapshot_id), int(order), data.get(f"{name}-sequence"))


def _carried_window(data: dict) -> dict:
    """The window fields a task over a bound catalog's table has, carried across a
    redefinition with `last-window-to`; none for any other task."""
    return {
        field: data[field]
        for field in ("last-window-to-order", "last-window-to-sequence", TASK_WINDOWS_FIELD)
        if data.get(field) is not None
    }


# Identities the platform runs itself as. They may not be pinned as a trigger's
# `runs-as` - a materialized view's refresh triggers included: nothing bills
# them, so work pinned to one is standing compute charged to nobody, and
# `federator`'s credential is
# deliberately distributed to every service that commits a dataset, which makes
# it the widest authority in the system to hand unattended work.
#
# Deliberately a short, closed list, mirroring `opteryx_access.checks`, which
# holds the same names for the same reason and is where the SQL surface's gate
# reads them. Duplicated rather than imported because this library depends on
# neither the engine nor the access package - it is installed in services that
# have no permissions capability at all - and a check that silently vanished
# when an optional dependency was absent would be worse than a second copy of
# two strings. If a third name is ever added, both lists move together.
PLATFORM_IDENTITIES = frozenset({"federator", "xb500"})

# The workspace the house maintains, and the identity that maintains it.
# Together they are the one place the rule above cannot apply - see
# `_assert_can_own`. `public` is curated open data, readable by anyone through
# the policies issued to `anonymous`. (`demo`, its anonymous copy, was dropped
# in December 2026.)
PUBLIC_WORKSPACE = "public"
HOUSE_WORKSPACES = frozenset({PUBLIC_WORKSPACE})
PUBLIC_MAINTENANCE_IDENTITY = "xb500"


# Documents deleted per request when a subcollection is emptied.
DELETE_BATCH_SIZE = 500


def _assert_can_own(principal: str | None, what: str, *, workspace: str | None = None) -> None:
    """Refuse a platform identity as an unattended-run owner.

    Silent on None: a missing owner is a different failure with its own
    handling at fire time (`MaterializedViewOwnerMissing`, `TaskOwnerMissing`),
    and conflating the two would report "cannot be billed" for a damaged record.

    ONE EXEMPTION: `xb500` may own a TRIGGER in a house workspace
    (`HOUSE_WORKSPACES`: `public`). The rule assumes a billable owner is always
    available and that reaching for a platform identity is a way of dodging the
    bill. In the house workspace, neither half holds.

    Reached only by passing `workspace`, which every trigger path does - a
    materialized view's refresh triggers are triggers, pinned and gated on
    exactly the terms a task's trigger is. A caller that omits the argument
    gets the unexempted rule, so a path added later arrives strict by default.

    There is no billable owner to demand. `public` is the house's own
    workspace: since opteryx-access 0.2.23 it is an ordinary workspace whose
    maintainer, `xb500`, holds an issued owner policy over `public.*`, and no
    customer account holds WRITE there. Requiring a billable owner for a
    trigger whose task writes `public` does not yield a safely-owned trigger;
    it yields one that fails on every fire.

    And the work is not unbilled. Maintaining public data is on the house, and
    that is already how it is metered: jobs.opteryx resolves an owner with no
    billing membership to `HOUSE_BILLING_ACCOUNT`
    (`interface._billing_account_for_principal`), a fallback documented there as
    keeping a platform-armed trigger off a customer's bill. "Charged to nobody"
    describes an identity the biller has no answer for, and it has one.

    `federator` stays refused, here as everywhere. Only the COSTING half of the
    original rationale is answered above; the other half is untouched, and is
    about that identity specifically - its credential is shipped to every
    service that commits a dataset, making it the widest authority in the system
    to hang standing work on. `xb500` is held by the xb500 service and the Pi
    that runs the ingest jobs, which is why it can carry this and federator
    cannot.
    """
    if not principal:
        return
    normalized = principal.strip().lower()
    if normalized not in PLATFORM_IDENTITIES:
        return
    if workspace in HOUSE_WORKSPACES and normalized == PUBLIC_MAINTENANCE_IDENTITY:
        return
    raise PlatformIdentityOwnerRefused(
        f"{principal} cannot be the owner of {what}. It is a platform identity "
        "rather than an account, so work it performs is billed to nobody - and "
        "unattended runs execute as the owner. Use a user or service account, "
        "both of which carry a billing account."
    )


# Subcollection under a dataset document holding the relationships DECLARED ON
# that dataset - one document per relationship, keyed by the constraint name,
# which is the handle `ALTER TABLE ... DROP CONSTRAINT` removes it by.
#
# Keyed under the dataset for the same reason the relationship graph's design
# wanted a `(workspace, collection, dataset)` cluster key: the dominant read by
# a wide margin is "what relates to THIS dataset", behind every `$metadata`
# build. As a subcollection that is not a cluster key to maintain, it is the
# parent - one keyed read, and a dropped dataset takes its relationships with
# it exactly as it takes its triggers.
#
# Nothing here is enforced, ever. A declared relationship records that two
# columns hold corresponding values; a write that breaks it succeeds. This is
# metadata for tooling and discovery, and the engine never reads it back to
# plan or rewrite a query.
RELATIONSHIPS_SUBCOLLECTION = "relationships"

# Subcollection under a dataset document holding the COLUMN PAIRS inference has
# been told not to propose again - one document per rejected pair, keyed by the
# pair digest below.
#
# Keyed on the PAIR, never on the constraint name. An inference run generates
# its own names, so a rejection recorded against a name would be re-proposed
# under the next run's name and the owner would reject the same claim forever.
# The pair is what was actually judged.
#
# Deliberately NOT a status on the relationship document itself. A rejected
# proposal is not a relationship - it is a statement that no relationship is
# there - and leaving it in `relationships` would put it in front of every
# consumer that reads that subcollection, each of which would then need to know
# to exclude it. The status enum stays `active | unverified | broken`.
#
# No expiry. A rejection says the values happen to overlap and the columns still
# do not correspond, which is a fact about what the data MEANS; nothing a later
# run observes changes it, because a later run observes the same kind of
# evidence that was already rejected. Only a person can undo it, by dropping the
# suppression - and `rejected-at-ms` is recorded so a future policy could revisit
# that decision with the date in hand.
RELATIONSHIP_SUPPRESSIONS_SUBCOLLECTION = "relationship-suppressions"

# Subcollection under a table's record holding the unique keys DECLARED ON it, one document
# per key, its id the constraint name: `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE (column)
# NOT ENFORCED`. Apart from `relationships` because everything that reads those expects a
# far end. Nothing is enforced; what a key does is make the foreign keys on its column
# one-to-one (`_raised_cardinality`).
UNIQUE_KEYS_SUBCOLLECTION = "unique-keys"

# Subcollection under a dataset document holding that dataset's snapshot tags -
# one document per tag, keyed by the NORMALIZED tag name. The document id doing
# the naming is the point: uniqueness is then Firestore's (a create-if-absent
# write, with no read-then-write race to lose) rather than ours, and
# immutability is structural - tag documents are created and deleted, never
# updated.
#
# A subcollection rather than a field on the dataset document, because
# `save_dataset_metadata` writes that document whole with `set()`: a field
# `DatasetMetadata` does not carry is DESTROYED by the next commit, not left
# stale. Tags here are never in that blast radius, and a tag write never
# contends with a commit.
TAGS_SUBCOLLECTION = "tags"

# Subcollection under a dataset document holding the FORKS TAKEN OF IT - one
# document per live fork (docs/design/FORKS_DESIGN.md S3.2), keyed by the fork's fully
# qualified name with dots replaced, so registering is idempotent and looking
# one up is a document get rather than a query.
#
# It lives on the UPSTREAM, which is the side with the obligations: expiration
# reads it to learn which snapshots it may not retire, and drop/rename read it
# to learn they must refuse. A record kept only on the fork would put those
# facts in a document the upstream has no reason to open.
#
# Like `tags`, a subcollection rather than a field, because
# `save_dataset_metadata` writes the dataset document whole with `set()`: a
# field `DatasetMetadata` does not carry is DESTROYED by the next commit. An
# upstream's ordinary commits must never be able to release a fork's pin.
FORKS_SUBCOLLECTION = "forks"

# Tasks sit beside `datasets` and `views` under a collection, not inside a
# dataset: a task is a named catalog object addressed as
# `<workspace>.<collection>.<task>` by EXECUTE, exactly as a view is addressed
# by a SELECT. Which dataset's commits FIRE a task is a separate fact, and it
# lives where it always has - a trigger document on that dataset.
TASKS_SUBCOLLECTION = "tasks"

# Subcollection holding an object's notification subscriptions - one document
# per subscriber, keyed by the user's identity.
#
# It hangs off whatever a TRIGGER TARGETS: a task document for a task fired by
# EXECUTE, a dataset document for a materialized view refreshed by REFRESH. The
# two fire paths differ only in the statement they build - they share the
# suspension check, the egress enforcement, the required `runs-as` and the
# dispatch contract - so they share one subscription concept too.
#
# Under the target rather than under the user because a subscription is a
# property of the target: the drop sweeps them, and sweeping something held
# under the target's own document cannot leave an orphan the way reaching across
# to another dataset's documents can (see `drop_task`, which does not sweep
# triggers for exactly that reason).
LISTENERS_SUBCOLLECTION = "listeners"

# What kind of object a subscription hangs off. A table, a view and a task share
# one namespace, so a name identifies exactly one of them and the caller never
# has to say which - this is the ANSWER, recorded so a listing can render it.
LISTENER_KIND_TASK = "task"
LISTENER_KIND_MATERIALIZED_VIEW = "materialized_view"

# What a subscriber asked to hear about. Closed set: a filter that is not one of
# these is a caller error, not a filter that matches nothing. `EVERYTHING` is
# the default because someone who did not name an outcome wants to know what
# happened, not a subset of it.
LISTENER_OUTCOMES = ("ERROR", "SUCCESS", "EVERYTHING")

# Most tags one dataset may hold. A tag pins its snapshot from expiry until it
# is dropped - nothing ages one out - so this is the only bound on how much
# history a single dataset can hold alive, and every byte of it is charged.
MAX_TAGS_PER_DATASET = 100

# Tag names nobody may take, because they name the head or the version behind
# it. A tag is IMMUTABLE, so `current` as a real tag would stop meaning "the
# head" from the moment it was created and would keep the word working while
# quietly returning a frozen snapshot - the one failure mode a time-travel read
# must not have. Compared against the NORMALIZED (lowercase) name.
#
# `current` and `previous` are answered by the read path and surfaced as virtual
# tags (see `virtual_tags`). `last` and `head` are not answered by anything: they
# are reserved because they are what a person reaches for when they mean the
# pointer, and a real tag holding one of those words would answer a
# pointer-shaped question with a snapshot frozen at the moment it was created.
# Reserving a word costs nothing; taking it back after someone has scripted
# against it costs a migration.
RESERVED_TAG_NAMES = frozenset({"current", "previous", "last", "head"})

# Names the read path USED to answer and no longer does. `latest` was renamed to
# `current`; the rename is a hard cutover, so `VERSION AS OF latest` must fail.
#
# Retired is not the same as free. If `latest` were merely dropped from the
# reserved set, the first person to create a tag by that name would make the old
# spelling resolve again - to one frozen snapshot, forever. That is a silent
# wrong answer where the cutover promised a loud failure, so the word stays
# unavailable and the error says why.
RETIRED_TAG_NAMES = frozenset({"latest"})

# Reserved names the read path resolves to a real snapshot, and which are shown
# alongside real tags in a snapshot listing. Both are RESERVED, so no stored tag
# can ever collide with one.
VIRTUAL_TAG_NAMES = ("current", "previous")

# A tag name is a SQL identifier: a letter, then letters, digits or
# underscores. No dots (they are the catalog's own separator) and no hyphens.
_TAG_NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")

# Prefix on every constraint name inference generates. Not decoration: it is
# what tells a reader looking at a DROP CONSTRAINT statement that the name was
# machine-made, and it keeps generated names in their own space so one can
# never collide with a name a person chose.
INFERRED_CONSTRAINT_PREFIX = "inferred_"


def relationship_pair_digest(
    column: str,
    references_collection: str,
    references_dataset: str,
    references_column: str,
) -> str:
    """A stable 16-hex identity for one directed column pair.

    THE PAIR, NOT THE NAME, is what inference and rejection both key on. A
    constraint name is a handle a person or a generator chose; the pair is the
    claim being made. Keying on the name would let the next run re-propose a
    rejected pair under a new name, and would let a second run duplicate a
    proposal the first already wrote.

    The near dataset is NOT part of the digest - the digest is only ever used
    inside that dataset's own subcollections, so including it would add a
    constant. The workspace is absent for the same reason, and because a
    relationship cannot cross one.

    Case is normalised because column and dataset names are not case-sensitive
    here, and the two sides of a comparison come from different places - the
    parser's tokens on one, a stored document on the other.
    """
    payload = "\x00".join(
        part.casefold()
        for part in (column, references_collection, references_dataset, references_column)
    )
    return hashlib.blake2b(payload.encode("utf-8"), digest_size=8).hexdigest()


def _keyed(rows: Iterable[dict], column: str | None) -> bool:
    """Whether any of these constraints is declared on `column`."""
    return any((row.get("column") or "").casefold() == (column or "").casefold() for row in rows)


def _raised_cardinality(cardinality: str, has_unique_key: bool) -> dict:
    """The cardinality fields of a foreign key whose statement or proposal said `cardinality`.

    A unique key on the near column makes many-to-one one-to-one. That is written onto the
    relationship, not worked out by readers: odata.opteryx and jobs.opteryx read these
    documents themselves. `cardinality-without-key` is what dropping the key goes back to,
    and is None where no key changed it - so a row stored as one-to-one on its own account
    is never lowered.
    """
    raised = has_unique_key and cardinality == "many_to_one"
    return {
        "cardinality": "one_to_one" if raised else cardinality,
        "cardinality-without-key": cardinality if raised else None,
    }


def generated_constraint_name(
    column: str,
    references_collection: str,
    references_dataset: str,
    references_column: str,
) -> str:
    """The constraint name inference gives one proposed pair.

    STABLE ACROSS RUNS, because the document id IS the constraint name and
    uniqueness is Firestore's: a second run over unchanged data must land on
    the same id and update that document, not write a second one beside it.
    So the name is a pure function of the pair and carries no timestamp, no
    score and no run id.

    Readable head, unique tail. The near column name is carried in clear
    because the name appears in the `DROP CONSTRAINT` an owner may type, and
    `inferred_a3f19c2b04e7d518` tells them nothing about what they are
    dropping; the digest is what actually makes it unique, since the column
    name alone collides as soon as one column is proposed against two targets.

    Sanitised to the identifier grammar the rest of this catalog uses - a
    column name may contain characters a constraint name may not.
    """
    stem = re.sub(r"[^A-Za-z0-9_]", "_", column or "")[:48].strip("_")
    digest = relationship_pair_digest(
        column, references_collection, references_dataset, references_column
    )
    if not stem:
        return f"{INFERRED_CONSTRAINT_PREFIX}{digest}"
    return f"{INFERRED_CONSTRAINT_PREFIX}{stem}_{digest}"


# Longest accepted tag name, in characters.
MAX_TAG_NAME_LENGTH = 128

# The only trigger kind in v1: re-run a materialized view's defining SQL when
# the dataset carrying the trigger takes a user-created commit.
MV_REFRESH_TRIGGER_KIND = "materialized_view_refresh"
# Trigger kind for a task run. Defined here beside the refresh kind, and
# imported by `trigger_firing`, so the creation gate and the firing path cannot
# disagree about which triggers carry an identity of their own.
TASK_TRIGGER_KIND = "task"

# THE EVENT AXIS. `kind` says what a trigger RUNS (a task, a refresh); the
# event says what FIRES it, and the two are independent. A commit trigger is
# held by the dataset whose commits fire it. A schedule or signal trigger has
# no dataset - a clock tick and an inbound signal happen to nothing in the
# catalog - so it is held by the task it fires, in a `triggers` subcollection
# under the task document. Records written before the axis existed carry no
# `event-kind` and are commit triggers; readers treat a missing value as one.
COMMIT_EVENT_KIND = "commit"
SCHEDULE_EVENT_KIND = "schedule"
SIGNAL_EVENT_KIND = "signal"
TRIGGER_EVENT_KINDS = frozenset({COMMIT_EVENT_KIND, SCHEDULE_EVENT_KIND, SIGNAL_EVENT_KIND})

# What holds a triggers subcollection. Every trigger method takes a
# `holder_kind` and defaults to the dataset, so the commit path and every
# caller written before task-held triggers existed are unchanged.
DATASET_HOLDER = "dataset"
TASK_HOLDER = "task"
TRIGGER_HOLDER_KINDS = frozenset({DATASET_HOLDER, TASK_HOLDER})

# The window parameters a task statement may consume, as the engine names them
# (`WINDOW_PARAMETERS` in opteryx's planner). Matched on the statement TEXT
# because the catalog does not parse SQL; a `:parent_version` inside a string
# literal would count, which errs toward refusing to arm, the safe direction.
WINDOW_PARAMETER_PATTERN = re.compile(r":(parent_version|current_version)\b")

# The floor between two firings of ONE trigger, in seconds, for a trigger
# registered without one being named. Applied at creation and written onto the
# record - never read as a fallback at fire time. A trigger document with no
# `minimum-interval-seconds` predates the field and fires on every commit exactly as
# it always has, so the default reaches new triggers and nothing that exists.
#
# The floor is a THROTTLE: the first commit in a burst fires, and commits inside
# the interval after it do not. It is per trigger, not per target - a view with
# two sources has two triggers, each with its own floor - and the coalescing of
# what does get through stays with jobs' dedup window.
DEFAULT_MINIMUM_INTERVAL_SECONDS = 120


def _validate_minimum_interval(value) -> int:
    """`minimum-interval-seconds` is a non-negative integer; 0 means no floor."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(
            "minimum_interval_seconds must be a non-negative integer number of seconds "
            f"(0 disables the floor), not {value!r}"
        )
    return value


@dataclass(frozen=True)
class ScheduleTickClaim:
    """What `claim_schedule_tick` decided, and what `release_schedule_tick`
    needs to undo it.

    `granted` is whether this tick may fire. `previous_due_ms` is the due
    instant that was claimed - what a release puts back - and `next_due_ms` is
    where the record was advanced to. `skipped_occurrences` is how many firing
    instants fell between the claimed one and now: zero on a clock that is
    keeping up, and the size of the outage otherwise. A missed slot fires ONCE;
    the count goes in the audit record so the outage is visible where someone
    looks for the runs that did not happen.
    """

    granted: bool
    previous_due_ms: int | None
    next_due_ms: int | None
    skipped_occurrences: int = 0


@dataclass(frozen=True)
class TriggerFireClaim:
    """What `claim_trigger_fire` decided, and what `release_trigger_fire` needs
    to undo it.

    `granted` is whether this fire may proceed. `at_ms` is this claim's own
    stamp when granted, and the standing stamp that refused it otherwise.
    `previous_ms` is what the record held before a granted claim - what a
    release puts back - and `interval_seconds` is the floor that was applied.
    """

    granted: bool
    at_ms: int
    previous_ms: int | None
    interval_seconds: int


# Value of a dataset document's `dataset-type` field marking it as the backing
# table of a materialized view. Plain datasets have no `dataset-type` field.
MATERIALIZED_VIEW_TYPE = "materialized_view"

# Workspace `$properties` flag: when on, this workspace's datasets may not be
# copied into a *different* workspace by an automated, repeating copy
# (materialized view refresh, CTAS). See `OpteryxCatalog.enforce_egress_policy`
# for what that does and does not stop.
EGRESS_PROTECTION_PROPERTY = "egress_protection"

# Workspace `$properties` field: the objects this workspace has SANCTIONED to
# copy its data out despite `egress_protection` - the SECURE flag. A map of
# fully-qualified object identifier to
# `{"destinations": [...], "secured-by": ..., "secured-at-ms": ...}`.
#
# It lives under the SOURCE workspace, and that placement is the whole design.
# A flag stored on the object would be set by whoever may edit the object, which
# is the party the protection protects AGAINST - self-granting, and the rule
# becomes advisory. A handle only ever writes its own workspace's properties
# (`set_workspace_properties` has the same constraint for the same reason), so
# "only the source may sanction this" is enforced by where the bytes live rather
# than by a check someone can forget to make.
#
# `destinations` is a list of WORKSPACE names, and it is pinned deliberately: a
# task's `writes` can be changed by redefining it, so an exemption naming only
# the object would follow that redefinition into a workspace its source never
# agreed to.
SECURE_OBJECTS_PROPERTY = "secure_objects"

# Workspace `$properties` flag: when on, the workspace itself cannot be deleted.
DELETION_PROTECTION_PROPERTY = "deletion_protection"

# Workspace `$properties` flag: whether this workspace appears in dataset
# LISTINGS - the OData service document, and through it every catalog tree and
# picker drawn from it. Off means "readable, but not worth putting in front of
# everyone": a library namespace like `samples`, whose five scale factors of
# TPC-H would otherwise be forty datasets in the catalog of every account on
# the platform, forever, to be forked once.
#
# IT IS NOT A PERMISSION, and the difference matters because someone will
# reach for it as one. Nothing here changes who may read a dataset: an unlisted
# workspace is queryable by name, appears in `information_schema`, and is named
# in provenance and fork relationships exactly as any other. Access is decided
# by grants, in opteryx-access, and only there.
#
# Default ON, like the two guards above, but for the opposite reason. Theirs is
# fail-closed: unset means protect. This one fails toward the STATUS QUO -
# listing is what every workspace has always done, and the failure modes are
# not symmetric. An unlisted workspace that shows up is clutter; a listed one
# that vanishes is a person's data disappearing out of their catalog.
LISTED_PROPERTY = "listed"


@dataclass(frozen=True)
class EgressRefusal:
    """One source workspace refusing to let a copy of its data leave.

    Returned by `OpteryxCatalog.egress_verdict`, which reports EVERY refusal
    rather than stopping at the first, so a caller can tell someone all the
    workspaces they have to clear instead of one per attempt.

    The wording lives here, in one place, because both shapes of the gate use
    it: `enforce_egress_policy` raises with `str(refusal)`, and a caller
    composing its own message reads `workspace` and `remediation` off it.
    """

    workspace: str
    destination: str
    operation: str
    # The object doing the copying, when the copy has one - a task, a
    # materialized view. Lets the remediation name the exact SECURE statement
    # rather than a template. None for an anonymous copy (a hand-typed CTAS).
    secured: str | None = None

    @property
    def remediation(self) -> str:
        """The statements that clear this refusal - both run against the SOURCE.

        Two, and the narrow one is named first. `SET egress_protection TO OFF`
        unlocks every copy out of the workspace for everyone; `SET SECURE`
        sanctions this one object into this one destination and leaves the lock
        on for everything else. Someone reading this message is usually trying to
        get one pipeline through, and should be handed the key to one door before
        the key to the building.
        """
        if self.secured:
            narrow = (
                f"ALTER WORKSPACE {self.workspace} SET SECURE {self.secured} TO {self.destination}"
            )
        else:
            narrow = (
                f"ALTER WORKSPACE {self.workspace} SET SECURE <object> TO {self.destination} "
                "(for a task or materialized view)"
            )
        return (
            f"{narrow}, or clear it for every copy with "
            f"ALTER WORKSPACE {self.workspace} SET {EGRESS_PROTECTION_PROPERTY} TO OFF."
        )

    def __str__(self) -> str:
        return (
            f"Cannot {self.operation}: it would copy data out of workspace "
            f"'{self.workspace}' into '{self.destination}', and "
            f"'{self.workspace}' restricts egress. Sanction it with {self.remediation}"
        )


def _guard_is_on(properties: dict, name: str) -> bool:
    """Read a workspace guard flag, which is ON unless explicitly turned off.

    Both guards (`deletion_protection`, `egress_protection`) are tri-state and
    default to protecting: unset means ON, and so does a workspace with no
    `$properties` document at all. A workspace is born protected and stays that
    way until someone deliberately writes the flag off - the states that mean
    "nobody has decided yet" resolve to the safe answer, not the permissive one.

    Only an explicit falsey value turns a guard off. That is what the engine
    writes for `... TO OFF` / `TO FALSE` (`_parse_boolean_workspace_property`
    stores a real bool), and it means an unrecognised value left by hand -
    the string "OFF", say - keeps the guard on rather than silently clearing
    it. Fail-closed is the right way for a default-on flag to be wrong.

    `None` reads as unset, matching `set_workspace_properties`, where writing
    None is how a property is removed.
    """
    value = properties.get(name)
    if value is None:
        return True
    return bool(value)


def _borrowed_paths(entries) -> frozenset:
    """Every file a fork's borrowed entries name - data files and delete vectors.

    The exemption a clone or resync hands `truncate_and_add_files`: these are
    outside the fork's own location by design (docs/design/FORKS_DESIGN.md S5.2), and they
    are safe to admit because they came from the upstream manifest this catalog
    read and pinned, not from a caller.
    """
    paths = set()
    for entry in entries:
        for key in ("file_path", "delete_file_path"):
            if entry.get(key):
                paths.add(entry[key])
    return frozenset(paths)


def _core_type_to_stored(column_type: Any) -> tuple:
    """Map an Opteryx ``ColumnType`` to ``(type_name, element_type, precision, scale)``.

    ``type_name`` is the EXACT type string — ``str(ColumnType)`` — which is what
    ``parse_column_type`` reads back unchanged: ``IPV4``, ``UINT32``, ``INT8``,
    ``FLOAT32``, ``TIMESTAMP[ms]``, ``DECIMAL(10, 2)``, ``ARRAY<VARCHAR>``.

    It used to store the dispatch CATEGORY name, which is lossy in the direction
    that silently WIDENS and cannot be detected downstream: IPv4's category is
    INTEGER (deliberately — that is what makes ordering, grouping and joins run
    on the raw uint32), and so is every unsigned and narrow width's, so IPV4,
    UINT32, UINT64 and INT8 all persisted as ``INTEGER`` and came back as a
    signed INT64. A stored address then rendered as a number, and an unsigned
    column silently became signed.

    ``precision``/``scale``/``element_type`` stay populated alongside it. They are
    redundant with the parameterized name now, but they are separate stored
    columns other readers consume, and the engine's reader still falls back to
    them for the bare ``DECIMAL``/``ARRAY`` spellings written before this.
    """
    if column_type is None:
        return ("VARCHAR", None, None, None)

    type_name = str(column_type)
    category = column_type.category.name
    if category == "DECIMAL":
        logical = column_type.logical
        precision = getattr(logical, "precision", None) if logical is not None else None
        scale = getattr(logical, "scale", None) if logical is not None else None
        return (type_name, None, precision, scale)
    if category == "ARRAY":
        element = column_type.element
        element_name = element.category.name if element is not None else None
        return (type_name, element_name, None, None)
    return (type_name, None, None, None)


def _stored_columns_of(schema: Any):
    """`(name, quartet)` per column when `schema` is already in stored spelling.

    None when it is not, so the caller falls through to the duck-typed shapes.
    A caller holding `{"name": "source_ip", "type": "IPV4"}` has said everything
    this method needs; the only work left is filling in the parameters that the
    name already carries, so `DECIMAL(10, 2)` still stores a precision and a
    scale and `ARRAY<VARCHAR>` still stores an element type.

    An explicit `precision`, `scale` or `element-type` on the column wins over
    the parsed one. A caller that spelled them out means them, and evolution
    hands back stored dicts that carry exactly those keys.
    """
    columns = schema.get("columns") if isinstance(schema, dict) else schema
    if not isinstance(columns, (list, tuple)):
        return None
    if not all(isinstance(column, dict) and "name" in column for column in columns):
        return None
    if not columns:
        return []

    out = []
    for column in columns:
        declared = column.get("type")
        type_name, element_type, precision, scale = _parse_stored_type(declared)
        out.append(
            (
                column["name"],
                (
                    type_name,
                    column.get("element-type", element_type),
                    column.get("precision", precision),
                    column.get("scale", scale),
                ),
            )
        )
    return out


def _parse_stored_type(declared: Any) -> tuple:
    """Split a stored type name into the quartet the column document holds.

    The name is authoritative and is stored unchanged - `parse_column_type` on
    the engine side reads it back whole. What is pulled out of it is only the
    redundant copies other readers consume.
    """
    if declared is None:
        return ("VARCHAR", None, None, None)
    name = str(declared).strip()
    upper = name.upper()
    if upper.startswith("DECIMAL(") and name.endswith(")"):
        parameters = name[name.index("(") + 1 : -1].split(",")
        if len(parameters) == 2:
            try:
                return (name, None, int(parameters[0].strip()), int(parameters[1].strip()))
            except ValueError:
                # A name we cannot read the parameters out of is still a name.
                # Storing it whole and leaving the copies empty is better than
                # refusing a dataset over the redundant half of the record.
                return (name, None, None, None)
        return (name, None, None, None)
    if upper.startswith("ARRAY<") and name.endswith(">"):
        return (name, name[name.index("<") + 1 : -1].strip() or None, None, None)
    return (name, None, None, None)


# The `purpose` type of a column that holds an embedding of another column
# (opteryx-core docs/RAG_EMBEDDING_COLUMN_DESIGN.md). The engine leaves such a
# column out of `SELECT *` because of this purpose; the catalog stores no
# separate visibility flag.
VECTOR_INDEX_PURPOSE = "vector_index"

# The two dataset properties `declare_embedding_column` sets alongside the
# column; `unset_dataset_property` refuses them while that column exists.
_EMBEDDING_PROPERTIES = frozenset({"embedding_column", "embedding_identity"})


def _vector_dimension(type_name: str) -> int | None:
    """n for a stored ``VECTOR(n)`` - the spelling ``str(ColumnType)`` writes and
    opteryx-core's ``parse_column_type`` reads back - else None. Bare
    ``VECTOR`` (what a Morsel-derived schema stores, having no dimension to
    write) is None: it does not say how wide the vector is."""
    name = str(type_name).strip()
    if not (name.upper().startswith("VECTOR(") and name.endswith(")")):
        return None
    try:
        n = int(name[name.index("(") + 1 : -1].strip())
    except ValueError:
        return None
    return n if n > 0 else None


def _expand_column_type(column: dict) -> dict:
    """Resolve a ``column_type`` key into the stored ``type``/``element-type``/
    ``precision``/``scale`` quartet.

    Schema evolution (``alter_dataset_schema``) is handed columns by the query
    engine, which holds Opteryx ``ColumnType`` objects, not the catalog's stored
    spelling. Converting here rather than at the caller keeps
    ``_core_type_to_stored`` the single place that mapping happens - a caller
    that spelled a type itself would drift from what ``CREATE TABLE`` writes for
    the identical column.

    A column that already carries an explicit ``type`` is passed through
    untouched, so a caller with a stored dict in hand does not have to
    round-trip it through a ``ColumnType``.
    """
    if "column_type" not in column:
        return column
    resolved = {k: v for k, v in column.items() if k != "column_type"}
    type_name, element_type, precision, scale = _core_type_to_stored(column["column_type"])
    resolved["type"] = type_name
    resolved["element-type"] = element_type
    resolved["precision"] = precision
    resolved["scale"] = scale
    return resolved


# draken physical type name (DrakenType.name, from Morsel.schema) -> the name to
# STORE. Every entry must be a spelling opteryx's parse_column_type reads back,
# which is why this is not simply `DrakenType.name`: DATE32, TIMESTAMP64, TIME32,
# TIME64 and VECTOR_FP16 do not parse, and a stored name that does not parse
# falls through the reader to its VARCHAR default — a timestamp column silently
# becoming a string, which is worse than the widening this change fixes.
#
# The EXACT widths map to themselves. That is the whole point: they used to
# collapse to INTEGER/FLOAT, so a UINT32 column read back signed and 64-bit.
#
# The rest keep the category spelling they always had, because a Morsel's schema
# exposes only the physical tag — no DECIMAL precision/scale, no VECTOR
# dimension, no TIMESTAMP unit — so there is nothing more exact to write. The
# reader's parameter-aware branches handle those bare names, as they always did.
_DRAKEN_STORED_NAME = {
    "INT8": "INT8",
    "INT16": "INT16",
    "INT32": "INT32",
    "INT64": "INT64",
    "UINT8": "UINT8",
    "UINT16": "UINT16",
    "UINT32": "UINT32",
    "UINT64": "UINT64",
    "FLOAT32": "FLOAT32",
    "FLOAT64": "FLOAT64",
    "DECIMAL": "DECIMAL",
    "DECIMAL128": "DECIMAL",
    "DATE32": "DATE",
    "TIMESTAMP64": "TIMESTAMP",
    "TIME32": "TIME",
    "TIME64": "TIME",
    "INTERVAL": "INTERVAL",
    # BOOL, not BOOLEAN — BOOL is the canonical spelling opteryx-core's
    # `_NAME_TO_PHYSICAL` resolves directly; BOOLEAN only still reads back
    # because `_SQL_NAME_ALIASES` keeps the older spelling alive for schemas
    # persisted before the rename.
    "BOOL": "BOOL",
    "VARCHAR": "VARCHAR",
    "NVARCHAR": "NVARCHAR",
    "VARBINARY": "VARBINARY",
    "VARIANT": "VARIANT",
    "ARRAY": "ARRAY",
    "NULL": "NULL",
    "VECTOR_FP16": "VECTOR",
}


def _morsel_type_to_stored(dtype: Any) -> tuple:
    """Map a draken ``DrakenType`` (from ``Morsel.schema``) to
    ``(type_name, element_type, precision, scale)``.

    This is the write/create path (a Morsel's schema is being persisted), so
    draken's physical type tag is used directly — no opteryx-core or pyarrow
    involved. ``type_name`` uses the same category names as
    :func:`_core_type_to_stored`.

    ``Morsel.schema`` only exposes the physical type tag, not parameterization
    (DECIMAL precision/scale, ARRAY element type), so those fall back to the
    same defaults used on read (see ``dataset.py``'s ``_stored_type_display``).
    """
    name = getattr(dtype, "name", str(dtype))
    stored = _DRAKEN_STORED_NAME.get(name, "VARCHAR")
    if stored == "DECIMAL":
        return ("DECIMAL", None, 38, 9)
    if stored == "ARRAY":
        return ("ARRAY", "VARIANT", None, None)
    return (stored, None, None, None)


_SNAPSHOT_SUMMARY_KEYS = (
    "added-data-files",
    "added-files-size",
    "added-records",
    "deleted-data-files",
    "deleted-files-size",
    "deleted-records",
    "total-data-files",
    "total-files-size",
    "total-records",
)


def _virtual_tag_row(name: str, snapshot_id: int, comment: str) -> dict:
    """A computed tag in the same shape `list_tags` returns for a stored one.

    Carries the keys a consumer reads off a real tag, so a listing can hold both
    kinds without special-casing every field access, plus `virtual: True` for the
    one thing that must never be confused: these are not stored, cannot be
    dropped, and pin nothing against expiry.

    `created-by` and `created-at-ms` are explicitly None rather than absent -
    nobody created these, and the honest answer to "who made this tag?" is
    nobody, not a missing key that reads as a lost value.
    """
    return {
        "name": name,
        "snapshot-id": int(snapshot_id),
        "virtual": True,
        "created-by": None,
        "created-at-ms": None,
        "comment": comment,
    }


def _snapshot_to_document(snapshot: Snapshot) -> dict:
    """The canonical Firestore document for one snapshot.

    BOTH writers of a snapshot document — `save_snapshot` and
    `save_dataset_metadata`'s upsert loop — MUST serialize through here.
    They write the SAME document id with `.set()`, which REPLACES the
    document rather than merging it, so any field one writer omits is
    silently ERASED by the other.

    They previously carried different field sets, and `save_dataset_metadata`
    runs last in every write path (`SimpleDataset.append`/`overwrite`/
    `truncate`/`refresh_manifest` all call `save_snapshot` then
    `save_dataset_metadata`), so the two fields only `save_snapshot` wrote —
    `operation-type` and `parent-snapshot-id` — were written and then wiped
    on every commit. Every snapshot in the catalog therefore read back with
    `operation_type=None` and no parent link: an append, a compaction and a
    statistics refresh were indistinguishable after the fact, and the
    snapshot ancestry chain was never persisted at all. The asymmetry cut
    both ways — `user-created` existed only in `save_dataset_metadata`, so
    any path where `save_snapshot` ran last would erase that instead.
    The compactor that pre-dated `compaction_commit` called only
    `save_dataset_metadata`, so its snapshots never recorded an operation type
    even once.

    `_snapshot_from_dict` is the reader; every key it looks for must be
    produced here. Keep the three in step. The provenance keys (the receipt,
    PROVENANCE_DESIGN.md S2.1) come through `provenance_document_fields`, which
    is shared with the reader so they cannot drift - and which OMITS a receipt
    that was never reported rather than writing null, so absent stays absent.
    """
    summary = dict(snapshot.summary or {})
    for key in _SNAPSHOT_SUMMARY_KEYS:
        summary.setdefault(key, 0)

    return {
        **provenance_document_fields(snapshot),
        "snapshot-id": snapshot.snapshot_id,
        "timestamp-ms": snapshot.timestamp_ms,
        "manifest": snapshot.manifest_list,
        "commit-message": getattr(snapshot, "commit_message", "") or "",
        "schema-id": getattr(snapshot, "schema_id", None),
        "summary": summary,
        "author": getattr(snapshot, "author", None),
        "sequence-number": getattr(snapshot, "sequence_number", None),
        "user-created": getattr(snapshot, "user_created", None),
        "operation-type": getattr(snapshot, "operation_type", None),
        "parent-snapshot-id": getattr(snapshot, "parent_snapshot_id", None),
    }


_PARQUET_ENGINE_HELP = (
    "opteryx-catalog needs `rugo` to read and write Parquet, and it could not be "
    "imported. Install it directly:\n"
    "    pip install 'opteryx-catalog[parquet]'   (or: pip install rugo)\n"
    "or install opteryx-core, whose wheel bundles a matching rugo:\n"
    "    pip install opteryx-core\n"
    "If rugo IS installed, check that the separately published `draken` "
    "distribution is not installed alongside it: rugo vendors its own draken and "
    "pip overwrites those files, which breaks the import at the C ABI level."
)


def _require_parquet_engine() -> None:
    """Fail fast, with install guidance, when the Parquet engine is unusable.

    rugo is an optional dependency and every import of it in this package is
    function-local, so without this check a missing (or ABI-broken) rugo only
    surfaces deep inside a write or a manifest read, as a bare ImportError from
    a module the caller has never heard of.
    """
    try:
        import rugo.parquet  # noqa: F401
    except Exception as err:  # ImportError, or a draken ABI ValueError
        raise ImportError(f"{_PARQUET_ENGINE_HELP}\n\nImport failed with: {err!r}") from err


# Dataset-document keys a commit does NOT own: other methods write them, and the
# commit's whole-document `set()` must hand back what it read, in the same
# transaction, rather than erase them. `_dataset_document` is built from a
# DatasetMetadata loaded earlier, and these are not (or not reliably) on it:
#
#   next-field-id   - the never-reuse counter for field ids, advanced by
#                     `create_dataset` and schema evolution. Erasing it made the
#                     next schema change fall back to "highest id + 1", which
#                     hands a dropped highest-id column's id to a new column -
#                     and manifest statistics are keyed by field id.
#   locked-by,      - the dataset lock. A commit erased it, silently unlocking
#   locked-at-ms      a dataset two people had agreed not to change.
#
#   sort-orders,      - owned by their field-level setters,
#   maintenance-policy  `update_dataset_sort_order` and
#                       `update_dataset_maintenance_policy`. Written from the
#                       committer's loaded copy, a setter call that landed
#                       between that load and the commit was silently reverted.
#                       `_dataset_document` no longer writes them; creation
#                       writes them explicitly (`create_dataset`,
#                       `create_dataset_with_files`).
#
#   properties        - `set_dataset_property` (and schema evolution's
#                       `properties.<name>` updates). A commit that means to
#                       set keys passes them as `set_properties`, and they are
#                       merged onto the STORED map inside the transaction
#                       (`_carry_unowned_keys`) - never the loaded copy.
#   description,      - `update_dataset_description`.
#   describer
#   suspended-at-ms,  - `set_materialized_view_suspended`.
#   suspended-by
#
# A key in this list is carried ONLY when the commit's document does not set it
# itself; `next-field-id` is the exception that takes the larger of the two, so
# a writer can advance the counter but never move it back.
_COMMIT_CARRIED_DATASET_KEYS = (
    "next-field-id",
    "locked-by",
    "locked-at-ms",
    "sort-orders",
    "maintenance-policy",
    "properties",
    "description",
    "describer",
    "suspended-at-ms",
    "suspended-by",
)


def _carry_unowned_keys(
    stored_doc,
    document: dict,
    set_properties: dict | None = None,
    unset_properties: tuple = (),
) -> dict:
    """`document` plus the `_COMMIT_CARRIED_DATASET_KEYS` from `stored_doc`, the
    copy read in the same transaction as the write.

    `set_properties` are the property keys THIS commit sets on purpose
    (`SimpleDataset.commit_schema_only`): merged on top of the stored map, so a
    key another writer set since this commit loaded the dataset survives.
    `unset_properties` are the keys THIS commit removes on purpose
    (`drop_embedding_column`), taken out of that same stored map."""
    if not stored_doc.exists:
        return document
    stored = stored_doc.to_dict() or {}
    carried = dict(document)
    if set_properties or unset_properties:
        merged = {**(stored.get("properties") or {}), **(set_properties or {})}
        carried["properties"] = {k: v for k, v in merged.items() if k not in unset_properties}
    for key in _COMMIT_CARRIED_DATASET_KEYS:
        if key not in stored:
            continue
        if key not in carried:
            carried[key] = stored[key]
        elif key == "next-field-id":
            ours, theirs = carried[key], stored[key]
            if isinstance(ours, int) and isinstance(theirs, int):
                carried[key] = max(ours, theirs)
    return carried


def _refuse_resurrection(stored_doc, document: dict) -> None:
    """Refuse a whole-document save to a dataset document that no longer exists.

    Every dataset document is written first by `create_dataset`, so a save that
    finds none was built from a dataset loaded before it was renamed or dropped.
    Writing it would bring the old name back carrying the SAME `location` as the
    renamed dataset - and that ghost's expiration, seeing only its own snapshot,
    would quarantine and then delete every file the renamed dataset writes after
    (docs/design/RENAME_METADATA_ONLY_DESIGN.md).
    """
    if not stored_doc.exists:
        raise DatasetNotFound(
            f"Dataset not found: {document.get('collection')}.{document.get('name')} - "
            "it was renamed or dropped after this metadata was loaded. Nothing was saved."
        )


def _graph_strings(value: Any, what: str) -> list[str]:
    if not isinstance(value, (list, tuple)) or not all(isinstance(v, str) for v in value):
        raise ValueError(f"{what} must be a list of strings, got {value!r}")
    return list(value)


def _graph_element(element: dict, edge: bool, vertex_names: frozenset | None) -> dict:
    """One element table, from the binder's rendering to the stored shape.

    The binder renders properties as `(column, name)` pairs and each endpoint as
    a `(key, vertex, references)` triple. Firestore refuses an array directly
    inside an array, so pairs and triples become maps here; a list of strings
    inside a map inside an array is fine.
    """
    # Every malformed shape is a ValueError, type or not: one refusal for "this
    # is not a graph definition", as `create_property_graph` documents.
    if not isinstance(element, dict):
        raise ValueError(f"an element table must be a dict, got {element!r}")  # noqa: TRY004
    name, label = element.get("name"), element.get("label")
    if not isinstance(name, str) or not isinstance(label, str):
        raise ValueError(f"an element table needs a string name and label, got {element!r}")  # noqa: TRY004
    properties = []
    for pair in element.get("properties") or []:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise ValueError(f"`{name}` property must be a (column, name) pair, got {pair!r}")
        column, alias = _graph_strings(pair, f"`{name}` property")
        properties.append({"column": column, "name": alias})
    stored = {
        "name": name,
        "label": label,
        # Parts, not a dotted string: a collection may itself be dotted, and a
        # reader linking to the table's page needs to know where it splits.
        "relation": _graph_strings(element.get("relation"), f"`{name}` relation"),
        "key": _graph_strings(element.get("key"), f"`{name}` key"),
        "properties": properties,
    }
    if not edge:
        return stored
    for end in ("source", "destination"):
        triple = element.get(end)
        if not isinstance(triple, (list, tuple)) or len(triple) != 3:
            raise ValueError(
                f"edge `{name}` {end} must be (key, vertex, references), got {triple!r}"
            )
        key, vertex, references = triple
        # None: the graph includes others, and the vertex may be one of theirs.
        if vertex_names is not None and vertex not in vertex_names:
            # The one cross-reference a reader relies on to draw the edge at all.
            raise ValueError(f"edge `{name}` {end} names `{vertex}`, which is not a vertex table")
        stored[end] = {
            "vertex": vertex,
            "key": _graph_strings(key, f"edge `{name}` {end} key"),
            "references": _graph_strings(references, f"edge `{name}` {end} references"),
        }
    return stored


def _property_graph_elements(vertex_tables: list, edge_tables: list, includes: list) -> dict:
    """The `vertex-tables` / `edge-tables` / `includes` fields of a property graph record.

    `includes` are the full names of the graphs this one INCLUDES. Their element
    tables are not copied here: they are read from those graphs when this one is,
    so an edge of this graph may end on a vertex table that is one of theirs.

    This is the engine's bound definition, re-shaped for Firestore and checked
    only as far as a reader depends on it (strings where strings are expected,
    every endpoint naming a vertex table of this graph). Column existence, key
    validity, and name/label uniqueness are the binder's job and are not
    repeated here - the catalog has no schema to check them against.
    """
    includes = _graph_strings(includes, "includes")
    if not isinstance(vertex_tables, (list, tuple)) or not (vertex_tables or includes):
        raise ValueError("a property graph needs at least one vertex table")
    if not isinstance(edge_tables, (list, tuple)):
        raise ValueError(f"edge_tables must be a list, got {edge_tables!r}")  # noqa: TRY004
    vertices = [_graph_element(v, False, frozenset()) for v in vertex_tables]
    vertex_names = None if includes else frozenset(v["name"] for v in vertices)
    return {
        "vertex-tables": vertices,
        "edge-tables": [_graph_element(e, True, vertex_names) for e in edge_tables],
        "includes": includes,
    }


class OpteryxCatalog(SecretsMixin, Metastore):
    """Firestore-backed Metastore implementation.

    Terminology: catalog -> workspace -> collection -> dataset|view

    Stores dataset documents under the configured workspace in Firestore.
    Snapshots are stored in a `snapshots` subcollection under each
    dataset's document. Parquet manifests are written to GCS under the
    dataset location's `metadata/manifest-<snapshot_id>.parquet` path.

    The workspace must already exist: constructing a handle for an unknown
    workspace raises `WorkspaceNotFound` rather than provisioning one, so a
    mistyped name in a query can't create an empty workspace. Provisioning is
    explicit - pass `create_if_missing=True`.
    """

    # This is the store whose snapshot mechanics forking is built on: manifest
    # entries to borrow, and a fork registry that pins the snapshot they came
    # from against expiration. See `Metastore.supports_forking` for why no
    # external store may claim it.
    supports_forking: bool = True

    # The workspace catalog entry IS this store, so its record of a relation is
    # the dataset itself. See `Metastore.serves_catalog_records`.
    serves_catalog_records: bool = True

    def __init__(
        self,
        workspace: str,
        firestore_project: str | None = None,
        firestore_database: str | None = None,
        gcs_bucket: str | None = None,
        io: FileIO | None = None,
        include_deleted: bool = False,
        create_if_missing: bool = False,
        firestore_client: firestore.Client | None = None,
    ):
        # Before any Firestore work: a catalog handle whose Parquet engine is
        # missing can read metadata but fails on the first manifest touch, so
        # say so here rather than several calls later.
        _require_parquet_engine()
        # `workspace` is the configured catalog/workspace name
        self.workspace = workspace
        # Backwards-compatible alias: keep `catalog_name` for older code paths
        self.catalog_name = workspace
        # One client per process, not per handle: see `clients.py`. A caller
        # that already holds a client (a service with its own) may pass it.
        self.firestore_client = firestore_client or shared_firestore_client(
            firestore_project, firestore_database
        )
        # Kept so a handle can build a SIBLING handle for another workspace -
        # see `_catalog_for`. Without them the only cross-workspace reach is a
        # raw document ref, which is enough to read a `$properties` flag and
        # not enough to load a dataset with its manifests and history.
        self._firestore_project = firestore_project
        self._firestore_database = firestore_database
        self._sibling_catalogs: dict[str, OpteryxCatalog] = {}
        self._catalog_ref = self.firestore_client.collection(workspace)
        # Gate construction on the workspace existing. The $properties doc
        # records metadata for the workspace such as 'timestamp-ms',
        # 'author', 'billing-account-id', 'owner', and the lock fields below.
        #
        # Constructing a handle is a READ, not a provisioning step. Writing
        # $properties here for an unknown name is what makes the workspace
        # exist in Firestore (a collection is implied by its documents), so a
        # mistyped workspace name in a query used to silently conjure an empty
        # workspace. Provisioning is now opt-in via `create_if_missing`.
        #
        # `include_deleted` is now inert - kept only so existing callers
        # across other repos (billing.opteryx in particular) don't need a
        # coordinated signature change. It used to also gate construction on
        # 'deleted-at-ms', back when workspaces were soft-deleted with a
        # restore grace period; DROP WORKSPACE replaced that model with an
        # immediate, total drop (deletes this very doc, see drop_workspace())
        # and 'deleted-at-ms' is no longer written by anything. Leaving that
        # gate in blocked drop_workspace() itself from ever reaching a
        # workspace stuck with a legacy 'deleted-at-ms' from before this
        # change - the exact bug this comment replaces.
        #
        # The existence-check read is deliberately NOT under the same broad
        # `except Exception: pass` as the write below - a Firestore read
        # failure here is tolerated (conservative: don't fail catalog init on
        # transient Firestore errors, and don't claim a workspace is missing
        # when we simply couldn't look), but WorkspaceNotFound is a real
        # business-logic decision and must always propagate.
        props_doc = None
        try:
            props_ref = self._catalog_ref.document("$properties")
            props_doc = props_ref.get()
        except Exception as exc:  # noqa: BLE001 - Firestore client boundary
            # Deliberate, and explained above: a transient read failure must not
            # be reported as "workspace does not exist". `props_doc` staying None
            # routes past both of those decisions rather than guessing either.
            logger.debug("Workspace properties for %s unreadable (%s)", workspace, exc)
            props_doc = None

        self._note_binding(props_doc)

        if props_doc is not None and not props_doc.exists:
            if not create_if_missing:
                raise WorkspaceNotFound(f"Workspace does not exist: {workspace}")
            try:
                now_ms = int(time.time() * 1000)
                props_ref.set(
                    {
                        "timestamp-ms": now_ms,
                        "billing-account-id": None,
                        "owner": None,
                        "deleted-at-ms": None,
                        "deleted-by": None,
                        "locked-by": None,
                        "locked-at-ms": None,
                    }
                )
            except Exception as exc:  # noqa: BLE001 - Firestore client boundary
                # Be conservative: don't fail catalog initialization on Firestore errors
                logger.debug("Could not seed $properties for %s (%s)", workspace, exc)
        self.gcs_bucket = gcs_bucket
        self._storage_client = shared_storage_client() if gcs_bucket else None
        # Caches for immutable, version-addressed artifacts. Snapshots, schemas
        # and data files are write-once (a new write mints a new id), so caching
        # them by id is always correct: only the dataset doc's current-*-id
        # pointers are mutable, and those are re-read on every get_relation().
        self._snapshot_cache = {}  # (collection, name, snapshot_id) -> Snapshot
        self._schema_cache = {}  # (collection, name, schema_id) -> schema dict
        # Default to a GCS-backed FileIO when a GCS bucket is configured and
        # no explicit `io` was provided.
        if io is not None:
            self.io = io
        else:
            if gcs_bucket:
                from .iops.gcs import GcsFileIO

                self.io = GcsFileIO()
            else:
                self.io = FileIO()

    def _collection_ref(self, collection: str):
        """Alias for `_namespace_ref` using the preferred term `collection`.

        Do NOT change call signatures; this helper provides a clearer name
        for new code paths while remaining backwards-compatible.
        """
        return self._catalog_ref.document(collection)

    def _datasets_collection(self, collection: str):
        # Primary subcollection for datasets.
        return self._collection_ref(collection).collection("datasets")

    def _dataset_doc_ref(self, collection: str, dataset_name: str):
        return self._datasets_collection(collection).document(dataset_name)

    def _note_binding(self, props_doc) -> None:
        """Remember whether `$properties`, just read, binds the workspace to another catalog.
        Noted on every read of it, so a long-lived handle follows a change of binding."""
        if props_doc is None:
            self._external_tables = None
            return
        data = (props_doc.to_dict() or {}) if props_doc.exists else {}
        self._external_tables = bool(data.get("catalog"))

    @property
    def tables_are_external(self) -> bool:
        """Whether this workspace's tables live in the catalog it is bound to. The catalog
        entry then still holds the workspace's views, graphs, tasks and triggers."""
        if getattr(self, "_external_tables", None) is None:
            self.get_workspace_properties()
        return bool(self._external_tables)

    def _external_tables_collection(self, collection: str):
        return self._collection_ref(collection).collection(EXTERNAL_TABLES_SUBCOLLECTION)

    def _table_record_ref(self, collection: str, name: str):
        """The document a table's triggers, relationships and materialized-view registration
        hang off: its dataset document, or for a table in the bound catalog its
        `external-tables` one."""
        if self.tables_are_external:
            return self._external_tables_collection(collection).document(name)
        return self._dataset_doc_ref(collection, name)

    def _table_record_exists(self, collection: str, name: str) -> bool:
        """Whether there is a table to hang a record off, creating the record of an external
        one. Only the bound catalog knows if that table exists, and this handle cannot ask
        it: the engine has, before it calls."""
        reference = self._table_record_ref(collection, name)
        if reference.get().exists:
            return True
        if not self.tables_are_external:
            return False
        reference.set({"workspace": self.workspace, "collection": collection, "name": name})
        return True

    def _snapshots_collection(self, collection: str, dataset_name: str):
        return self._dataset_doc_ref(collection, dataset_name).collection("snapshots")

    def _views_collection(self, collection: str):
        return self._collection_ref(collection).collection("views")

    def _view_doc_ref(self, collection: str, view_name: str):
        return self._views_collection(collection).document(view_name)

    def _property_graphs_collection(self, collection: str):
        return self._collection_ref(collection).collection("property_graphs")

    def _property_graph_doc_ref(self, collection: str, graph_name: str):
        return self._property_graphs_collection(collection).document(graph_name)

    def name_holder(self, collection: str, name: str) -> str | None:
        """Which kind of object holds `collection.name`, or None if it is free.

        `workspace.collection.<object>` is one namespace. Datasets, views, tasks
        and property graphs are stored in separate subcollections, so nothing
        about the storage prevents the same name existing in all of them - this
        is what prevents it. A materialized view is a dataset carrying a type
        marker, so the dataset check covers it.
        """
        if self._dataset_doc_ref(collection, name).get().exists:
            return "dataset"
        if self._view_doc_ref(collection, name).get().exists:
            return "view"
        if self._task_doc_ref(collection, name).get().exists:
            return "task"
        if self._property_graph_doc_ref(collection, name).get().exists:
            return "property graph"
        return None

    def require_collection(self, collection: str) -> None:
        """Refuse to create a dataset in a collection that does not exist.

        A collection is a namespace with its own grants, made deliberately with
        `create_collection`. Firestore needs no parent document to write a
        child, so without this check a CREATE TABLE ... AS into a mistyped
        collection quietly founded it: datasets listed under a collection
        nobody created and nobody owns.

        Exists means the collection document exists OR something already lives
        under it. The second case is a collection founded that way before this
        check: `list_collections` lists it, and refusing new datasets in it now
        would break its users without protecting anyone.
        """
        doc_ref = self._collection_ref(collection)
        if doc_ref.get().exists:
            return
        if next(iter(doc_ref.collections()), None) is not None:
            return
        raise CollectionNotFound(
            f"Collection not found: {collection} - create it with CREATE COLLECTION first"
        )

    def assert_name_free(self, collection: str, name: str, kind: str) -> None:
        """Refuse `collection.name` if another KIND of object already holds it.

        The same-kind case is left to each creator, which knows whether it is a
        replace: this answers only "is this name someone else's".
        """
        holder = self.name_holder(collection, name)
        if holder is not None and holder != kind:
            raise NameInUse(
                f"{collection}.{name} already exists as a {holder}. Tables, views, tasks "
                "and property graphs share one namespace, so a name identifies exactly "
                "one of them - drop the existing object or choose another name."
            )

    def _task_parts(self, identifier: str | tuple) -> tuple[str, str]:
        """(collection, task) for a task name, qualified or not.

        Accepts `<collection>.<task>` and `<workspace>.<collection>.<task>`
        alike, because both spellings genuinely occur: a trigger records its
        target FULLY qualified, so the firing path hands one in with the
        workspace still attached, while a caller registering a task writes the
        short form. Both must resolve to the same document.

        Hand-rolling `identifier.split(".")` here instead is what made every
        trigger-fired run raise `TaskNotFound: opteryx.ops.compaction_log_ingest`
        in production - the name was right, the parser was not.
        """
        if isinstance(identifier, (tuple, list)):
            return identifier[0], identifier[1]
        return self._local_parts(identifier)

    def _tasks_collection(self, collection: str):
        return self._collection_ref(collection).collection(TASKS_SUBCOLLECTION)

    def _task_doc_ref(self, collection: str, task_name: str):
        return self._tasks_collection(collection).document(task_name)

    def _delete_subcollection(self, coll_ref) -> None:
        """Delete every document in a subcollection.

        Firestore does not cascade: deleting a document leaves its subcollections
        addressable but unreachable, so each one must be emptied explicitly.

        Listed in full before anything is deleted: a Firestore stream expires after
        300 s, and deleting one at a time inside it outlived that on a view with
        thousands of snapshots, leaving the drop half done (2026-12-26).
        """
        references = [coll_ref.document(doc.id) for doc in coll_ref.stream()]
        for start in range(0, len(references), DELETE_BATCH_SIZE):
            batch = self.firestore_client.batch()
            for reference in references[start : start + DELETE_BATCH_SIZE]:
                batch.delete(reference)
            batch.commit()

    def _name_location(self, identifier: str) -> str:
        """`gs://<bucket>/<workspace>/<collection>/<name>`: where a new dataset
        goes when nothing else is there (architect, 2026-11-02: the location is
        detached from the name - stored, never re-derived - but not forced to
        differ from it)."""
        collection, dataset_name = identifier.split(".")
        return f"gs://{self.gcs_bucket}/{self.workspace}/{collection}/{dataset_name}"

    def _mint_location(self) -> str:
        """A storage location no dataset has had and none will ever have.

        `gs://<bucket>/<workspace>/<uuid4 hex>`. Used only when a new dataset's
        name location is already in use (`_choose_location`): a dataset renamed
        away still owns the old name's prefix.
        """
        return f"gs://{self.gcs_bucket}/{self.workspace}/{uuid.uuid4().hex}"

    def _location_in_use(self, location: str) -> bool:
        """True when a live dataset in this workspace records `location`.

        Every collection is checked, not just the new dataset's: a rename
        carries its location verbatim, across collections too. Storage is NOT
        consulted: a writer (the upload service, CTAS) stages its files under the
        name location before the dataset exists, so objects there mean nothing.
        """
        for collection_ref in self._catalog_ref.list_documents():
            for doc in collection_ref.collection("datasets").stream():
                if (doc.to_dict() or {}).get("location") == location:
                    return True
        return False

    def _choose_location(self, identifier: str) -> str:
        """The name location when it is free, else a minted one."""
        location = self._name_location(identifier)
        return self._mint_location() if self._location_in_use(location) else location

    def _require_creation_location(self, identifier: str, location: str) -> None:
        """Refuse (ValueError) a `location` that `_choose_location` could not have
        given `identifier`: a caller-chosen path is how two datasets end up on one
        prefix."""
        prefix = f"gs://{self.gcs_bucket}/{self.workspace}/"
        if not (
            isinstance(location, str)
            and (
                location == self._name_location(identifier)
                or (
                    location.startswith(prefix)
                    and re.fullmatch(r"[0-9a-f]{32}", location[len(prefix) :])
                )
            )
        ):
            raise ValueError(
                f"location {location!r} is not a location the catalog allocates for "
                f"{identifier!r} in workspace {self.workspace!r}; locations are "
                "allocated by the catalog, not chosen"
            )

    def _reserve_location(self, identifier: str) -> str:
        """The location a dataset about to be created as `identifier` will get.

        A CTAS streams its data files BEFORE the dataset exists, so the
        location has to be decided first and then honoured by the
        `create_dataset` that follows. The first call for an identifier chooses
        one (`_choose_location`); every later call (one per data file) returns the same, and
        `create_dataset` consumes it. Held on this catalog instance, not in
        Firestore: the pending writer touches no catalog document, and a
        reservation that dies with the process costs only the orphaned files of
        a statement that died with it.

        An engine that creates through a DIFFERENT catalog instance than it
        wrote through would get a different location from `create_dataset`,
        and its files would sit outside the dataset's own location. It should
        pass the location it was given to `create_dataset(location=...)`.
        """
        with _RESERVATION_LOCK:
            reservations = self.__dict__.setdefault("_pending_locations", {})
            if identifier not in reservations:
                reservations[identifier] = self._choose_location(identifier)
            return reservations[identifier]

    def _take_reservation(self, identifier: str) -> str | None:
        with _RESERVATION_LOCK:
            return self.__dict__.setdefault("_pending_locations", {}).pop(identifier, None)

    def _initial_field_ids(self, schema: Any) -> list | None:
        """The stable field-ids `create_dataset` will allocate to `schema`.

        `1..N` in schema column order, and deliberately a pure function of the
        schema: a writer streaming files for a dataset that does not exist yet
        has to key its manifest statistics with the SAME ids the create will
        persist, or the stats it wrote describe columns by ids the finished
        dataset gives to different columns - manifest pruning would then answer
        from another column's bounds, silently.

        `None` for a schema-less dataset, which has no ids to allocate.
        """
        if schema is None:
            return None
        return list(range(1, len(self._schema_to_columns(schema)) + 1))

    def open_pending_data_file_writer(
        self,
        identifier: str,
        schema: Any,
        sorted_by: str | None = None,
        sorted_descending: bool = False,
        write_options: dict | None = None,
        statistics: bool = True,
        location: str | None = None,
    ):
        """Open a streaming data file for a dataset that does not exist yet.

        `SimpleDataset.open_data_file_writer` needs a loaded dataset, for its
        location and its field-ids. A CREATE TABLE ... AS SELECT has neither:
        the engine streams every data file first and creates the dataset at the
        end, so that all files are durable before any catalog document is
        touched and a statement that dies mid-write leaves nothing registered.
        Asked to load the dataset it is in the middle of creating, the catalog
        rightly answered DatasetNotFound.

        So this takes the schema the dataset is about to be created WITH. The
        field-ids are derived from it through the very helper `create_dataset`
        uses (`1..N`, a pure function of the schema). The location depends on
        what is already in use (`_choose_location`), so it is
        RESERVED for this identifier (`_reserve_location`): every file of the
        statement lands under it, and the `create_dataset` that follows takes
        it (or is handed it explicitly, via `location=`).

        The writer reports it as `.location`. A caller that carries it with the
        statement passes it back as `location=` for every later file and to
        `create_dataset(location=...)`, which does not depend on reaching this
        same catalog instance again. It must be this identifier's name location
        or a minted one (ValueError otherwise) - the same rule `create_dataset` applies.

        Nothing here mutates the catalog. The files are registered when the
        caller follows with `create_dataset` and a commit that takes their
        entries; a caller that never does leaves objects nothing references,
        and is expected to remove them (the engine's sink does).

        Raises:
            DatasetAlreadyExists: the name is taken. Refused rather than
                written, because these files would land in the existing
                dataset's own data/ prefix keyed by field-ids that are not
                necessarily its own, and the `create_dataset` that was going to
                follow cannot succeed anyway.
        """
        collection, dataset_name = identifier.split(".")
        if self._dataset_doc_ref(collection, dataset_name).get().exists:
            raise DatasetAlreadyExists(f"Dataset already exists: {identifier}")
        if location is None:
            location = self._reserve_location(identifier)
        else:
            self._require_creation_location(identifier, location)

        field_ids = self._initial_field_ids(schema)
        columns = self._schema_to_columns(schema, field_ids=field_ids)
        field_id_by_name = {
            column["name"]: column["id"] for column in columns if column.get("id") is not None
        }

        return open_data_file_writer_at(
            self.io,
            location,
            field_id_by_name,
            sorted_by=sorted_by,
            sorted_descending=sorted_descending,
            write_options=write_options,
            statistics=statistics,
        )

    def create_dataset(
        self,
        identifier: str,
        schema: Any,
        properties: dict | None = None,
        author: str | None = None,
        location: str | None = None,
    ) -> SimpleDataset:
        """Create a dataset at `gs://<bucket>/<workspace>/<collection>/<name>`, or
        at a minted location when that one is in use (`_choose_location`).

        The location is stored on the document and never re-derived, so a later
        rename leaves it where it is. It is the one reserved by
        `open_pending_data_file_writer` for this identifier if a CTAS wrote
        files first, else chosen now. `location` hands one over explicitly - it
        must be this identifier's name location or a minted one, and is refused
        (ValueError) otherwise: a caller-chosen path is how two datasets end up
        on one prefix.
        """
        if author is None:
            raise ValueError("author must be provided when creating a dataset")
        collection, dataset_name = identifier.split(".")
        self.require_collection(collection)
        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        # Check primary `datasets` location
        if doc_ref.get().exists:
            raise DatasetAlreadyExists(f"Dataset already exists: {identifier}")
        # ... and the rest of the namespace, which is shared with views and tasks.
        self.assert_name_free(collection, dataset_name, "dataset")

        location = self._creation_location(identifier, location)

        # Build default dataset metadata
        metadata = DatasetMetadata(
            dataset_identifier=identifier,
            schema=schema,
            location=location,
            properties=properties or {},
        )

        # Allocate stable, never-reused field-ids for the initial schema's columns
        # up front, so they can be persisted alongside the dataset doc in the same
        # write as the rest of its metadata.
        field_ids = self._initial_field_ids(schema)
        if field_ids is not None:
            metadata.next_field_id = len(field_ids) + 1

        # Persist document with timestamp and author
        now_ms = int(time.time() * 1000)
        metadata.timestamp_ms = now_ms
        metadata.author = author
        doc_ref.set(
            {
                "name": dataset_name,
                "collection": collection,
                "workspace": self.workspace,
                "location": location,
                "properties": metadata.properties,
                "format-version": metadata.format_version,
                "timestamp-ms": now_ms,
                "author": author,
                "description": None,
                "describer": None,
                "suspended-at-ms": None,
                "suspended-by": None,
                "maintenance-policy": metadata.maintenance_policy,
                "sort-orders": metadata.sort_orders,
                "annotations": metadata.annotations,
                "refresh-frequency-mins": None,
                "next-field-id": metadata.next_field_id,
                "locked-by": None,
                "locked-at-ms": None,
                # Nothing has been written, so the (empty) source list is
                # complete. Written explicitly: a document WITHOUT the flag is
                # read as pre-feature history, which this is not.
                "sources": [],
                "sources-complete": True,
            }
        )

        # Persist initial schema into `schemas` subcollection if provided
        if schema is not None:
            schema_id = self._write_schema(
                collection, dataset_name, schema, author=author, field_ids=field_ids
            )
            metadata.current_schema_id = schema_id
            # Read back the schema doc to capture timestamp-ms, author, sequence-number
            try:
                sdoc = doc_ref.collection("schemas").document(schema_id).get()
                sdata = sdoc.to_dict() or {}
                metadata.schemas = [
                    {
                        "schema_id": schema_id,
                        "columns": sdata.get(
                            "columns", self._schema_to_columns(schema, field_ids=field_ids)
                        ),
                        "timestamp-ms": sdata.get("timestamp-ms"),
                        "author": sdata.get("author"),
                        "sequence-number": sdata.get("sequence-number"),
                    }
                ]
            except Exception as exc:  # noqa: BLE001 - read-back is an optimisation
                # The schema document is already written; this only reads it back to
                # mirror its server-side fields into the in-memory metadata. Rebuilding
                # the column list locally loses the timestamp and sequence number, not
                # the schema.
                logger.debug(
                    "Schema read-back for %s.%s failed (%s)", collection, dataset_name, exc
                )
                metadata.schemas = [
                    {
                        "schema_id": schema_id,
                        "columns": self._schema_to_columns(schema, field_ids=field_ids),
                    }
                ]
            # update dataset doc to reference current schema
            doc_ref.update({"current-schema-id": metadata.current_schema_id})

        self._announce_dataset_created(
            collection, dataset_name, schema, location, properties, author
        )

        # Return SimpleDataset (attach this catalog so append() can persist)
        return SimpleDataset(identifier=identifier, _metadata=metadata, io=self.io, catalog=self)

    def _creation_location(self, identifier: str, location: str | None) -> str:
        """The storage location a new dataset is created at: `location` when the
        caller holds one (a CTAS's pending writers), which must be one this catalog
        allocates and settles any reservation; else the reservation for this name,
        else chosen now."""
        if location is not None:
            self._require_creation_location(identifier, location)
            self._take_reservation(identifier)
            return location
        return self._take_reservation(identifier) or self._choose_location(identifier)

    def _announce_dataset_created(
        self, collection: str, dataset_name: str, schema: Any, location: str, properties, author
    ) -> None:
        send_webhook(
            action="create",
            workspace=self.workspace,
            collection=collection,
            resource_type=ResourceType.DATASET,
            resource_name=dataset_name,
            payload=dataset_created_payload(
                schema=schema,
                location=location,
                properties=properties,
            ),
        )
        emit_audit(
            "create_dataset",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            location=location,
        )

    def create_dataset_with_files(
        self,
        identifier: str,
        schema: Any,
        *,
        entries: Iterable[dict] | None = None,
        manifest: bytes | None = None,
        author: str | None = None,
        location: str | None = None,
        commit_message: str | None = None,
        read_sources: Iterable[Any] | None = None,
        produced_by: str | None = None,
        properties: dict | None = None,
    ) -> SimpleDataset:
        """Create a dataset AND its first snapshot as one atomic catalog write.

        `create_dataset` followed by `add_files` is two commits: a failure between
        them leaves an empty, visible dataset whose name a retry then finds taken
        (a CREATE TABLE ... AS whose insert was refused). Here the snapshot is
        staged in memory (its manifest written to storage, which is unreferenced
        and reclaimed if the commit fails), then the dataset document, its schema
        document and its snapshot document are written in ONE Firestore
        transaction that also re-checks the name is still free. Either the
        dataset exists with its data, or nothing was published.

        The files arrive as `entries` OR `manifest`, exactly as `add_files` takes
        them; `read_sources` / `produced_by` are the provenance receipt.
        """
        import uuid

        from google.cloud import firestore

        if author is None:
            raise ValueError("author must be provided when creating a dataset")
        collection, dataset_name = identifier.split(".")
        self.require_collection(collection)
        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        if doc_ref.get().exists:
            raise DatasetAlreadyExists(f"Dataset already exists: {identifier}")
        self.assert_name_free(collection, dataset_name, "dataset")
        location = self._creation_location(identifier, location)

        metadata = DatasetMetadata(
            dataset_identifier=identifier,
            schema=schema,
            location=location,
            properties=properties or {},
        )
        field_ids = self._initial_field_ids(schema)
        if field_ids is not None:
            metadata.next_field_id = len(field_ids) + 1
        now_ms = int(time.time() * 1000)
        metadata.timestamp_ms = now_ms
        metadata.author = author
        metadata.sources = []
        metadata.sources_complete = True

        schema_document = None
        if schema is not None:
            schema_id = str(uuid.uuid4())
            schema_document = {
                "columns": self._schema_to_columns(schema, field_ids=field_ids),
                "timestamp-ms": now_ms,
                "author": author,
                "sequence-number": 1,  # a new dataset has no earlier schema
            }
            metadata.current_schema_id = schema_id
            metadata.schemas = [{"schema_id": schema_id, **schema_document}]

        dataset = SimpleDataset(identifier=identifier, _metadata=metadata, io=self.io, catalog=self)
        snapshot = dataset._stage_add_files(
            entries=entries,
            manifest=manifest,
            author=author,
            commit_message=commit_message,
            read_sources=read_sources,
            produced_by=produced_by,
        )

        document = self._dataset_document(collection, dataset_name, metadata)
        # Creation-only fields `create_dataset` writes and a commit carries forward.
        document["properties"] = metadata.properties
        document["description"] = metadata.description
        document["describer"] = metadata.describer
        document["suspended-at-ms"] = metadata.suspended_at_ms
        document["suspended-by"] = metadata.suspended_by
        document["maintenance-policy"] = metadata.maintenance_policy
        document["sort-orders"] = metadata.sort_orders
        document["next-field-id"] = metadata.next_field_id
        document["locked-by"] = None
        document["locked-at-ms"] = None
        snapshot_ref = self._snapshots_collection(collection, dataset_name).document(
            str(snapshot.snapshot_id)
        )
        schema_ref = (
            doc_ref.collection("schemas").document(metadata.current_schema_id)
            if schema_document is not None
            else None
        )

        @firestore.transactional
        def _create(transaction) -> None:
            if doc_ref.get(transaction=transaction).exists:
                raise DatasetAlreadyExists(f"Dataset already exists: {identifier}")
            transaction.set(doc_ref, document)
            if schema_ref is not None:
                transaction.set(schema_ref, schema_document)
            transaction.set(snapshot_ref, _snapshot_to_document(snapshot))

        _create(self.firestore_client.transaction())

        self._announce_dataset_created(
            collection, dataset_name, schema, location, properties, author
        )
        dataset._after_commit(author, snapshot)
        return dataset

    def load_dataset(
        self,
        identifier: str,
        load_history: bool = False,
        include_expired: bool = False,
    ) -> SimpleDataset:
        """Load a dataset from Firestore.

        Args:
            identifier: Dataset identifier in format 'collection.dataset_name'
                (dataset_name can contain dots, e.g. 'public.github.events')
            load_history: If True, load all snapshots from Firestore (expensive for
                large histories). If False (default), only load the current snapshot,
                which is sufficient for most write operations.
            include_expired: With `load_history`, also read the TOMBSTONES -
                snapshots expiration has retired but not yet purged - into
                `metadata.expired_snapshots`. They are never merged into
                `metadata.snapshots`: see the loader for the three things that
                breaks. Off by default, and asked for only by a caller that is
                reporting the restore window rather than reading data.

        Returns:
            SimpleDataset instance with metadata loaded from Firestore.

        Raises:
            DatasetNotFound: If the dataset does not exist in Firestore.
        """
        if "." not in identifier:
            raise DatasetNotFound(
                f"Dataset not found: {identifier!r} is not a 'collection.dataset' name"
            )
        collection, dataset_name = identifier.split(".", 1)
        doc = self._dataset_doc_ref(collection, dataset_name).get()
        if not doc.exists:
            raise DatasetNotFound(f"Dataset not found: {identifier}")
        return self._build_dataset(
            identifier, collection, dataset_name, doc, load_history, include_expired
        )

    def get_relation(self, identifier):
        """Catalog resolution step: resolve a relation without knowing whether
        it is a dataset or a view, in a single ``get_all([dataset, view])``
        round trip. Returns ``(kind, obj)`` with kind in
        ``{"dataset", "view", None}``.

        The mutable dataset doc is read here on every call (it is the version
        pointer), so there is no staleness. The immutable snapshot/schema docs
        reached while building a dataset are served from id-keyed caches.
        """
        if isinstance(identifier, (tuple, list)):
            ident = ".".join(str(p) for p in identifier)
        else:
            ident = identifier
        # Dataset names may contain dots (split on the first); views are
        # addressed name-last. The two coincide for the common two-part name.
        ds_collection, ds_name = ident.split(".", 1) if "." in ident else (ident, ident)
        parts = ident.split(".")
        vw_collection = ".".join(parts[:-1]) or ds_collection
        vw_name = parts[-1]

        ds_ref = self._dataset_doc_ref(ds_collection, ds_name)
        vw_ref = self._view_doc_ref(vw_collection, vw_name)

        docs_by_path = {}
        try:
            for d in self.firestore_client.get_all([ds_ref, vw_ref]):
                ref = getattr(d, "reference", None)
                if ref is not None:
                    docs_by_path[ref.path] = d
        except Exception as exc:  # noqa: BLE001 - Firestore client boundary
            # `get_all` is a batched read of a dataset doc and a view doc, used to
            # answer "which kind of thing is this?" in one round trip. An empty
            # map falls through to the per-document lookups below.
            logger.debug("Batched existence lookup failed (%s)", exc)
            docs_by_path = {}

        ds_doc = docs_by_path.get(ds_ref.path)
        vw_doc = docs_by_path.get(vw_ref.path)

        if ds_doc is not None and ds_doc.exists:
            return "dataset", self._build_dataset(ident, ds_collection, ds_name, ds_doc)
        if vw_doc is not None and vw_doc.exists:
            return "view", self._build_view(vw_collection, vw_name, vw_doc)
        return None, None

    def get_relations(self, identifiers):
        """The plural of `get_relation`: resolve many relations in ONE ``get_all``.

        Returns ``{identifier: (kind, obj)}`` with kind in
        ``{"dataset", "view", None}`` - the same answer `get_relation` gives, for
        every name asked about, so a name the catalog does not hold is present and
        maps to ``(None, None)``.

        This exists because planning a statement resolves every relation it names,
        and one Firestore round trip per name is the dominant cost of planning a
        query over more than a couple of relations. Firestore's ``get_all`` takes
        the references for all of them at once, so N names cost 2N document reads
        in ONE round trip instead of N round trips of 2.

        The mutable dataset doc is read here on every call, exactly as the singular
        call reads it - it is the version pointer, and batching the reads does not
        make any of them older.
        """
        idents = []
        for identifier in identifiers:
            ident = (
                ".".join(str(p) for p in identifier)
                if isinstance(identifier, (tuple, list))
                else identifier
            )
            if ident not in idents:
                idents.append(ident)

        refs = {}
        order = []
        for ident in idents:
            ds_collection, ds_name = ident.split(".", 1) if "." in ident else (ident, ident)
            parts = ident.split(".")
            vw_collection = ".".join(parts[:-1]) or ds_collection
            vw_name = parts[-1]
            ds_ref = self._dataset_doc_ref(ds_collection, ds_name)
            vw_ref = self._view_doc_ref(vw_collection, vw_name)
            order.append((ident, ds_collection, ds_name, vw_collection, vw_name, ds_ref, vw_ref))
            refs[ds_ref.path] = ds_ref
            refs[vw_ref.path] = vw_ref

        docs_by_path = {}
        try:
            for d in self.firestore_client.get_all(list(refs.values())):
                ref = getattr(d, "reference", None)
                if ref is not None:
                    docs_by_path[ref.path] = d
        except Exception as exc:  # noqa: BLE001 - Firestore client boundary
            # Same boundary as `get_relation`: an empty map means every name falls
            # through to its own singular lookup below, which is the cost we had.
            logger.debug("Batched existence lookup failed (%s)", exc)
            docs_by_path = {}

        answers = {}
        for ident, ds_collection, ds_name, vw_collection, vw_name, ds_ref, vw_ref in order:
            if not docs_by_path:
                answers[ident] = self.get_relation(ident)
                continue
            ds_doc = docs_by_path.get(ds_ref.path)
            vw_doc = docs_by_path.get(vw_ref.path)
            if ds_doc is not None and ds_doc.exists:
                answers[ident] = (
                    "dataset",
                    self._build_dataset(ident, ds_collection, ds_name, ds_doc),
                )
            elif vw_doc is not None and vw_doc.exists:
                answers[ident] = ("view", self._build_view(vw_collection, vw_name, vw_doc))
            else:
                answers[ident] = (None, None)
        return answers

    def _snapshot_from_dict(self, sd: dict) -> Snapshot:
        return Snapshot(
            snapshot_id=sd.get("snapshot-id"),
            timestamp_ms=sd.get("timestamp-ms"),
            author=sd.get("author"),
            sequence_number=sd.get("sequence-number"),
            user_created=sd.get("user-created"),
            manifest_list=sd.get("manifest"),
            schema_id=sd.get("schema-id"),
            summary=sd.get("summary", {}),
            operation_type=sd.get("operation-type"),
            parent_snapshot_id=sd.get("parent-snapshot-id"),
            commit_message=sd.get("commit-message"),
            # Absent on every live snapshot, so this reads None on every path
            # but the tombstone-including load below.
            expired_at_ms=sd.get(SNAPSHOT_EXPIRED_AT_KEY),
            **provenance_fields_from_document(sd),
        )

    def _load_tags(self, collection: str, dataset_name: str) -> tuple[dict[str, int], bool]:
        """Read the `tags` subcollection into a {name: snapshot_id} map.

        Returns `(tags, loaded)`. `loaded` is False when the subcollection
        could not be streamed - the caller must NOT read that as "no tags".
        A tag is a retention pin, so an unreadable tag set has the same shape
        of consequence as an unreadable manifest: the protected set comes back
        short and the pinned data looks reclaimable. See
        `DatasetMetadata.tags_loaded`.

        A tag document with no `snapshot-id` is skipped rather than admitted
        with a null target: it pins nothing and would resolve to nothing.
        """
        tags: dict[str, int] = {}
        try:
            # Read by (collection, dataset_name) rather than through
            # `list_tags`, which re-parses an identifier we have already split.
            for tag_doc in self._tags_collection(collection, dataset_name).stream():
                snapshot_id = (tag_doc.to_dict() or {}).get("snapshot-id")
                if snapshot_id is None:
                    logger.error(
                        "Tag %s of %s.%s names no snapshot; ignoring",
                        tag_doc.id,
                        collection,
                        dataset_name,
                    )
                    continue
                tags[str(tag_doc.id).lower()] = int(snapshot_id)
        except Exception as exc:  # noqa: BLE001 - Firestore client boundary
            # Broad on purpose, and reported rather than raised: reads must
            # still work. What must not happen is a caller treating the empty
            # map as fact, which the False guards against.
            logger.error("Could not read tags for %s.%s: %s", collection, dataset_name, exc)
            return {}, False
        return tags, True

    def _schema_entry_from_doc(self, sdoc) -> dict:
        sd = sdoc.to_dict() or {}
        return {
            "schema_id": sdoc.id,
            "columns": sd.get("columns", []),
            "timestamp-ms": sd.get("timestamp-ms"),
            "author": sd.get("author"),
            "sequence-number": sd.get("sequence-number"),
        }

    def _build_dataset(
        self,
        identifier,
        collection,
        dataset_name,
        doc,
        load_history: bool = False,
        include_expired: bool = False,
    ) -> SimpleDataset:
        """Build a SimpleDataset from an already-fetched dataset doc.

        Non-history path resolves the current snapshot + schema, preferring the
        id-keyed caches (immutable artifacts) and batching any misses into one
        get_all().
        """
        data = doc.to_dict() or {}
        # A document's inline `schema` is the STORED column list (a stub's
        # columns - it has no schema id). Built into a RelationSchema here, where
        # it enters, so `SimpleDataset.schema()` hands back a schema rather than
        # the raw list: a reader taking `.columns` off that list saw a relation
        # with no columns (2026-10-12, every Iceberg SELECT in production).
        stored_schema = data.get("schema")
        # The derive-from-name fallback below is the LAST place a location comes
        # from a name. It serves documents with none recorded - stubs projected
        # from an external catalog, which own no files here. Nothing is ever
        # written to such a location, and `rename_dataset` refuses them. It is
        # to be replaced by an explicit "no location" once the architect rules
        # on stubs (docs/design/RENAME_METADATA_ONLY_DESIGN.md, Q3).
        metadata = DatasetMetadata(
            dataset_identifier=identifier,
            location=data.get("location")
            or f"gs://{self.gcs_bucket}/{self.workspace}/{collection}/{dataset_name}",
            schema=None
            if stored_schema is None
            else relation_schema_from_stored(identifier, stored_schema),
            properties=data.get("properties") or {},
        )
        metadata.timestamp_ms = data.get("timestamp-ms")
        metadata.author = data.get("author")
        metadata.description = data.get("description")
        metadata.describer = data.get("describer")
        metadata.annotations = data.get("annotations") or []
        metadata.refresh_frequency_mins = data.get("refresh-frequency-mins")
        metadata.next_field_id = data.get("next-field-id", 1)
        # Only ever set on a stub (see DatasetMetadata.manifest_list); a
        # snapshot-backed dataset carries its pointer on the snapshot.
        metadata.manifest_list = data.get("manifest-list")
        # See DatasetMetadata.statistics: the refresh's own measurements for a
        # projected relation. Absent for a native dataset, which has a snapshot.
        metadata.statistics = data.get("statistics")
        # See DatasetMetadata.external_catalog: the marker that says this
        # document is a projection of a relation some other catalog owns.
        metadata.external_catalog = bool(data.get(STUB_MARKER))
        # Load the configured sort order. Without this the value round-tripped
        # by save_dataset_metadata is silently dropped on read, so the engine's
        # compaction planner always sees an empty sort_orders and falls back to the
        # (non-locality-preserving) brute rule — order-aware compaction never runs.
        metadata.sort_orders = data.get("sort-orders") or []
        # Load the configured maintenance policy. Same failure mode as
        # sort-orders above: save_dataset_metadata writes 'maintenance-policy'
        # but nothing read it back, so every dataset presented the class
        # default of {'retained-snapshot-age-days': None} - which SnapshotExpiry
        # reads as "keep only the current snapshot". Retention was therefore
        # ignored everywhere, and every expiration run condemned the entire
        # history regardless of what was configured.
        stored_maintenance_policy = data.get("maintenance-policy")
        if stored_maintenance_policy:
            metadata.maintenance_policy = stored_maintenance_policy
        # Absent on plain datasets; "materialized_view" on an MV's backing
        # table. Read back so callers can distinguish the two from a dataset
        # they already hold, without a second catalog round trip - and, with
        # the registration fields below, so a commit round-trips them instead
        # of destroying them (see DatasetMetadata).
        metadata.dataset_type = data.get("dataset-type")
        metadata.statement_id = data.get("statement-id")
        metadata.source_tables = data.get("source-tables") or []
        # The standing source list (PROVENANCE_DESIGN.md S2.2). A document
        # without the flag predates the feature: whatever its content was built
        # from was never recorded, so the list is incomplete by definition
        # until a rewrite or a clear starts it afresh.
        metadata.sources = list(data.get("sources") or [])
        metadata.sources_complete = bool(data.get("sources-complete", False))
        metadata.runs_as = data.get("runs-as")
        # The fork block (docs/design/FORKS_DESIGN.md S3.1). None for a dataset that is
        # not a fork, which is the overwhelming majority - `Fork.from_dict`
        # reads a malformed or half-written block as "not a fork" rather than
        # as a fork missing an anchor.
        metadata.fork = Fork.from_dict(data.get("fork"))
        metadata.suspended_at_ms = data.get("suspended-at-ms")
        metadata.suspended_by = data.get("suspended-by")
        metadata.last_refreshed_at_ms = data.get("last-refreshed-at-ms")
        metadata.last_refresh_status = data.get("last-refresh-status")
        metadata.last_refresh_execution_id = data.get("last-refresh-execution-id")

        schemas_coll = self._dataset_doc_ref(collection, dataset_name).collection("schemas")

        if load_history:
            snaps = []
            expired = []
            for snap_doc in self._snapshots_collection(collection, dataset_name).stream():
                snap_data = snap_doc.to_dict() or {}
                # Tombstoned snapshots stay out of every normal read. They are
                # records for the restore path, not history: if they appeared
                # here, expiration would re-condemn them each run, the orphan-
                # detection threshold would count them (a 15-minutely dataset
                # accrues ~2,880 tombstones per 30-day window - enough on its
                # own to trip MAX_SNAPSHOTS_FOR_ORPHAN_DETECTION and silently
                # disable orphan cleanup), and their manifests would count as
                # referenced, pinning the very files expiration just released.
                #
                # `include_expired` does not relax that - it collects them into
                # a SEPARATE list. The caller asking is reporting what is still
                # restorable (`SHOW ALL SNAPSHOTS FOR`), and the head pointer,
                # the ancestry walks and `previous` resolution below all keep
                # reading `snaps`, which still means live.
                if snapshot_is_tombstoned(snap_data):
                    if include_expired:
                        expired.append(self._snapshot_from_dict(snap_data))
                    continue
                snaps.append(self._snapshot_from_dict(snap_data))
            # The HEAD comes from the dataset document's pointer (stored as
            # `current-snapshot-id` - see
            # DatasetMetadata.current_snapshot_id), NOT from the tail of this
            # list. The stream arrives in Firestore document-id order, which is
            # LEXICOGRAPHIC on the id string and only accidentally chronological;
            # and after a `rollback` the head is deliberately not the newest
            # snapshot at all. Taking `snaps[-1]` would silently roll a rolled-
            # back dataset forward again the first time anything loaded its
            # history - expiration does, on every run.
            stored_head = data.get("current-snapshot-id")
            if stored_head is not None and any(s.snapshot_id == stored_head for s in snaps):
                metadata.current_snapshot_id = stored_head
            elif snaps:
                # No pointer recorded (a dataset older than the pointer), or one
                # naming a snapshot that has expired out of this list. Fall back
                # to the newest by sequence number, which IS chronological.
                metadata.current_snapshot_id = max(
                    snaps, key=lambda s: (s.sequence_number or 0, s.snapshot_id or 0)
                ).snapshot_id
            metadata.snapshots = snaps
            # Newest first is decided by the reporting caller, not here; this
            # keeps the stream order for the same reason `snaps` does.
            metadata.expired_snapshots = expired
            metadata.schemas = [self._schema_entry_from_doc(s) for s in schemas_coll.stream()]
            metadata.current_schema_id = data.get("current-schema-id")
            metadata.tags, metadata.tags_loaded = self._load_tags(collection, dataset_name)
            return SimpleDataset(
                identifier=identifier, _metadata=metadata, io=self.io, catalog=self
            )

        # The non-history path deliberately does NOT fetch tags: it exists to be
        # cheap, and every write path uses it. `tags_loaded` stays at its False
        # default, which is what makes a caller that needs the pins go and read
        # them rather than conclude from an empty map that nothing is pinned.

        # `current-snapshot-id` is the stored key for the head pointer, and it
        # matches the field name. See DatasetMetadata.current_snapshot_id.
        current_snap_id = data.get("current-snapshot-id")
        current_schema_id = data.get("current-schema-id")

        # Prefer the immutable id-keyed caches; batch any misses into one read.
        snap_obj = (
            self._snapshot_cache.get((collection, dataset_name, current_snap_id))
            if current_snap_id
            else None
        )
        schema_entry = (
            self._schema_cache.get((collection, dataset_name, current_schema_id))
            if current_schema_id
            else None
        )

        snap_ref = schema_ref = None
        refs = []
        if current_snap_id and snap_obj is None:
            snap_ref = self._snapshots_collection(collection, dataset_name).document(
                str(current_snap_id)
            )
            refs.append(snap_ref)
        if current_schema_id and schema_entry is None:
            schema_ref = schemas_coll.document(str(current_schema_id))
            refs.append(schema_ref)

        docs_by_path = {}
        if refs:
            try:
                for d in self.firestore_client.get_all(refs):
                    ref = getattr(d, "reference", None)
                    if ref is not None:
                        docs_by_path[ref.path] = d
            except Exception as exc:  # noqa: BLE001 - Firestore client boundary, see above
                logger.debug("Batched snapshot/schema lookup failed (%s)", exc)
                docs_by_path = {}

        snaps = []
        if snap_obj is None and snap_ref is not None:
            sdoc = docs_by_path.get(snap_ref.path)
            if sdoc is not None and sdoc.exists:
                snap_obj = self._snapshot_from_dict(sdoc.to_dict() or {})
                self._snapshot_cache[(collection, dataset_name, current_snap_id)] = snap_obj
        if snap_obj is not None:
            snaps.append(snap_obj)
            metadata.current_snapshot_id = current_snap_id
        elif current_snap_id:
            # The dataset names a current snapshot whose document we could not
            # resolve. The metastore-side analogue of a manifest 404: the
            # dataset loads as empty rather than failing, so every reader sees a
            # table with no data and no error, and garbage collection sees
            # nothing to protect.
            #
            # Reported, not raised: making this fatal would change what
            # `load_dataset` returns to callers who currently get an empty
            # dataset, which needs its own change.
            _alert(
                SnapshotMissingError(
                    f"Dataset {identifier} names current-snapshot-id {current_snap_id} "
                    "but that snapshot document could not be resolved; the dataset "
                    "will load as empty."
                ),
                fingerprint=("snapshot-missing", identifier),
                context={"dataset": identifier, "current_snapshot_id": current_snap_id},
            )
        metadata.snapshots = snaps

        if schema_entry is None and schema_ref is not None:
            scdoc = docs_by_path.get(schema_ref.path)
            if scdoc is not None and scdoc.exists:
                schema_entry = self._schema_entry_from_doc(scdoc)
                self._schema_cache[(collection, dataset_name, current_schema_id)] = schema_entry
        if schema_entry is not None:
            metadata.schemas = [schema_entry]
            metadata.current_schema_id = current_schema_id

        return SimpleDataset(identifier=identifier, _metadata=metadata, io=self.io, catalog=self)

    def drop_dataset(self, identifier: str, author: str | None = None) -> None:
        """Drop a dataset. Its storage is reclaimed later, by reconciliation.

        Dropping removes the dataset from the catalog immediately; the files
        under its location are left in place and become unreferenced storage.
        Nothing records where they were, deliberately: reclamation re-derives
        the answer from ground truth - storage that no live dataset claims is
        orphaned, found by comparing what is physically in the bucket against
        the locations the catalog currently holds. (A dataset created under the
        dropped name takes the same name location; files still there are then
        under a claimed prefix but unreferenced - no manifest names them - and
        a drop with forks standing on it is refused below, so no borrowed path
        can land under a reused prefix.)

        Raises `DatasetLocked` if the dataset's `locked-by` field is set -
        the two-person deniability lock takes precedence over the drop.

        The workspace's `deletion_protection` does NOT apply here: it protects the
        workspace from being deleted, not the assets inside it. Per-asset
        protection is `locked-by`.

        An author is required, as it is to create one. The check is up front,
        before the does-it-exist return: a caller that forgot must fail the same
        way whether or not the dataset happened to be there, or the omission
        only surfaces on the runs that actually drop something. Empty string is
        rejected alongside None - callers resolve the author with
        `session_user or DEFAULT`, and "" survives that to attribute the drop to
        nobody just as effectively.
        """
        if not author:
            raise ValueError("author must be provided when dropping a dataset")
        collection, dataset_name = identifier.split(".")
        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        doc = doc_ref.get()
        if not doc.exists:
            # Nothing to drop, so nothing to reclaim and nothing to announce.
            return

        data = doc.to_dict() or {}
        if data.get("locked-by") is not None:
            raise DatasetLocked(f"Dataset is locked: {identifier}")

        # Refuse to drop a dataset that materialized views read. Their triggers
        # live in THIS dataset's subcollection, so the drop would take them with
        # it and leave each dependent view refreshing on whatever sources
        # remain - silently producing partial data, or silently never
        # refreshing again if this was the last one. Consistent with
        # `rename_dataset`, which refuses for the same reason.
        self._refuse_drop_if_read(identifier, self._materialized_views_reading(identifier))

        # Refuse to drop a dataset that forks are standing on (docs/design/FORKS_DESIGN.md
        # S5.3). Their manifests name THIS dataset's files, and its storage is
        # reclaimed by reconciliation once the catalog stops claiming the
        # location - so the drop would not merely orphan the relationship, it
        # would eventually delete the bytes those forks are reading. Same shape
        # and same reason as the materialized-view refusal above.
        #
        # Read before anything is deleted.
        self._refuse_drop_if_forked(identifier, self._fork_names_for_drop(identifier))

        # A fork being dropped releases its pins. Before its own document goes,
        # so that a failure here leaves the fork - and therefore the pin's
        # justification - still in existence, rather than a pin nothing
        # explains holding an upstream's snapshot forever.
        fork_block = Fork.from_dict(data.get("fork"))
        if fork_block is not None:
            self.deregister_fork(fork_block.source.dataset, self._qualify(identifier))

        location = data.get("location")

        # A dropped dataset takes its own triggers with it. If it is itself a
        # materialized view, its refresh triggers live on *other* datasets and
        # must be chased down too - Firestore cannot cascade across documents
        # any more than it can into subcollections.
        if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
            trigger_name = self._mv_trigger_name(f"{self.workspace}.{identifier}")
            for source in data.get("source-tables") or []:
                self.drop_trigger(source, trigger_name, author=author, missing_ok=True)

        # A dropped dataset takes its OWN relationships with it - they are its
        # metadata and they go with the subcollection below. What does not go,
        # because Firestore cascades nothing, is a relationship declared on some
        # OTHER dataset that points AT this one. Those are now references to
        # something that does not exist, and they are marked broken rather than
        # deleted: the row is the only remaining record that this dataset was
        # ever depended on, and whoever asserted it is entitled to find out
        # from their own catalog rather than from a query that returns nothing.
        #
        # One collection group query, the same one the projection makes. The
        # design's reason for punting this - that it would mean scanning every
        # dataset in the workspace - has been superseded by that query existing.
        # Non-fatal, and deliberately so. The drop has been decided by this
        # point; failing it because a METADATA sweep could not run would leave
        # the caller unable to drop a dataset at all whenever the collection
        # group index is unavailable. What the sweep misses is an inbound row
        # pointing at something that no longer exists - which is precisely the
        # shape `integrity.py` already sweeps for, and a far smaller problem
        # than an undroppable dataset. Same reasoning as `_reclaim_paths` in
        # `rename_dataset`, and it is logged rather than swallowed.
        try:
            self._break_inbound_relationships(
                collection,
                dataset_name,
                reason="dataset-dropped",
                detail=f"dataset {collection}.{dataset_name} was dropped",
                author=author,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "could not break inbound relationships for %s.%s: %s: %s - they now "
                "reference a dropped dataset and will be found by fsck",
                collection,
                dataset_name,
                type(exc).__name__,
                exc,
            )

        self._delete_subcollection(self._snapshots_collection(collection, dataset_name))
        self._delete_subcollection(self._tags_collection(collection, dataset_name))
        self._delete_subcollection(doc_ref.collection("schemas"))
        self._delete_subcollection(doc_ref.collection(MAINTENANCE_SUBCOLLECTION))
        self._delete_subcollection(doc_ref.collection("statement"))
        self._delete_subcollection(doc_ref.collection(TRIGGERS_SUBCOLLECTION))
        self._delete_subcollection(doc_ref.collection(RELATIONSHIPS_SUBCOLLECTION))
        self._delete_subcollection(doc_ref.collection(RELATIONSHIP_SUPPRESSIONS_SUBCOLLECTION))
        self._delete_subcollection(doc_ref.collection(UNIQUE_KEYS_SUBCOLLECTION))
        # Subscriptions are a property of what they hang off - here, a
        # materialized view, whose drop routes through this method. Nothing is
        # left to notify about, and an ordinary dataset simply has none.
        self._delete_subcollection(doc_ref.collection(LISTENERS_SUBCOLLECTION))
        doc_ref.delete()

        send_webhook(
            action="delete",
            workspace=self.workspace,
            collection=collection,
            resource_type=ResourceType.DATASET,
            resource_name=dataset_name,
            payload=dataset_deleted_payload(location=location, dropped_by=author),
        )

        emit_audit(
            "drop_dataset",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            location=location,
        )

    # The refusals `drop_dataset` makes, held apart from it so `drop_workspace`
    # can make the same ones, in the same words, before it deletes anything.

    @staticmethod
    def _refuse_drop_if_read(identifier: str, readers: Iterable[str]) -> None:
        if readers:
            raise MaterializedViewError(
                f"Cannot drop {identifier}: it is a source of materialized view(s) "
                f"{', '.join(sorted(readers))}. Drop those first."
            )

    def _fork_names_for_drop(self, identifier: str) -> list[str]:
        """The forks registered on `identifier`. An unreadable registry refuses
        the drop rather than permitting it: "no forks" is the answer that
        destroys other people's data."""
        try:
            return sorted(row.get("fork") or "?" for row in self.list_forks(identifier))
        except Exception as exc:
            raise ForkError(
                f"Cannot establish whether {identifier} has forks ({exc}). Refusing to "
                "drop it while that is unknown."
            ) from exc

    @staticmethod
    def _refuse_drop_if_forked(identifier: str, names: list[str]) -> None:
        if names:
            raise ForkError(
                f"Cannot drop {identifier}: it is the upstream of {len(names)} fork(s) "
                f"({', '.join(names)}), whose data is its data. Detach them first "
                f"(ALTER TABLE <fork> DETACH), or drop them."
            )

    def _blob_name(self, path: str) -> str:
        """Strip the `gs://<bucket>/` prefix off a path, leaving the blob name."""
        prefix = f"gs://{self.gcs_bucket}/"
        if path.startswith(prefix):
            return path[len(prefix) :]
        return path

    def _copy_object(self, source_path: str, target_path: str) -> None:
        """Copy one object, preferring a server-side copy.

        `copy_blob` is server-side: the bytes never travel through this process,
        which is what makes moving a large dataset merely slow rather than
        impossible. The FileIO read/write path is the fallback for a catalog
        with no GCS bucket configured (local/test FileIO).
        """
        if self._storage_client is not None and self.gcs_bucket:
            bucket = self._storage_client.bucket(self.gcs_bucket)
            bucket.copy_blob(
                bucket.blob(self._blob_name(source_path)),
                bucket,
                self._blob_name(target_path),
            )
            return

        with self.io.new_input(source_path).open() as handle:
            data = handle.read()
        out = self.io.new_output(target_path).create()
        out.write(data)
        out.close()

    def rename_dataset(
        self, identifier: str, new_identifier: str, author: str | None = None
    ) -> None:
        """Rename a dataset. Metadata only: no data file, manifest or byte moves.

        ONE Firestore transaction reads the dataset's document and everything
        under it, creates the same documents under the new name, and deletes
        the old ones. It commits whole or not at all, so there is no state in
        which both names exist or neither does, and there is no storage I/O to
        interleave with it (docs/design/RENAME_METADATA_ONLY_DESIGN.md).

        That is only sound because the dataset's `location` is carried over
        VERBATIM and nothing derives it from a name any more: `create_dataset`
        mints a fresh, never-reused location, so the vacated name cannot be
        bound to the prefix the renamed dataset still owns. (A dataset created
        before that has a location derived from its name; no create produces
        that prefix again, so it is as safe to rename. A dataset whose document
        records NO location - a stub projected from an external catalog - is
        refused with `DatasetLocationReusable`, never given a guessed one.)

        What moves, as documents: the dataset document (every field, so vector
        index definitions and the like ride along), `schemas`, `snapshots`,
        `tags`, `relationships`, `relationship-suppressions` and `unique-keys` (their
        near address rewritten), and the orphan quarantine, whose entries name paths
        that have not changed. The maintenance `lease` does not: it is a claim
        by a holder that knows the dataset by its old name.

        Refused, as before: a locked dataset, a materialized view, a dataset
        wearing triggers, either end of a fork (both ends record the other by
        name, and rewriting them is a separate decision), a source that does
        not exist, and a target that does. The target name is also checked
        against views and tasks, which share the dataset namespace.

        NOT part of the transaction, and not retried by re-running it:
        repointing relationships declared on OTHER datasets that point at this
        one (they are other documents, possibly mid-commit), the webhook and
        the audit record. A crash after the commit loses the webhook and audit,
        and leaves stale inbound rows for `integrity.py` to find.

        Re-running after the commit is well-defined: the source is gone, so it
        raises `DatasetNotFound` - or `DatasetAlreadyExists` if the old name has
        since been recreated, because the target still exists. It never renames
        a second time. It cannot tell "already renamed" from "never existed";
        an exactly idempotent retry would need an expected dataset id.

        Args:
            identifier: Current identifier, 'collection.dataset'
            new_identifier: New identifier, 'collection.dataset'. May name a
                different collection; the workspace is always this catalog's.
            author: The identity making the change - None when unauthenticated,
                never substituted (see audit.emit_audit).

        Raises:
            DatasetNotFound: If the source does not exist.
            DatasetAlreadyExists: If the target already exists.
            NameInUse: If the target name is held by a view or a task.
            DatasetLocked: If the source's `locked-by` field is set.
            MaterializedViewError: If the source is a materialized view or has triggers.
            ForkError: If the source is, or has, a fork - or that is unknowable.
            DatasetLocationReusable: If the source's document records no location.
            RenameTooLarge: If Firestore refuses the one transaction (too many
                snapshot documents); nothing is changed.
            ValueError: If source and target are the same.
        """
        if identifier == new_identifier:
            raise ValueError(f"rename source and target are the same: {identifier}")

        collection, dataset_name = identifier.split(".")
        new_collection, new_dataset_name = new_identifier.split(".")

        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        new_doc_ref = self._dataset_doc_ref(new_collection, new_dataset_name)

        # (where the documents are, where they go, how a document is rewritten
        # on the way, ids that are deleted but not carried). Everything under the dataset that is ITS metadata and
        # still means the same thing under another name.
        def _relocated(payload):
            return {**payload, "collection": new_collection, "dataset": new_dataset_name}

        def _verbatim(payload):
            return payload

        carried = [
            (doc_ref.collection("schemas"), new_doc_ref.collection("schemas"), _verbatim, ()),
            (
                self._snapshots_collection(collection, dataset_name),
                self._snapshots_collection(new_collection, new_dataset_name),
                _verbatim,
                (),
            ),
            (
                self._tags_collection(collection, dataset_name),
                self._tags_collection(new_collection, new_dataset_name),
                _verbatim,
                (),
            ),
            # The near address is denormalised onto every row, so a verbatim copy
            # would leave each one claiming to belong to the dataset that no
            # longer exists - and the reverse lookup and the workspace-wide
            # query read exactly these fields rather than the path.
            (
                self._relationships_collection(collection, dataset_name),
                self._relationships_collection(new_collection, new_dataset_name),
                _relocated,
                (),
            ),
            # Rejections travel for a sharper reason than tags do: dropping them
            # would have inference re-propose every pair the owner turned down.
            (
                self._relationship_suppressions_collection(collection, dataset_name),
                self._relationship_suppressions_collection(new_collection, new_dataset_name),
                _relocated,
                (),
            ),
            (
                self._unique_keys_collection(collection, dataset_name),
                self._unique_keys_collection(new_collection, new_dataset_name),
                _relocated,
                (),
            ),
            (
                doc_ref.collection(MAINTENANCE_SUBCOLLECTION),
                new_doc_ref.collection(MAINTENANCE_SUBCOLLECTION),
                _verbatim,
                (LEASE_DOCUMENT,),
            ),
        ]

        @firestore.transactional
        def _rename(transaction) -> dict:
            # EVERY read first: a Firestore transaction refuses a read that
            # follows a write in the same transaction.
            source = doc_ref.get(transaction=transaction)
            if not source.exists:
                raise DatasetNotFound(f"Dataset not found: {identifier}")
            data = source.to_dict() or {}

            # Same precedence as drop_dataset - the two-person deniability lock
            # outranks any operation that would move the dataset out from under it.
            if data.get("locked-by") is not None:
                raise DatasetLocked(f"Dataset is locked: {identifier}")

            # v1: a materialized view, or any dataset wearing triggers, cannot
            # be renamed. Trigger documents and MV source lists reference names,
            # and chasing that reference graph through a rename is not worth it
            # yet - drop the MV (or its triggers) first, recreate under the new
            # name.
            if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
                raise MaterializedViewError(f"Cannot rename a materialized view: {identifier}")
            triggers = self._triggers_collection(collection, dataset_name)
            if any(True for _ in triggers.stream(transaction=transaction)):
                raise MaterializedViewError(
                    f"Cannot rename a dataset with triggers attached: {identifier}"
                )

            # v1: a dataset in a fork relationship, either end, cannot be
            # renamed (docs/design/FORKS_DESIGN.md S5.3). Both sides record the other BY
            # NAME, so a rename has to rewrite the other end - very often in
            # another workspace, on a document `save_dataset_metadata` writes
            # whole with `set()`. A read-modify-write against a document that
            # may be committing at that moment can destroy the commit, which is
            # a far worse outcome than a refusal. Detach the fork (ALTER TABLE
            # <fork> DETACH) and rename, or rename before forking.
            #
            # An unreadable registry refuses the rename: "no forks" is the
            # answer that breaks other people's data.
            try:
                forks = [
                    (row.to_dict() or {}).get("fork") or row.id.replace(":", ".")
                    for row in self._forks_collection(identifier).stream(transaction=transaction)
                ]
            except Exception as exc:
                raise ForkError(
                    f"Cannot establish whether {identifier} has forks ({exc}). Refusing to "
                    "rename it while that is unknown."
                ) from exc
            if forks:
                raise ForkError(
                    f"Cannot rename {identifier}: {len(forks)} fork(s) record it by name "
                    f"({', '.join(sorted(forks))}). Detach them first (ALTER TABLE <fork> DETACH)."
                )
            if Fork.from_dict(data.get("fork")) is not None:
                raise ForkError(
                    f"Cannot rename {identifier}: it is a fork, and its upstream records it "
                    "by name. Detach it first (ALTER TABLE <fork> DETACH)."
                )

            # The location is carried over as stored. No fallback to a derived
            # value: a dataset with no recorded location (a stub projected from
            # an external catalog has none) is not renamed, not guessed at.
            location = data.get("location")
            if not location:
                raise DatasetLocationReusable(
                    f"Cannot rename {identifier}: its document records no location."
                )
            if new_doc_ref.get(transaction=transaction).exists:
                raise DatasetAlreadyExists(f"Dataset already exists: {new_identifier}")
            for kind, ref in (
                ("view", self._view_doc_ref(new_collection, new_dataset_name)),
                ("task", self._task_doc_ref(new_collection, new_dataset_name)),
                (
                    "property graph",
                    self._property_graph_doc_ref(new_collection, new_dataset_name),
                ),
            ):
                if ref.get(transaction=transaction).exists:
                    raise NameInUse(
                        f"{new_identifier} already exists as a {kind}. Tables, views, tasks "
                        "and property graphs share one namespace, so a name identifies "
                        "exactly one of them."
                    )

            # Read every child now, while reads are still allowed; each is
            # carried, or (the lease) only deleted.
            children = []
            for source_collection, target_collection, rewrite, skip in carried:
                for child in source_collection.stream(transaction=transaction):
                    target = None if child.id in skip else target_collection.document(child.id)
                    children.append((child, target, rewrite))
            staged["documents"] = len(children) + 1

            # Writes. The new document goes in whole, with `location` untouched.
            transaction.set(
                new_doc_ref,
                {
                    **data,
                    "name": new_dataset_name,
                    "collection": new_collection,
                    "timestamp-ms": int(time.time() * 1000),
                },
            )
            # Firestore never cascades: the old document's subcollections are
            # deleted explicitly, or they are left as ghost paths.
            for child, new_child_ref, rewrite in children:
                if new_child_ref is not None:
                    transaction.set(new_child_ref, rewrite(child.to_dict() or {}))
                transaction.delete(child.reference)
            transaction.delete(doc_ref)
            moved = sum(1 for _child, target, _rewrite in children if target is not None)
            return {"location": location, "documents_moved": moved + 1}

        # shortcut: the whole rename is ONE Firestore commit, so it is bounded by
        # Firestore's per-request size (10 MiB). Every snapshot document is
        # written and deleted in it, so somewhere in the thousands of snapshots
        # a dataset becomes too big to rename. Firestore refuses atomically -
        # nothing has changed - and the caller is told what to do about it.
        staged: dict = {}
        try:
            result = _rename(self.firestore_client.transaction())
        except InvalidArgument as exc:
            if "documents" not in staged:
                raise  # refused before any write was staged: not a size problem
            raise RenameTooLarge(
                f"Cannot rename {identifier}: Firestore refused the rename transaction "
                f"({staged['documents']} documents to move, each written and deleted). "
                "Nothing was changed. Expire old snapshots to make it smaller, then "
                f"retry. ({exc})"
            ) from exc
        location = result["location"]

        # Inbound references follow the rename rather than breaking. A renamed
        # dataset is the SAME dataset - its snapshots, tags and relationships
        # all travelled above - so a reference to it still names the data it
        # meant. Breaking these would report a data problem where there is
        # none; a drop is the opposite case and is handled as one.
        # Non-fatal: the rename has committed, and raising here would report a
        # failure for something that cannot be undone. An inbound row left
        # pointing at the old name is a stale reference, which `fsck` finds.
        try:
            self._repoint_inbound_relationships(
                collection,
                dataset_name,
                new_collection,
                new_dataset_name,
                author=author,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "could not repoint inbound relationships from %s.%s to %s.%s: %s: %s - "
                "they still name the old dataset and will be found by fsck",
                collection,
                dataset_name,
                new_collection,
                new_dataset_name,
                type(exc).__name__,
                exc,
            )

        send_webhook(
            action="rename",
            workspace=self.workspace,
            collection=new_collection,
            resource_type=ResourceType.DATASET,
            resource_name=new_dataset_name,
            payload=dataset_renamed_payload(
                old_identifier=identifier,
                new_identifier=new_identifier,
                old_location=location,
                new_location=location,
                renamed_by=author,
            ),
        )

        emit_audit(
            "rename_dataset",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=new_collection,
            resource=new_dataset_name,
            author=author,
            old_identifier=identifier,
            new_identifier=new_identifier,
            location=location,
            documents_moved=result["documents_moved"],
        )

    def _reclaim_paths(self, paths) -> dict:
        """Delete an explicit set of storage paths, reporting rather than raising.

        Takes the paths themselves, never a prefix to expand. Callers know
        exactly which objects they have superseded; re-deriving that set from a
        listing would also catch anything written under the same prefix in the
        meantime, which is the failure mode this codebase is deliberately out
        of the business of.
        """
        deleted = 0
        failed = 0
        for path in sorted(paths):
            try:
                self.io.delete(path)
                deleted += 1
            except (AttributeError, ValueError, OSError) as exc:
                logger.error("Could not delete %s: %s", path, exc)
                failed += 1
        return {"files_deleted": deleted, "files_failed": failed}

    # --- Workspace lifecycle (drop / lock) ------------------------------
    #
    # These methods execute the state change and record who asked - they do
    # NOT enforce identity rules (e.g. "a different owner must unlock").
    # That authorization decision lives in the calling engine
    # (opteryx.managers.permissions.can_perform_workspace_action, via
    # opteryx-access's ACTION_ROLES), which originates both the decision and
    # the call with nothing in between - see DROP WORKSPACE's binder step.

    def drop_workspace(self, author: str) -> None:
        """Permanently drop this workspace.

        An EXTERNALLY-BOUND workspace is unlinked instead - see
        `_unlink_bound_workspace`, which this delegates to. Its datasets are
        someone else's, so nothing below applies to it: no dataset is dropped,
        no storage is reclaimed, and the bound catalog is never called. The
        rest of this describes a workspace that domiciles its own data.

        Drops every property graph and every task, then every materialized
        view, then every remaining dataset, then every view, then every
        now-empty collection document itself, in every collection, their
        storage reclaimed; policy.opteryx's access grants for this workspace
        (`$policies/access` - a different service's data, sharing this same
        Firestore database, with no webhook consumer of its own to clean it
        up); its favourites, fieldnotes, secrets and billing index; then the
        workspace's own `$properties` document. No grace
        period, no restore - turning off `deletion_protection`
        (checked here, via `_assert_not_deletion_protected`) is the
        deliberate signal of intent; there is nothing left to undo, and
        nothing left in Firestore or on disk, after this returns.

        Property graphs and tasks go before anything that owns data.
        `drop_collection` refuses a collection still holding either, and by
        the time it is reached every dataset is gone: until 0.4.228 this
        method dropped neither, so a workspace with one graph lost all its
        tables and then raised `CollectionNotEmpty`, before any storage was
        reclaimed and with the locations no longer readable by a re-run.
        First also means no schedule or signal can start a task against a
        half-dropped workspace. A task's own schedule or signal trigger goes
        with it (see `drop_task`); a commit trigger that fires a task lives on
        the dataset whose commits fire it, and goes with that dataset.

        Any new kind of object `drop_collection` counts in its `holders` must
        be dropped here too.

        Everything that would refuse a drop is looked for BEFORE the first
        delete, across every collection (see `_plan_dataset_drops`), so a
        refusal leaves the workspace as it was: a locked collection
        (`CollectionLocked`) or dataset (`DatasetLocked`), a dataset with a fork
        in another workspace (`ForkError`), and a dataset read by a materialized
        view in another workspace (`MaterializedViewError`). The last two are
        real, external dependencies this operation must not silently override.
        A blocker created while the drop is running can still stop it partway.

        Datasets and materialized views then go in dependency order,
        workspace-wide: a materialized view before the datasets it reads, a fork
        before its upstream, whatever collections they are in. `drop_dataset`
        refuses the other way round.

        Reuses the public per-kind drops (`drop_dataset`, `drop_task` and so
        on) per item, none of which touch storage, and then reclaims that
        storage itself, inline. Every dataset's location is read BEFORE the drops begin, while
        the dataset documents still exist to be read - the one moment those
        locations are known to be correct. Nothing is persisted and nothing is
        deferred, so there is no window in which a recorded location could come
        to mean something else. Leaving this to the reconciliation pass instead
        would strand a dropped workspace's files in the bucket until that pass
        next ran, breaking this method's promise that nothing is left on disk
        after it returns.

        A reclaim failure on any one location (it could not be listed, or a file
        in it would not delete) raises `WorkspaceStorageReclaimFailed` rather than reporting a
        clean drop. Every dataset/view/collection has been dropped by that
        point, and their documents were the only record of the locations, so
        the files left behind wait for the orphan sweep: a re-run does NOT
        retry them. What a re-run does is finish the drop - the access grants,
        the other workspace-level documents and `$properties`, all held back by
        the failure - and it reports success without looking at storage again.

        Raises `WorkspaceDeletionProtected` if the workspace is
        deletion-protected. This is the only thing that flag ever guarded -
        it protects the workspace itself, not the assets inside it.
        """
        if author is None:
            raise ValueError("author must be provided when dropping a workspace")

        self._assert_not_deletion_protected()

        # An externally-bound workspace is UNLINKED, not emptied: its tables
        # live in someone else's catalog and this one has no business deleting
        # them. Decided here, from the binding on this workspace's own
        # `$properties`, rather than by the caller - a caller that got this
        # wrong in the deleting direction would destroy data this catalog does
        # not own, so the choice must not be theirs to make.
        if (self.get_workspace_properties() or {}).get("catalog"):
            self._unlink_bound_workspace(author=author)
            return

        collections = list(self.list_collections())

        # Read every dataset's location up front, straight off the dataset
        # documents, while they still exist. Streaming the subcollection rather
        # than going through `list_datasets()` catches materialized views'
        # backing datasets too, whatever their `dataset-type`. This is the only
        # point at which these locations are known-correct, and they are used
        # before this call returns - never written down.
        #
        # The same pass looks for locks, for the reason `_plan_dataset_drops`
        # gives: nothing below this block may run until every refusal is ruled out.
        doomed_locations = []
        for collection in collections:
            collection_data = self._collection_ref(collection).get().to_dict() or {}
            if collection_data.get("locked-by") is not None:
                raise CollectionLocked(f"Collection is locked: {collection}")
            for dataset_doc in self._datasets_collection(collection).stream():
                data = dataset_doc.to_dict() or {}
                if data.get("locked-by") is not None:
                    raise DatasetLocked(f"Dataset is locked: {collection}.{dataset_doc.id}")
                if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
                    for source in data.get("source-tables") or []:
                        # Raises for a source in another workspace, whose refresh
                        # trigger this handle cannot remove.
                        self._local_parts(source)
                if data.get("location"):
                    doomed_locations.append(data["location"])
        dataset_drops = self._plan_dataset_drops(collections)

        # Before any dataset, because drop_collection refuses a collection that
        # still holds either: found only there, they stop the drop after every
        # table is gone and before any storage is reclaimed.
        for collection in collections:
            for graph in list(self.list_property_graphs(collection)):
                self.drop_property_graph((collection, graph), author=author)
            for task in list(self.list_tasks(collection)):
                self.drop_task((collection, task), author=author)

        for identifier, is_view, forks in dataset_drops:
            # Every reader and fork in this workspace has gone by now, and
            # normally took its record on this dataset with it. One left by a
            # clone or registration that failed partway has nothing to take it,
            # and would refuse this drop for something that does not exist.
            for trigger in self.list_triggers(identifier):
                target = trigger.get("target-view")
                if (
                    trigger.get("kind") == MV_REFRESH_TRIGGER_KIND
                    and target
                    and self._is_local(target)
                ):
                    self.drop_trigger(identifier, trigger["name"], author=author, missing_ok=True)
            for fork in forks:
                self.deregister_fork(identifier, fork)
            if is_view:
                self.drop_materialized_view(identifier, author=author)
            else:
                self.drop_dataset(identifier, author=author)

        for collection in collections:
            for view in list(self.list_views(collection)):
                self.drop_view(f"{collection}.{view}", author=author)

        for collection in collections:
            # The collection document itself, not just its datasets/views -
            # left behind otherwise, since Firestore does not cascade a
            # delete into (or out of) a parent. CollectionNotFound is
            # tolerated: a collection created only implicitly, by a dataset
            # inside it rather than through create_collection() explicitly,
            # stops existing on its own once that last child is gone -
            # Firestore has no document that doesn't exist through either
            # its own data or a live descendant. drop_dataset/drop_view have
            # the same tolerance built in for the same reason; this is that
            # rule applied one level up.
            try:
                self.drop_collection(collection, author=author)
            except CollectionNotFound:
                pass

        from .catalog.deep_clean import DatasetDeepClean

        # Listing each doomed location is safe in a way that listing a dropped
        # *dataset's* prefix would not be: every dataset in this workspace has
        # just been dropped, so nothing can still be writing here, and the
        # workspace itself ceases to exist a few lines below.
        lister = DatasetDeepClean(self, author=author, agent="drop-workspace")
        failed = []
        for location in doomed_locations:
            try:
                files = lister.get_all_physical_files(location, strict=True)
            except Exception as exc:  # noqa: BLE001 - storage listing boundary
                logger.error("Could not list files under %s: %s", location, exc)
                failed.append({"location": location, "reason": "list-failed", "error": str(exc)})
                continue

            result = self._reclaim_paths(files)
            if result["files_failed"]:
                failed.append(
                    {
                        "location": location,
                        "reason": "partial-delete",
                        "files_failed": result["files_failed"],
                    }
                )

        if failed:
            # Stops short of $properties so the failure is reported before the
            # workspace is gone, and a re-run can finish the drop. It cannot
            # retry these locations - see WorkspaceStorageReclaimFailed.
            raise WorkspaceStorageReclaimFailed(
                f"Dropped every dataset/view in {self.workspace!r}, but "
                f"{len(failed)} of {len(doomed_locations)} "
                f"storage location(s) could not be confirmed reclaimed: "
                f"{failed}. Files left there wait for the orphan sweep; "
                f"re-running the drop does not retry them. The workspace's "
                f"$properties document was NOT deleted - re-run the drop to "
                f"finish removing the workspace."
            )

        # $policies/access is policy.opteryx's own data - the access grants
        # for this workspace - not opteryx_catalog's. It lives here anyway,
        # in the same `catalogs` Firestore database the two services
        # deliberately share, and policy.opteryx has no webhook consumer
        # for workspace deletion to clean it up itself (checked: there is
        # none). Left behind, this is not just an orphan - if this
        # workspace name is ever reused, its old grants would silently
        # reactivate for whatever gets created under the same name next,
        # handing out access nobody asked for to data that has nothing to
        # do with why those grants existed. Cleared here directly rather
        # than left to a cross-service webhook that does not exist and
        # would add its own delivery-reliability question if it did.
        self._delete_subcollection(self._catalog_ref.document("$policies").collection("access"))

        # Favourites (`$favourites/starred`), for the same reason as the
        # grants and keyed by the same principal: left behind, they silently
        # reactivate if this workspace name is ever reused, and the next
        # workspace created under it arrives already starred by strangers -
        # which its owner can neither see the cause of nor clear. Not caught
        # by the `$`-skipping loop above, so cleared by name. See
        # favourites.py.
        self._delete_subcollection(
            self._catalog_ref.document(FAVOURITES_DOC).collection(STARRED_SUBCOLLECTION)
        )

        # Fieldnotes (`$fieldnotes/items`, defined and served by
        # control.opteryx) and each principal's starred fieldnotes
        # (`$fieldnotes/starred`). Workspace-level assets with no other
        # cleanup: left behind, a workspace later created under this name
        # opens already holding someone else's live pages, which run against
        # ITS data for anyone who can read it. Cleared by name for the same
        # reason as the favourites.
        self._delete_fieldnotes()

        # Customer secrets (`$secrets/items`, see secrets/store.py). Sealed
        # under the billing account's key and bound to this workspace's NAME,
        # so if the same account reuses the name they open again: credentials
        # for someone's storage, live in a workspace nobody gave them to.
        self._delete_subcollection(self._secrets_collection())

        # The billing index (`$billing/billing-account`), for a sharper reason
        # than the grants: the account listing and the storage-billing sweep
        # are DRIVEN by it. Left behind, a dropped workspace does not merely
        # linger as an orphan - it keeps appearing in its account's rail and
        # keeps being attributed in billing, resurrected by the one document
        # that says who it belonged to. Cleared before `$properties` so that a
        # crash between the two leaves an unindexed-but-present workspace (the
        # backfill's case) rather than an indexed-but-absent one.
        self._delete_subcollection(
            self._catalog_ref.document(BILLING_DOC).collection(BILLING_ACCOUNT_SUBCOLLECTION)
        )

        self._catalog_ref.document("$properties").delete()

        send_webhook(
            action="delete",
            workspace=self.workspace,
            collection=None,
            resource_type=ResourceType.WORKSPACE,
            resource_name=self.workspace,
            payload=workspace_deleted_payload(dropped_by=author),
        )

        emit_audit(
            "drop_workspace",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
        )

    def _is_local(self, table: str) -> bool:
        """Whether a stored dataset name, qualified or relative, is in this workspace."""
        parts = table.split(".")
        return len(parts) == 2 or (len(parts) > 2 and parts[0] == self.workspace)

    def _plan_dataset_drops(self, collections: list[str]) -> list[tuple[str, bool, list[str]]]:
        """Every dataset in `collections`, in an order `drop_dataset` accepts.

        Returns `(identifier, is a materialized view, its forks)`, with each
        materialized view ahead of the datasets it reads and each fork ahead of
        its upstream. Both rules in ONE order, because they interleave: a view
        can read a fork of another view.

        Reads only, and raises what `drop_dataset` would - `ForkError`,
        `MaterializedViewError` - for a fork or a view in another workspace.
        `drop_workspace` calls it before deleting anything: raised by
        `drop_dataset` itself, the same refusal comes after other tables have
        gone, before their storage is reclaimed, and with their locations no
        longer readable by a re-run.
        """
        views = [f"{c}.{name}" for c in collections for name in self.list_materialized_views(c)]
        is_view = dict.fromkeys(views, True)
        for collection in collections:
            for name in self.list_datasets(collection):
                is_view.setdefault(f"{collection}.{name}", False)

        forks: dict[str, list[str]] = {}
        order: TopologicalSorter[str] = TopologicalSorter()
        for identifier in is_view:
            readers = self._materialized_views_reading(identifier)
            self._refuse_drop_if_read(identifier, [r for r in readers if not self._is_local(r)])
            names = self._fork_names_for_drop(identifier)
            self._refuse_drop_if_forked(identifier, [n for n in names if not self._is_local(n)])
            forks[identifier] = names
            first = {".".join(self._local_parts(name)) for name in (*readers, *names)}
            # One with no document of its own is a leftover record, not a drop.
            order.add(identifier, *sorted(first & is_view.keys()))
        try:
            ordered = list(order.static_order())
        except CycleError as exc:
            # A view redefined to read a fork of itself.
            raise MaterializedViewError(
                f"Cannot drop workspace {self.workspace}: its materialized views and forks "
                f"depend on each other in a loop ({' -> '.join(exc.args[1])}). Drop one of "
                "the views, or detach the fork, first."
            ) from exc
        return [(identifier, is_view[identifier], forks[identifier]) for identifier in ordered]

    def _delete_fieldnotes(self) -> None:
        """Clear `$fieldnotes`: its items, every star list, then the document."""
        fieldnotes = self._catalog_ref.document(FIELDNOTES_DOC)
        self._delete_subcollection(fieldnotes.collection("items"))
        self._delete_subcollection(fieldnotes.collection("starred"))
        fieldnotes.delete()

    def _unlink_bound_workspace(self, author: str) -> None:
        """Drop an externally-bound workspace by unlinking it.

        The tables of a bound workspace live in the catalog it is bound to.
        What is in Firestore is a PROJECTION of that catalog's listing - stub
        documents carrying a name, a collection, and at most a schema and some
        statistics (see stub_projection._stub_document). So unlinking deletes
        the projection, the workspace's access grants and its `$properties` -
        and the external catalog is not called at all. Nothing in the bound
        catalog is dropped, renamed or otherwise touched; a workspace can be
        unlinked and re-bound with its tables entirely unaware.

        Deliberately NOT built out of `drop_dataset`, the way `drop_workspace`
        is. That path reads each dataset's storage location and deletes the
        files behind it, which is right for datasets this catalog domiciles and
        meaningless for a stub, which has no location and no files. Running it
        here would ask the storage layer to reclaim addresses that were never
        ours, and there is no reclaim step at all in what follows because there
        is nothing to reclaim.

        `deletion_protection` has already been checked by the caller: unlinking
        is not a lesser act needing a lesser gate. It destroys the binding and
        the grants, and re-establishing them means re-provisioning a credential
        this catalog cannot recover on its own.
        """
        for collection_doc in list(self._catalog_ref.list_documents()):
            if collection_doc.id.startswith("$"):
                continue
            collection = collection_doc.id
            # What this catalog does own in a bound workspace. Tasks first: the clock finds
            # a schedule by its own document, so one left behind keeps firing.
            for task in list(self.list_tasks(collection)):
                self.drop_task((collection, task), author=author)
            for graph in list(self.list_property_graphs(collection)):
                self.drop_property_graph((collection, graph), author=author)
            for view in list(self.list_views(collection)):
                self.drop_view((collection, view), author=author)
            for record in list(self._external_tables_collection(collection).stream()):
                self._delete_external_record(
                    self._external_tables_collection(collection).document(record.id)
                )
            self._delete_subcollection(collection_doc.collection("datasets"))
            collection_doc.delete()

        # policy.opteryx's grants for this workspace, cleared for exactly the
        # reason drop_workspace clears them: left behind, they silently
        # reactivate if this workspace name is ever reused.
        self._delete_subcollection(self._catalog_ref.document("$policies").collection("access"))

        # And the favourites, for the reason drop_workspace gives: a star
        # left behind reactivates on name reuse exactly as a grant does.
        self._delete_subcollection(
            self._catalog_ref.document(FAVOURITES_DOC).collection(STARRED_SUBCOLLECTION)
        )

        # And the fieldnotes, for the reason drop_workspace gives: a page
        # left behind runs against whatever is created under this name next.
        self._delete_fieldnotes()

        # And the secrets, for the reason drop_workspace gives.
        self._delete_subcollection(self._secrets_collection())

        # And the billing index, for the reason drop_workspace gives: it is
        # what the account listing and billing attribution read, so a stale
        # one resurrects the workspace rather than merely littering.
        self._delete_subcollection(
            self._catalog_ref.document(BILLING_DOC).collection(BILLING_ACCOUNT_SUBCOLLECTION)
        )

        self._catalog_ref.document("$properties").delete()

        send_webhook(
            action="delete",
            workspace=self.workspace,
            collection=None,
            resource_type=ResourceType.WORKSPACE,
            resource_name=self.workspace,
            payload=workspace_deleted_payload(dropped_by=author),
        )

        emit_audit(
            "unlink_workspace",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
        )

    def lock_workspace(self, author: str) -> None:
        """Set the two-person-deniability lock on this workspace."""
        if author is None:
            raise ValueError("author must be provided when locking a workspace")

        now_ms = int(time.time() * 1000)
        self._catalog_ref.document("$properties").update(
            {"locked-by": author, "locked-at-ms": now_ms}
        )

        send_webhook(
            action="lock",
            workspace=self.workspace,
            collection=None,
            resource_type=ResourceType.WORKSPACE,
            resource_name=self.workspace,
            payload=workspace_locked_payload(locked_by=author),
        )

        emit_audit(
            "lock_workspace",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
        )

    def unlock_workspace(self, author: str) -> None:
        """Clear the lock set by `lock_workspace`."""
        if author is None:
            raise ValueError("author must be provided when unlocking a workspace")

        self._catalog_ref.document("$properties").update({"locked-by": None, "locked-at-ms": None})

        send_webhook(
            action="unlock",
            workspace=self.workspace,
            collection=None,
            resource_type=ResourceType.WORKSPACE,
            resource_name=self.workspace,
            payload=workspace_unlocked_payload(unlocked_by=author),
        )

        emit_audit(
            "unlock_workspace",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
        )

    def _assert_not_deletion_protected(self) -> None:
        """Refuse deletion of this workspace while it is deletion-protected.

        **On by default** (see `_guard_is_on`): a workspace is protected from
        birth, and deleting one is a deliberate two-step - turn the flag off,
        then delete. Losing a whole workspace is not something an operator
        should be able to do in a single statement they half-meant, and the
        cost of the default being wrong is one extra statement.

        Scope is the workspace itself and nothing else: `deletion_protection`
        does not guard the datasets, collections or views inside it. Per-asset
        protection is the `locked-by` two-person lock, which is a separate
        mechanism with separate semantics.

        Read fresh from Firestore every time rather than cached on the handle: a
        cached flag would let a long-lived catalog object delete the workspace
        after protection was switched on elsewhere, which is exactly the case
        the setting exists to prevent.

        A Firestore read error propagates rather than being swallowed into
        "not protected".
        """
        if _guard_is_on(self.get_workspace_properties(), DELETION_PROTECTION_PROPERTY):
            raise WorkspaceDeletionProtected(
                f"Cannot delete workspace '{self.workspace}': it is deletion-protected "
                "(workspaces are protected unless the flag is explicitly turned off). "
                f"Clear it with ALTER WORKSPACE {self.workspace} "
                f"SET {DELETION_PROTECTION_PROPERTY} TO OFF."
            )

    def get_workspace_properties(self) -> dict:
        """Return the workspace's `$properties` document as a plain dict.

        This is the whole document, lifecycle fields included, so callers can
        read `owner`, `billing-account-id`, `deleted-at-ms`, `locked-by` and any
        settable property in one go. Returns `{}` when the document does not
        exist - a workspace whose `$properties` never got written (the
        constructor's write is best-effort) reads as "no properties", not as an
        error, because every field it holds is optional.

        Unlike the constructor's read this does NOT gate on `deleted-at-ms`;
        reading a deleted workspace's properties is exactly how a caller finds
        out that it is deleted.
        """
        doc = self._catalog_ref.document("$properties").get()
        self._note_binding(doc)
        if not doc.exists:
            return {}
        return doc.to_dict() or {}

    # ------------------------------------------------------------------
    # Egress lock
    # ------------------------------------------------------------------

    def _foreign_properties_ref(self, workspace: str):
        """The `$properties` document of any workspace in this database.

        Workspaces are sibling root collections of one Firestore database
        (`self._catalog_ref` is `client.collection(self.workspace)`), so a
        handle bound to one workspace can read another's properties without
        constructing a second catalog - which would re-run the constructor's
        existence and soft-delete gates and raise for exactly the workspaces
        an egress check most wants an answer about.
        """
        if workspace == self.workspace:
            return self._catalog_ref.document("$properties")
        return self.firestore_client.collection(workspace).document("$properties")

    def is_listed(self, workspace: str | None = None) -> bool:
        """Whether `workspace` (default: this one) appears in dataset listings.

        **On by default** (see `_guard_is_on`, whose "unset means the
        conventional answer" rule this shares): a workspace nobody has decided
        about is listed, and an unreadable `$properties` reads as listed too.
        That direction is deliberate - see `LISTED_PROPERTY`. Hiding a
        workspace whose owner did not ask for it hidden is the worse mistake.

        NOT A PERMISSION. This decides what a listing shows, never what a
        caller may read; see `LISTED_PROPERTY`.

        Read fresh every time, for the same reason `is_egress_restricted` is: a
        cached answer would keep publishing a workspace that has since asked
        to be left out.
        """
        workspace = workspace or self.workspace
        doc = self._foreign_properties_ref(workspace).get()
        if not doc.exists:
            return True
        return _guard_is_on(doc.to_dict() or {}, LISTED_PROPERTY)

    def is_egress_restricted(self, workspace: str | None = None) -> bool:
        """Whether `workspace` (default: this one) restricts egress.

        **On by default** (see `_guard_is_on`): unset reads as restricted, and
        so does a workspace with no `$properties` document at all. Sharing a
        workspace's data out is opt-in, not opt-out - the whole point is that
        `reader` should not silently carry the right to mirror the data
        somewhere else, and a default of "unrestricted until someone notices"
        would leave every workspace nobody has thought about wide open.

        A name matching no workspace reads as restricted too. That is
        fail-closed on a typo - and the only cost is a clear refusal on a copy
        that had no valid source to read anyway.

        Read fresh every time, for the same reason `_assert_not_deletion_protected`
        does: a cached answer would let a long-lived catalog handle keep copying
        after the lock went on.
        """
        workspace = workspace or self.workspace
        doc = self._foreign_properties_ref(workspace).get()
        if not doc.exists:
            return True
        return _guard_is_on(doc.to_dict() or {}, EGRESS_PROTECTION_PROPERTY)

    # ------------------------------------------------------------------
    # SECURE - sanctioned exemptions from the egress lock
    # ------------------------------------------------------------------

    def mark_secure(
        self, identifier: str, destinations: Iterable[str], author: str | None = None
    ) -> None:
        """Sanction one object to copy THIS workspace's data into `destinations`.

        The narrow alternative to clearing the lock. `ALTER WORKSPACE <source>
        SET egress_protection TO OFF` is the only exemption that exists without
        this, and it is a blunt one: it unlocks every copy out of the workspace,
        for everyone, until somebody puts it back. A SECURE object is one named
        statement, into named workspaces, revocable on its own.

        Recorded on THIS workspace because this workspace is the one being
        copied out of - see `SECURE_OBJECTS_PROPERTY` for why that placement is
        the enforcement and not merely the filing.

        `identifier` must be FULLY QUALIFIED. The object generally lives in
        another workspace, so there is no sensible workspace to complete a short
        name with: qualifying it here against `self.workspace` would silently
        sanction an object of the same name in the wrong place.

        `destinations` are WORKSPACE names, not relations. The question a source
        owner is answering is "may this thing put my rows in that workspace",
        and a copy is refused or allowed per crossing, so that is the grain the
        record is kept at.

        Args:
            identifier: fully-qualified object - a task, a materialized view.
            destinations: workspace names this object may copy into. Non-empty.
            author: the identity sanctioning it, for the audit record.

        Raises:
            ValueError: on a short identifier, empty destinations, or a
                destination naming this workspace (which is not egress at all).
        """
        if len(identifier.split(".")) < 3:
            raise ValueError(
                f"a SECURE object must be fully qualified as "
                f"'workspace.collection.name': {identifier}"
            )

        destinations = list(dict.fromkeys(destinations))
        if not destinations:
            raise ValueError(
                "a SECURE exemption must name at least one destination workspace; "
                "an exemption to nowhere exempts nothing"
            )
        if any("." in destination for destination in destinations):
            raise ValueError(
                f"SECURE destinations are workspace names, not relations: {destinations}"
            )
        if self.workspace in destinations:
            raise ValueError(
                f"{self.workspace} cannot be a SECURE destination for its own data - "
                "a copy that stays inside one workspace is not egress and is never refused"
            )

        # Only this entry: set(merge=True) combines it with the sanctions already
        # stored. Writing back a map read earlier would restore any sanction
        # withdrawn since that read.
        record = {
            "destinations": destinations,
            "secured-by": author,
            "secured-at-ms": int(time.time() * 1000),
        }
        self._catalog_ref.document("$properties").set(
            {SECURE_OBJECTS_PROPERTY: {identifier: record}}, merge=True
        )

        emit_audit(
            "mark_secure",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
            secured=identifier,
            destinations=destinations,
        )

    def clear_secure(
        self, identifier: str, author: str | None = None, missing_ok: bool = False
    ) -> None:
        """Withdraw an object's sanction. The next copy it attempts is refused."""
        from google.cloud.firestore_v1.field_path import FieldPath

        if identifier not in self._secure_objects():
            if missing_ok:
                return
            raise KeyError(f"{identifier} is not marked SECURE in {self.workspace}")

        # DELETE_FIELD, because set(merge=True) combines nested maps: writing the
        # map back without the key leaves the key, and the sanction, in place.
        # FieldPath escapes the dots in the identifier.
        self._catalog_ref.document("$properties").update(
            {FieldPath(SECURE_OBJECTS_PROPERTY, identifier).to_api_repr(): firestore.DELETE_FIELD}
        )

        emit_audit(
            "clear_secure",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
            secured=identifier,
        )

    def _secure_objects(self, workspace: str | None = None) -> dict:
        """`workspace`'s SECURE map, read fresh, `{}` for anything unreadable.

        Read fresh every time for the reason `is_egress_restricted` is: a cached
        answer would let a long-lived handle keep copying after a sanction was
        withdrawn.

        A missing document, a missing key, or a value that is not a map all read
        as no exemptions - which REFUSES rather than permits, so the shapes that
        mean "nothing to say here" resolve to the safe answer.
        """
        doc = self._foreign_properties_ref(workspace or self.workspace).get()
        if not doc.exists:
            return {}
        secured = (doc.to_dict() or {}).get(SECURE_OBJECTS_PROPERTY)
        if not isinstance(secured, dict):
            return {}
        return secured

    def list_secure(self, workspace: str | None = None) -> dict:
        """Everything `workspace` (default: this one) has sanctioned."""
        return self._secure_objects(workspace)

    def is_secure(self, identifier: str, destination: str, workspace: str | None = None) -> bool:
        """Whether `workspace` has sanctioned `identifier` to copy into `destination`.

        Both halves must match. The object alone is not enough: `writes` is a
        property of a statement that can be redefined, so an exemption that
        followed the object wherever it later pointed would let a redefinition
        collect a sanction it was never given.

        Anything malformed reads as NOT secure. This is the permitting half of a
        default-closed rule, which is the half that has to be conservative about
        records it does not understand - the opposite of `_guard_is_on`, and for
        the same reason.
        """
        record = self._secure_objects(workspace).get(identifier)
        if not isinstance(record, dict):
            return False
        destinations = record.get("destinations")
        if not isinstance(destinations, (list, tuple)):
            return False
        return destination in destinations

    def egress_verdict(
        self,
        source_workspaces: Iterable[str],
        destination_workspace: str,
        operation: str,
        secured: str | None = None,
    ) -> list[EgressRefusal]:
        """Every source workspace that refuses this copy, in first-seen order.

        The decision itself - `enforce_egress_policy` is this plus a raise, so
        there is one implementation of what egress protection means and not two
        that can drift. Callers that need to *compose* a refusal with something
        else (an engine reporting several reasons a statement cannot run, a UI
        listing what would have to change) read this; callers that just need the
        statement stopped use `enforce_egress_policy`.

        Empty means allowed. That makes an accidental empty return a silent
        permit, so a caller that could not reach this at all - a version skew, an
        unreachable store - must produce a refusal of its own rather than an
        empty list.

        Unlike the raising form this reads every crossing workspace's flag
        rather than stopping at the first refusal, which is the point: someone
        clearing egress on a three-workspace join should be told all three at
        once instead of discovering them one failed statement at a time. The
        extra reads happen only on the path that is already refusing.

        Args:
            source_workspaces: workspace of each table the copy reads.
            destination_workspace: workspace the copy writes into.
            operation: what is being attempted, for the message - e.g.
                "create materialized view mart.daily".
            secured: the fully-qualified object doing the copying, if it has an
                identity a source could have sanctioned - a task, a materialized
                view. A source workspace that has marked it SECURE for this
                destination does not refuse. None means "no object to check",
                which is not the same as "not sanctioned" but reaches the same
                answer, and is what an anonymous copy (a hand-typed CTAS)
                passes.
        """
        refusals: list[EgressRefusal] = []
        checked: set[str] = set()
        for source_workspace in source_workspaces:
            if source_workspace == destination_workspace or source_workspace in checked:
                continue
            checked.add(source_workspace)
            if self.is_egress_restricted(source_workspace):
                # The sanctioned exemption, read only once a workspace has
                # actually refused - so the ordinary allowed path costs nothing,
                # the same bargain the rest of this method makes.
                if secured and self.is_secure(secured, destination_workspace, source_workspace):
                    continue
                refusals.append(
                    EgressRefusal(
                        workspace=source_workspace,
                        destination=destination_workspace,
                        operation=operation,
                        secured=secured,
                    )
                )
        return refusals

    def enforce_egress_policy(
        self,
        source_workspaces: Iterable[str],
        destination_workspace: str,
        operation: str,
        secured: str | None = None,
    ) -> None:
        """Refuse a copy that would land a source workspace's data elsewhere.

        The shared gate behind every automated copy path: materialized-view
        creation and refresh here, CTAS in the engine. Callers that already
        know each source's workspace (the engine parses fully-qualified names)
        pass them directly; the MV paths in this class go through
        `enforce_materialized_view_egress`, which resolves them first.

        `enforce_` rather than this class's usual `_assert_` because these two
        are public and called across a duck-typed catalog boundary (the firing
        path, the engine): `unittest.mock` refuses any attribute starting with
        `assert`, so an `assert_`-named method is unusable on a stubbed catalog.

        The **source** workspace's flag decides, not the destination's: the
        property protects data leaving. A copy that stays inside the source
        workspace is not egress and is always allowed, whatever the flag says -
        which is what keeps the default-on posture liveable, since the ordinary
        same-workspace view or CTAS never touches this at all.

        Because the flag defaults to ON, a cross-workspace copy is refused
        until the *source* workspace's owner opts out. Sharing out is a
        decision someone makes, not a state a workspace drifts into.

        What this is NOT: containment. Anyone with read on the source can
        SELECT it and paste the rows anywhere they like, and this does nothing
        about that - it is leaky by construction, the same way a VPC Service
        Controls perimeter is an egress boundary rather than a permission. What
        it stops is the systematic, automated, recurring copy: the standing MV
        or CTAS that keeps a full mirror of someone else's data fresh forever
        off the back of a single `reader` grant. That is where the real leakage
        volume is, and it is the part a read grant is never understood to
        include.

        Args:
            source_workspaces: workspace of each table the copy reads.
            destination_workspace: workspace the copy writes into.
            operation: what is being attempted, for the error message - e.g.
                "create materialized view mart.daily".
            secured: the object doing the copying, for the SECURE exemption -
                see `egress_verdict`.

        Raises:
            EgressRestricted: if any source workspace differs from the
                destination, has `egress_protection` set, and has not marked
                `secured` as sanctioned for this destination.
        """
        refusals = self.egress_verdict(
            source_workspaces, destination_workspace, operation, secured=secured
        )
        if refusals:
            raise EgressRestricted(str(refusals[0]))

    # Fields on `$properties` that only their own dedicated methods may write.
    # `locked-by` gates real control flow (drop_dataset/drop_collection raise
    # Locked when it's set), so letting a generic property setter touch it
    # would let a caller clear a lock while bypassing lock_workspace /
    # unlock_workspace and the audit records and webhooks those emit.
    # `deleted-at-ms`/`deleted-by` are legacy fields from the soft-delete
    # model DROP WORKSPACE replaced - nothing reads them anymore, but they
    # stay reserved rather than becoming a plain writable property.
    _RESERVED_WORKSPACE_PROPERTIES = frozenset(
        {
            "timestamp-ms",
            "deleted-at-ms",
            "deleted-by",
            "locked-by",
            "locked-at-ms",
            # SECURE exemptions are shaped, and a malformed one fails OPEN
            # where a malformed guard flag fails closed: `destinations` written
            # as the string "platform" rather than a list would exempt every
            # destination whose name it contains, because membership on a string
            # is a substring test. Set them through `mark_secure`, which
            # validates the shape; `is_secure` refuses to read any other.
            SECURE_OBJECTS_PROPERTY,
        }
    )

    def set_workspace_properties(self, properties: dict, author: str | None = None) -> None:
        """Merge `properties` into the workspace's `$properties` document.

        A merge, not a replace: keys absent from `properties` are left as they
        are, so a caller setting one property cannot blank the rest by omission.
        To remove a property, set it to None explicitly.

        Args:
            properties: Property names to values. Must be non-empty.
            author: The identity making the change - None when unauthenticated,
                never substituted (see audit.emit_audit).

        Raises:
            ValueError: If `properties` is empty or names a reserved lifecycle
                field (see `_RESERVED_WORKSPACE_PROPERTIES`).
        """
        if not properties:
            raise ValueError("properties must be a non-empty mapping")

        reserved = sorted(set(properties) & self._RESERVED_WORKSPACE_PROPERTIES)
        if reserved:
            raise ValueError(
                f"Cannot set reserved workspace lifecycle field(s) {reserved} through "
                "set_workspace_properties; use the dedicated drop/restore/lock/unlock methods."
            )

        updates = dict(properties)
        updates["timestamp-ms"] = int(time.time() * 1000)

        # set(merge=True) rather than update() so a workspace whose $properties
        # doc was never written (the constructor's write is best-effort and
        # swallows Firestore errors) gets one here instead of raising NotFound.
        self._catalog_ref.document("$properties").set(updates, merge=True)

        emit_audit(
            "set_workspace_properties",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
            properties=sorted(properties),
        )

    def set_billing_account(self, account_id: str | None, author: str | None = None) -> None:
        """Record which billing account this workspace bills to - or that it
        bills to nobody - in ONE write.

        Two documents say who pays: `$properties['billing-account-id']`, the
        truth and the claim on the name, and `$billing/billing-account/current`,
        the copy a collection-group query can reach (see `billing_index.py`).
        They must never disagree, and they live in the same database precisely
        so that they cannot: both go in a single Firestore batch here, and
        either both land or neither does. Nothing else should write either one.

        `account_id=None` is the unbilled state - platform, test and reserved
        namespaces - and is legitimate: the truth reads None and the index
        document is removed, so the workspace is absent from every account's
        listing and unpriced in billing attribution rather than defaulted.

        `set(merge=True)` on `$properties` for the reason `set_workspace_properties`
        gives: the constructor's seeding write is best-effort, and a workspace
        whose document never landed gets one here instead of a NotFound.
        """
        now_ms = int(time.time() * 1000)
        batch = self.firestore_client.batch()
        batch.set(
            self._catalog_ref.document("$properties"),
            {"billing-account-id": account_id or None, "timestamp-ms": now_ms},
            merge=True,
        )
        if account_id:
            write_billing_index(
                self.firestore_client, self.workspace, account_id, batch=batch, now_ms=now_ms
            )
        else:
            clear_billing_index(self.firestore_client, self.workspace, batch=batch)
        batch.commit()

        emit_audit(
            "set_billing_account",
            resource_type=ResourceType.WORKSPACE,
            workspace=self.workspace,
            resource=self.workspace,
            author=author,
            billing_account=account_id,
        )

    def list_datasets(self, collection: str) -> Iterable[str]:
        coll = self._datasets_collection(collection)
        return [doc.id for doc in coll.stream()]

    def list_collections(self) -> Iterable[str]:
        """List top-level collections (documents) in this workspace."""
        try:
            return [col.id for col in self._catalog_ref.list_documents() if col.id[0] != "$"]
        except (ValueError, KeyError, AttributeError):
            return []

    def create_collection(
        self,
        collection: str,
        properties: dict | None = None,
        exists_ok: bool = False,
        author: str | None = None,
    ) -> None:
        """Create a collection document under the catalog.

        If `exists_ok` is False and the collection already exists, a KeyError is raised.

        A collection name may not contain a dot. Qualified names are split
        left-anchored with maxsplit - `ws.coll.a.b` is dataset `a.b` in
        collection `coll` - so a dotted collection name would make every
        qualified name ambiguous and silently misroute materialized-view
        sources and triggers. See `_split_qualified`.
        """
        if "." in collection:
            raise ValueError(
                f"collection name may not contain a dot: {collection!r} - qualified "
                "names are parsed as 'workspace.collection.dataset' and a dotted "
                "collection would make that split ambiguous"
            )
        if collection.strip().lower() in RESERVED_COLLECTIONS:
            raise ValueError(
                f"collection name {collection!r} is reserved: grants use "
                f"'<workspace>.{collection.strip().lower()}.<name>' to name the workspace's "
                "fieldnotes, so no collection may take it"
            )
        doc_ref = self._collection_ref(collection)
        if doc_ref.get().exists:
            if exists_ok:
                return
            raise CollectionAlreadyExists(f"Collection already exists: {collection}")

        now_ms = int(time.time() * 1000)
        if author is None:
            raise ValueError("author must be provided when creating a collection")
        doc_ref.set(
            {
                "name": collection,
                "properties": properties or {},
                "timestamp-ms": now_ms,
                "author": author,
                "annotations": [],
                "locked-by": None,
                "locked-at-ms": None,
            }
        )

        emit_audit(
            "create_collection",
            resource_type=ResourceType.COLLECTION,
            workspace=self.workspace,
            resource=collection,
            author=author,
        )

    def create_collection_if_not_exists(
        self, collection: str, properties: dict | None = None, author: str | None = None
    ) -> None:
        """Convenience wrapper that creates the collection only if missing."""
        self.create_collection(collection, properties=properties, exists_ok=True, author=author)

    def collection_exists(self, collection: str) -> bool:
        """Return True if the collection has a record, False if the lookup succeeded and found none.

        A failed lookup (permissions, network, wrong project) raises: it is not
        evidence the collection is absent.
        """
        return self._collection_ref(collection).get().exists

    def drop_collection(self, collection: str, author: str | None = None) -> None:
        """Drop a collection.

        A collection owns no storage of its own - only its datasets and views
        do - so this reclaims nothing; deleting the catalog document is the
        whole operation. Raises CollectionNotEmpty if any datasets or views
        remain, since deleting a non-empty collection would otherwise silently
        orphan them - their storage still reachable by reconciliation, but the
        datasets themselves no longer reachable through `list_collections()`.
        Raises `CollectionLocked` if the collection's `locked-by` field is
        set - the two-person deniability lock takes precedence over the drop.
        The workspace's `deletion_protection` does not apply; it protects the
        workspace itself, not the assets inside it.

        An author is required, as it is to create one.
        """
        if not author:
            raise ValueError("author must be provided when dropping a collection")
        doc_ref = self._collection_ref(collection)
        doc = doc_ref.get()
        if not doc.exists:
            raise CollectionNotFound(f"Collection not found: {collection}")

        data = doc.to_dict() or {}
        if data.get("locked-by") is not None:
            raise CollectionLocked(f"Collection is locked: {collection}")

        # Every kind of object that lives under the collection document. Deleting
        # the document does not cascade to its subcollections in Firestore, so a
        # kind left off this list survives the drop as a ghost path: unlisted,
        # yet still holding its name (see integrity.py).
        holders = (
            self._datasets_collection,
            self._views_collection,
            self._property_graphs_collection,
            self._tasks_collection,
        )
        if any(any(True for _ in holder(collection).stream()) for holder in holders):
            raise CollectionNotEmpty(f"Collection is not empty: {collection}")

        doc_ref.delete()

        emit_audit(
            "drop_collection",
            resource_type=ResourceType.COLLECTION,
            workspace=self.workspace,
            resource=collection,
            author=author,
        )

    def dataset_exists(
        self, identifier_or_collection: str, dataset_name: str | None = None
    ) -> bool:
        """Return True if the dataset exists.

        Supports two call forms:
        - dataset_exists("collection.dataset")
        - dataset_exists("collection", "dataset")
        """
        # Normalize inputs
        if dataset_name is None:
            # Expect a single collection like 'collection.dataset'
            if "." not in identifier_or_collection:
                raise ValueError(
                    "collection must be 'collection.dataset' or pass dataset_name separately"
                )
            collection, dataset_name = identifier_or_collection.rsplit(".", 1)
        else:
            collection = identifier_or_collection

        try:
            doc_ref = self._dataset_doc_ref(collection, dataset_name)
            return doc_ref.get().exists
        except Exception as exc:  # noqa: BLE001 - Firestore client boundary, see above
            # On any error, be conservative and return False
            logger.debug("dataset_exists(%s) failed (%s)", collection, exc)
            # On any error, be conservative and return False
            return False

    # Dataset API methods have been renamed to the preferred `dataset` terminology.

    # --- View support -------------------------------------------------
    def create_view(
        self,
        identifier: str | tuple,
        sql: str,
        schema: list[str] | None = None,
        author: str | None = None,
        description: str | None = None,
        properties: dict | None = None,
        update_if_exists: bool = False,
    ) -> CatalogView:
        """Create a view document and a statement version in the `statement` subcollection.

        `identifier` may be a string like 'namespace.view' or a tuple ('namespace','view').

        `schema` is the columns that statement produces, named and typed, in
        any of the forms `_schema_to_columns` accepts. It belongs to the
        STATEMENT, not to the view: each statement version has its own shape,
        and the view's schema is whichever one its current statement has. So it
        is written into the `statement` document alongside the SQL it describes,
        under `columns` - the same key and the same column spelling a dataset's
        schema document uses, so one reader serves both. Nothing is written on
        the view document, which means a redefinition cannot leave a previous
        shape standing and the history keeps each version's.

        It is metadata. A view is expanded by planning its statement, so
        nothing here is consulted to answer a query, and a schema that has gone
        stale - which one over a `SELECT *` will, as soon as a source gains a
        column - cannot produce a wrong result, only a wrong description.
        """
        stored_schema = None if schema is None else self._schema_to_columns(schema)

        # Normalize identifier
        if isinstance(identifier, (tuple, list)):
            collection, view_name = identifier[0], identifier[1]
        else:
            collection, view_name = identifier.split(".")

        doc_ref = self._view_doc_ref(collection, view_name)
        self.assert_name_free(collection, view_name, "view")
        if doc_ref.get().exists:
            if not update_if_exists:
                raise ViewAlreadyExists(f"View already exists: {collection}.{view_name}")
            # Update existing view - get current sequence number
            existing_doc = doc_ref.get().to_dict()
            current_statement_id = existing_doc.get("statement-id")
            if current_statement_id:
                stmt_ref = doc_ref.collection("statement").document(current_statement_id)
                stmt_doc = stmt_ref.get()
                if stmt_doc.exists:
                    sequence_number = stmt_doc.to_dict().get("sequence-number", 0) + 1
                else:
                    sequence_number = 1
            else:
                sequence_number = 1
        else:
            sequence_number = 1

        now_ms = int(time.time() * 1000)
        if author is None:
            raise ValueError("author must be provided when creating a view")

        # Write statement version
        # The statement id is the millisecond it was written, so two
        # redefinitions inside one millisecond would collide on the document id
        # and the earlier statement would be overwritten - losing a version the
        # sequence number still claims is there. Step forward to the first free
        # id instead.
        stmt_coll = doc_ref.collection("statement")
        statement_id = str(now_ms)
        while stmt_coll.document(statement_id).get().exists:
            now_ms += 1
            statement_id = str(now_ms)
        stmt_coll.document(statement_id).set(
            {
                "sql": sql,
                "timestamp-ms": now_ms,
                "author": author,
                "sequence-number": sequence_number,
                "columns": stored_schema,
            }
        )

        # Persist root view doc referencing the statement id
        doc_ref.set(
            {
                "name": view_name,
                "collection": collection,
                "workspace": self.workspace,
                "timestamp-ms": now_ms,
                "author": author,
                "description": description,
                "describer": author,
                "last-execution-ms": None,
                "last-execution-data-size": None,
                "last-execution-records": None,
                "statement-id": statement_id,
                "properties": properties or {},
            }
        )

        # Send webhook notification
        send_webhook(
            action="create" if not update_if_exists else "update",
            workspace=self.workspace,
            collection=collection,
            resource_type=ResourceType.VIEW,
            resource_name=view_name,
            payload=view_created_payload(
                definition=sql,
                properties=properties,
            ),
        )

        emit_audit(
            "update_view" if update_if_exists else "create_view",
            resource_type=ResourceType.VIEW,
            workspace=self.workspace,
            collection=collection,
            resource=view_name,
            author=author,
            statement_id=statement_id,
        )

        # Return a simple CatalogView wrapper
        v = CatalogView(name=view_name, definition=sql, properties=properties or {})
        # provide convenient attributes used by docs/examples
        v.sql = sql
        v.metadata = type("M", (), {})()
        v.metadata.schema = (
            None
            if stored_schema is None
            else relation_schema_from_stored(f"{collection}.{view_name}", stored_schema)
        )
        # Attach catalog and identifier for describe() method

        v._catalog = self
        v._identifier = f"{collection}.{view_name}"
        return v

    def load_view(self, identifier: str | tuple) -> CatalogView:
        """Load a view by identifier. Returns a `CatalogView` with `.definition` and `.sql`.

        Raises `ViewNotFound` if the view doc is missing.
        """
        if isinstance(identifier, (tuple, list)):
            collection, view_name = identifier[0], identifier[1]
        else:
            collection, view_name = identifier.split(".")

        doc = self._view_doc_ref(collection, view_name).get()
        if not doc.exists:
            raise ViewNotFound(f"View not found: {collection}.{view_name}")
        return self._build_view(collection, view_name, doc)

    def _build_view(self, collection, view_name, doc) -> CatalogView:
        """Build a CatalogView from an already-fetched view doc."""
        data = doc.to_dict() or {}
        stmt_id = data.get("statement-id")

        sdoc = (
            self._view_doc_ref(collection, view_name)
            .collection("statement")
            .document(str(stmt_id))
            .get()
        )
        sdata = sdoc.to_dict() or {}
        sql = sdata.get("sql")

        # The schema belongs to the statement, so it comes back in the read the
        # SQL already needed. A statement written before schemas were kept has
        # no `columns` key, which is not the same as one producing no columns -
        # the first is unknown, and the second cannot exist.
        stored_schema = sdata.get("columns")
        schema = (
            None
            if stored_schema is None
            else relation_schema_from_stored(f"{collection}.{view_name}", stored_schema)
        )

        v = CatalogView(name=view_name, definition=sql or "", properties=data.get("properties", {}))
        v.sql = sql or ""
        v.metadata = type("M", (), {})()
        v.metadata.schema = schema
        # Populate metadata fields from the stored view document so callers
        # expecting attributes like `timestamp_ms` won't fail.
        v.metadata.author = data.get("author")
        v.metadata.description = data.get("description")
        v.metadata.timestamp_ms = data.get("timestamp-ms")
        # Execution/operational fields (may be None)
        v.metadata.last_execution_ms = data.get("last-execution-ms")
        v.metadata.last_execution_data_size = data.get("last-execution-data-size")
        v.metadata.last_execution_records = data.get("last-execution-records")
        # Optional describer (used to flag LLM-generated descriptions)
        v.metadata.describer = data.get("describer")
        # Attach catalog and identifier for describe() method
        v._catalog = self
        v._identifier = f"{collection}.{view_name}"
        return v

    def drop_view(self, identifier: str | tuple, author: str | None = None) -> None:
        """Drop a view.

        A view owns no storage, so dropping it leaves nothing to reclaim -
        unlike `drop_dataset`.

        The workspace's `deletion_protection` does not apply; it protects the
        workspace itself, not the assets inside it.

        An author is required, as it is to create one - see `drop_dataset` for
        why the check precedes the does-it-exist return.
        """
        if not author:
            raise ValueError("author must be provided when dropping a view")
        if isinstance(identifier, (tuple, list)):
            collection, view_name = identifier[0], identifier[1]
        else:
            collection, view_name = identifier.split(".")

        doc_ref = self._view_doc_ref(collection, view_name)
        if not doc_ref.get().exists:
            return

        self._delete_subcollection(doc_ref.collection("statement"))
        doc_ref.delete()

        send_webhook(
            action="delete",
            workspace=self.workspace,
            collection=collection,
            resource_type=ResourceType.VIEW,
            resource_name=view_name,
            payload=view_deleted_payload(dropped_by=author),
        )

        emit_audit(
            "drop_view",
            resource_type=ResourceType.VIEW,
            workspace=self.workspace,
            collection=collection,
            resource=view_name,
            author=author,
        )

    def list_views(self, collection: str) -> Iterable[str]:
        coll = self._views_collection(collection)
        return [doc.id for doc in coll.stream()]

    # ------------------------------------------------------------------
    # Property graphs (SQL/PGQ)
    # ------------------------------------------------------------------
    #
    # A property graph is catalog TEXT, like a view: the engine validates the
    # definition against its tables and hands over the canonical CREATE PROPERTY
    # GRAPH statement (every key, endpoint, label and property written out). Unlike
    # a view it keeps no statement history: a graph owns no data and its
    # definition is replaced whole.
    #
    # The statement is the definition. Beside it the engine may also hand over
    # the same definition already taken apart - `vertex-tables` and
    # `edge-tables`, see `_property_graph_elements` - because the binder has it
    # in that form anyway and every reader that wants to DRAW a graph (the
    # Studio, OData) would otherwise have to parse SQL to get it back. It is a
    # projection of the statement, written from the same bind, never edited on
    # its own.

    @staticmethod
    def _property_graph_parts(identifier: str | tuple) -> tuple[str, str]:
        if isinstance(identifier, (tuple, list)):
            return identifier[0], identifier[1]
        collection, graph_name = identifier.split(".")
        return collection, graph_name

    def create_property_graph(
        self,
        identifier: str | tuple,
        statement: str,
        author: str | None = None,
        update_if_exists: bool = False,
        description: str | None = None,
        vertex_tables: list[dict] | None = None,
        edge_tables: list[dict] | None = None,
        includes: list[str] | None = None,
    ) -> dict:
        """Store a property graph's canonical definition; returns the stored record.

        `includes` are the full names of the graphs the statement INCLUDES, stored
        as `includes` beside the element tables and only with them.

        `vertex_tables` and `edge_tables` are the bound element tables exactly
        as the engine's binder renders them (`_Element.rendered()`), stored as
        `vertex-tables` / `edge-tables` in a Firestore-safe shape. Both or
        neither: `None` for both is a caller that predates the fields, and the
        record then carries no structure at all - absent means "not recorded",
        which a reader must not mistake for a graph with no edges. Because the
        record is replaced whole, a redefinition that omits them also drops
        the previous structure rather than leaving it to contradict the new
        statement.

        Raises `PropertyGraphAlreadyExists` when the graph exists and
        `update_if_exists` is False, `NameInUse` when another kind of object
        holds the name, and `ValueError` for malformed element tables.
        """
        if author is None:
            raise ValueError("author must be provided when creating a property graph")
        if (vertex_tables is None) != (edge_tables is None):
            raise ValueError(
                "vertex_tables and edge_tables describe one graph and are given together"
            )
        # Shape-checked before anything is read or written, so a malformed
        # structure refuses the whole create rather than landing half a record.
        if includes and vertex_tables is None:
            raise ValueError("includes are part of the structure and need vertex_tables")
        elements = (
            _property_graph_elements(vertex_tables, edge_tables, includes or [])
            if vertex_tables is not None
            else {}
        )
        collection, graph_name = self._property_graph_parts(identifier)
        doc_ref = self._property_graph_doc_ref(collection, graph_name)
        self.assert_name_free(collection, graph_name, "property graph")
        existed = doc_ref.get().exists
        if existed and not update_if_exists:
            raise PropertyGraphAlreadyExists(
                f"Property graph already exists: {collection}.{graph_name}"
            )

        record = {
            "name": graph_name,
            "collection": collection,
            "workspace": self.workspace,
            "statement": statement,
            "author": author,
            "description": description,
            "timestamp-ms": int(time.time() * 1000),
            **elements,
        }
        doc_ref.set(record)

        emit_audit(
            "update_property_graph" if existed else "create_property_graph",
            resource_type=ResourceType.PROPERTY_GRAPH,
            workspace=self.workspace,
            collection=collection,
            resource=graph_name,
            author=author,
        )
        return record

    def load_property_graph(self, identifier: str | tuple) -> dict:
        """The stored record (`statement`, `author`, `description`, ...).

        Raises `PropertyGraphNotFound` when there is no such graph.
        """
        collection, graph_name = self._property_graph_parts(identifier)
        doc = self._property_graph_doc_ref(collection, graph_name).get()
        if not doc.exists:
            raise PropertyGraphNotFound(f"Property graph not found: {collection}.{graph_name}")
        return doc.to_dict()

    def property_graph_exists(self, identifier: str | tuple) -> bool:
        collection, graph_name = self._property_graph_parts(identifier)
        return self._property_graph_doc_ref(collection, graph_name).get().exists

    def list_property_graphs(self, collection: str) -> list[str]:
        """Names of the property graphs in a collection."""
        return [doc.id for doc in self._property_graphs_collection(collection).stream()]

    def drop_property_graph(self, identifier: str | tuple, author: str | None = None) -> None:
        """Drop a property graph. It owns no storage, so nothing is reclaimed.

        An author is required, as it is to create one, and is checked before the
        does-it-exist return (see `drop_dataset`).
        """
        if not author:
            raise ValueError("author must be provided when dropping a property graph")
        collection, graph_name = self._property_graph_parts(identifier)
        doc_ref = self._property_graph_doc_ref(collection, graph_name)
        if not doc_ref.get().exists:
            return
        doc_ref.delete()
        emit_audit(
            "drop_property_graph",
            resource_type=ResourceType.PROPERTY_GRAPH,
            workspace=self.workspace,
            collection=collection,
            resource=graph_name,
            author=author,
        )

    # ------------------------------------------------------------------
    # Tasks
    # ------------------------------------------------------------------

    def create_task(
        self,
        identifier: str | tuple,
        sql: str,
        author: str | None = None,
        description: str | None = None,
        update_if_exists: bool = False,
        writes: list[str] | None = None,
        reads: list[str] | None = None,
    ) -> None:
        """Register a task: a statement the platform runs on its own.

        `reads` is the counterpart of `writes` (PROVENANCE_DESIGN.md S2.3): the
        catalog relations the statement reads, derived by the same AST pass,
        qualified on entry, and written from THIS registration every time. It
        is the plan-level "what feeds the thing this task writes", answerable
        before the task has ever run; what a run actually read is the receipt
        on the snapshot it committed. `None` here is a caller that predates the
        field, and is stored as an empty list like `writes` - the sweep that
        backfills `reads` from each task's statement lives with the parser.

        The statement is versioned in a `statement` subcollection, the same way
        a view's and a materialized view's are, so redefining a task keeps its
        history rather than overwriting it.

        `writes` is what the statement writes, derived from its own AST by the
        caller's planner. Recorded because a task is otherwise a graph node with
        edges only coming in: a trigger says which dataset FIRES a task and
        nothing says which dataset it FEEDS, so a pipeline of
        `raw -> task -> curated -> task -> marts` reads as disconnected
        fragments. It is a description of the statement, so it is written on
        every registration and NEVER carried from the previous one - a
        redefinition that changes the target must not leave the old answer
        standing.

        It is recorded, not enforced. Nothing here refuses a task that writes
        back to a dataset that fires it, and `_assert_no_trigger_cycle` still
        walks refresh triggers only. That loop is real and predates this field
        - a task's write lands a user commit, and `_after_commit` fires that
        dataset's triggers afresh - but until now nothing recorded enough to
        SEE it. This makes it visible; refusing it is a separate decision, and
        one that could reject wiring already in place.

        A task carries NO identity of its own. A person running it with EXECUTE
        runs it as themselves; an unattended run carries the identity of the
        TRIGGER that fired it (`create_trigger`'s `runs-as`). Storing an owner
        here would be a second answer to the same question.
        """
        if author is None:
            raise ValueError("author must be provided when creating a task")
        if not sql or not sql.strip():
            raise ValueError("a task requires a statement")

        collection, task_name = self._task_parts(identifier)

        self.assert_name_free(collection, task_name, "task")
        doc_ref = self._task_doc_ref(collection, task_name)
        existing = doc_ref.get()
        data = existing.to_dict() or {} if existing.exists else {}
        if existing.exists and not update_if_exists:
            raise TaskAlreadyExists(f"Task already exists: {collection}.{task_name}")

        now_ms = int(time.time() * 1000)
        sequence_number = 1
        current_statement_id = data.get("statement-id")
        if current_statement_id:
            stmt_doc = doc_ref.collection("statement").document(str(current_statement_id)).get()
            if stmt_doc.exists:
                sequence_number = (stmt_doc.to_dict() or {}).get("sequence-number", 0) + 1

        # The statement id is the millisecond it was written, so two
        # redefinitions inside one millisecond would collide on the document id
        # and the earlier statement would be overwritten - losing a version the
        # sequence number still claims is there. Step forward to the first free
        # id instead: the id is an identifier, not a clock reading, and a
        # statement history that quietly drops entries is worse than one whose
        # timestamps are a millisecond optimistic.
        statements = doc_ref.collection("statement")
        statement_id = str(now_ms)
        while statements.document(statement_id).get().exists:
            now_ms += 1
            statement_id = str(now_ms)

        statements.document(statement_id).set(
            {
                "sql": sql,
                "timestamp-ms": now_ms,
                "author": author,
                "sequence-number": sequence_number,
            }
        )

        doc_ref.set(
            {
                "name": task_name,
                "statement-id": statement_id,
                # See the note above: written from THIS registration every time,
                # with no `data.get` fallback, because it describes the statement
                # being recorded and not the one it replaces.
                "writes": list(writes or []),
                # Qualified on entry, like `source-tables`. A one-part name is
                # not a catalog relation (the planner drops `$planets` and
                # information_schema before this, but a registration must not
                # fail on one that slips through) and is kept as written.
                "reads": sorted(
                    {self._qualify(r) if len(r.split(".")) >= 2 else r for r in (reads or [])}
                ),
                "description": description if description is not None else data.get("description"),
                "created-by": data.get("created-by") or author,
                "created-at-ms": data.get("created-at-ms") or now_ms,
                "suspended-at-ms": data.get("suspended-at-ms"),
                "suspended-by": data.get("suspended-by"),
                "last-fired-at-ms": data.get("last-fired-at-ms"),
                "last-fired-status": data.get("last-fired-status"),
                # The `current_version` of the last run that succeeded. With the
                # one-trigger rule this is a GUARD, not only a breadcrumb: one
                # trigger means one source, so it and every fire's window are
                # readings of the same version sequence, and `_fire_task` can
                # compare them - skipping a superseded run and widening over the
                # gap a failed predecessor left.
                "last-window-to": data.get("last-window-to"),
                **_carried_window(data),
                # WHICH trigger fires this task, `{source, name}`, or None. The
                # reverse of the edge Firestore stores - a trigger lives under
                # the dataset that fires it - and what `create_trigger` reads to
                # enforce the one-trigger rule without a collection-group scan.
                # CARRIED across re-registration: redefining a statement does not
                # rewire it, and dropping the pointer here would silently hand
                # the task a second trigger.
                "trigger": data.get("trigger"),
            }
        )

        emit_audit(
            "update_task" if existing.exists else "create_task",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=task_name,
            author=author,
            statement_id=statement_id,
        )

    def alter_task_statement(
        self,
        identifier: str | tuple,
        sql: str,
        author: str | None = None,
        writes: list[str] | None = None,
        reads: list[str] | None = None,
    ) -> None:
        """ALTER TASK <name> AS <statement>: redefine the SQL body only.

        A DEDICATED method, not `create_task(..., update_if_exists=True)`
        with a narrower caller: `create_task` carries fields this must never
        touch - `suspended-at-ms`/`suspended-by`, `last-fired-at-ms`/
        `last-fired-status`, `last-window-to`, and above all `trigger`, the
        pointer to whichever trigger fires this task. A body that can only
        set `sql`/`writes`/`reads` is auditable by construction; a shared
        body threading a "was this a narrow alter" flag through every one of
        `create_task`'s `data.get(...)` fallbacks would not be.

        Unlike `create_task`, this does NOT create: `doc_ref.get()` not
        existing is `TaskNotFound`, because ALTER redefines something that
        already exists rather than making it exist. It also never touches
        `created-by`/`created-at-ms` - a redefinition is not a new creation
        - and, unlike `create_trigger`'s SUSPEND, there is nothing here for
        this to preserve OR reset: `suspended-at-ms`, `last-fired-at-ms` and
        `trigger` are simply absent from the write, so Firestore's merge-free
        `.set()` semantics would drop them - which is exactly why this reads
        `data` first and carries every field it does not intend to change
        forward, the same as `create_task` does.

        Emits `alter_task_statement` as its own audit action, distinct from
        `create_task`/`update_task` - a consumer keyed only on the action
        name (rather than on `resource_type=DATASET` generally) needs to
        recognize this one too.
        """
        if not sql or not sql.strip():
            raise ValueError("a task requires a statement")

        collection, task_name = self._task_parts(identifier)
        doc_ref = self._task_doc_ref(collection, task_name)
        existing = doc_ref.get()
        if not existing.exists:
            raise TaskNotFound(f"Task not found: {collection}.{task_name}")
        data = existing.to_dict() or {}

        now_ms = int(time.time() * 1000)
        sequence_number = 1
        current_statement_id = data.get("statement-id")
        if current_statement_id:
            stmt_doc = doc_ref.collection("statement").document(str(current_statement_id)).get()
            if stmt_doc.exists:
                sequence_number = (stmt_doc.to_dict() or {}).get("sequence-number", 0) + 1

        statements = doc_ref.collection("statement")
        statement_id = str(now_ms)
        while statements.document(statement_id).get().exists:
            now_ms += 1
            statement_id = str(now_ms)

        statements.document(statement_id).set(
            {
                "sql": sql,
                "timestamp-ms": now_ms,
                "author": author,
                "sequence-number": sequence_number,
            }
        )

        doc_ref.set(
            {
                "name": task_name,
                "statement-id": statement_id,
                "writes": list(writes or []),
                "reads": sorted(
                    {self._qualify(r) if len(r.split(".")) >= 2 else r for r in (reads or [])}
                ),
                "description": data.get("description"),
                "created-by": data.get("created-by"),
                "created-at-ms": data.get("created-at-ms"),
                "suspended-at-ms": data.get("suspended-at-ms"),
                "suspended-by": data.get("suspended-by"),
                "last-fired-at-ms": data.get("last-fired-at-ms"),
                "last-fired-status": data.get("last-fired-status"),
                "last-window-to": data.get("last-window-to"),
                **_carried_window(data),
                "trigger": data.get("trigger"),
            }
        )

        emit_audit(
            "alter_task_statement",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=task_name,
            author=author,
            statement_id=statement_id,
        )

    def get_task(self, identifier: str | tuple) -> dict:
        """The task's registration record, including its current statement.

        `last-updated-by`/`last-updated-at-ms` describe who last changed the
        statement, which is a different question - and often a different person -
        from who created the task. There is no `runs-as`: the identity of an
        unattended run belongs to the trigger that fires it.
        """
        collection, task_name = self._task_parts(identifier)

        doc_ref = self._task_doc_ref(collection, task_name)
        doc = doc_ref.get()
        if not doc.exists:
            raise TaskNotFound(f"Task not found: {collection}.{task_name}")
        data = doc.to_dict() or {}

        statement_id = data.get("statement-id")
        sql = None
        last_updated_by = None
        last_updated_at_ms = None
        if statement_id:
            statement = (
                doc_ref.collection("statement").document(str(statement_id)).get().to_dict() or {}
            )
            sql = statement.get("sql")
            last_updated_by = statement.get("author")
            last_updated_at_ms = statement.get("timestamp-ms")

        return {
            "identifier": f"{self.workspace}.{collection}.{task_name}",
            "name": task_name,
            "collection": collection,
            "workspace": self.workspace,
            "sql": sql,
            "statement-id": statement_id,
            # The relations this task's statement writes. Empty for a task
            # registered before the field existed, which is indistinguishable
            # from a task that writes nothing - the honest reading of a record
            # that was never asked the question.
            "writes": list(data.get("writes") or []),
            # The relations the statement reads, qualified. Same caveat as
            # `writes` for a task registered before the field existed.
            "reads": list(data.get("reads") or []),
            "description": data.get("description"),
            "created-by": data.get("created-by"),
            "created-at-ms": data.get("created-at-ms"),
            # Who last changed the STATEMENT, which is a different question from
            # who created the task and often a different person.
            "last-updated-by": last_updated_by,
            "last-updated-at-ms": last_updated_at_ms,
            "suspended-at-ms": data.get("suspended-at-ms"),
            "suspended-by": data.get("suspended-by"),
            "last-fired-at-ms": data.get("last-fired-at-ms"),
            "last-fired-status": data.get("last-fired-status"),
            "last-window-to": data.get("last-window-to"),
            "last-window-to-order": data.get("last-window-to-order"),
            "last-window-to-sequence": data.get("last-window-to-sequence"),
            # The one trigger that fires this task, `{source, name}`, or None for
            # a manual-only task. See `create_trigger` for why there is at most
            # one.
            "trigger": data.get("trigger"),
        }

    def list_tasks(self, collection: str) -> list:
        return [doc.id for doc in self._tasks_collection(collection).stream()]

    def drop_task(self, identifier: str | tuple, author: str | None = None) -> None:
        """Drop a task. A task owns no storage, so nothing is reclaimed.

        Its OWN trigger - the schedule or signal held under the task's document -
        goes with it. Left behind, a schedule keeps firing: the clock finds due
        triggers with a collection-group query, which does not care that the
        task above them is gone.

        Commit triggers that fire it are NOT swept here: those live on the
        dataset whose commits fire it, and reaching across to delete other
        datasets' documents from a drop is how a partial failure leaves a
        dataset with a trigger nobody can see. `fire_tasks` treats a trigger
        whose task is gone as a failure it reports, which is recoverable; a
        silently half-dropped trigger is not.
        """
        if not author:
            raise ValueError("author must be provided when dropping a task")
        collection, task_name = self._task_parts(identifier)

        doc_ref = self._task_doc_ref(collection, task_name)
        if not doc_ref.get().exists:
            return

        self._delete_subcollection(doc_ref.collection("statement"))
        # Subscriptions are a property of the task: the task is gone, so there is
        # nothing left to notify about. Safe to sweep here in a way commit
        # triggers are not, because these documents live under the task's OWN
        # document - this reaches across to nothing.
        self._delete_subcollection(doc_ref.collection(LISTENERS_SUBCOLLECTION))
        self._delete_subcollection(doc_ref.collection(TRIGGERS_SUBCOLLECTION))
        doc_ref.delete()

        emit_audit(
            "drop_task",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=task_name,
            author=author,
        )

    def _listener_holder(self, identifier: str | tuple) -> tuple:
        """`(document ref, kind, collection, name)` for a subscribable object.

        A subscription hangs off what a trigger TARGETS. Both kinds are looked
        up by the one name because a table, a view and a task share a single
        namespace - so exactly one of these answers, and the caller never has to
        say which it meant.

        Raises when the name is neither. Subscribing to a table would be a
        subscription nothing could ever fire.
        """
        collection, name = self._task_parts(identifier)

        task_ref = self._task_doc_ref(collection, name)
        if task_ref.get().exists:
            return task_ref, LISTENER_KIND_TASK, collection, name

        dataset_ref = self._table_record_ref(collection, name)
        dataset = dataset_ref.get()
        if dataset.exists and (dataset.to_dict() or {}).get("dataset-type") == (
            MATERIALIZED_VIEW_TYPE
        ):
            return dataset_ref, LISTENER_KIND_MATERIALIZED_VIEW, collection, name

        raise TaskNotFound(
            f"Nothing to subscribe to: {collection}.{name} is not a task or a materialized view"
        )

    def _listeners_collection(self, collection: str, name: str):
        holder, _kind, _collection, _name = self._listener_holder((collection, name))
        return holder.collection(LISTENERS_SUBCOLLECTION)

    def add_listener(self, identifier: str | tuple, user: str, outcome: str = "EVERYTHING") -> None:
        """Subscribe `user` to a task's run outcomes.

        The user's identity is the DOCUMENT ID, which is what makes one
        subscription per user a property of the storage rather than a rule
        something has to remember to check. A second LISTEN is a document that
        already exists.

        The caller's authority to subscribe was decided before this - `LISTEN`
        is a read activity, gated on the caller being able to see what the task
        writes - and is NOT re-checked here, nor at delivery. This records what
        it is given, as every other catalog write does.
        """
        if not user:
            raise ValueError("user must be provided when adding a listener")
        outcome = (outcome or "EVERYTHING").upper()
        if outcome not in LISTENER_OUTCOMES:
            raise ValueError(
                f"unknown listener outcome {outcome!r}; expected one of "
                + ", ".join(LISTENER_OUTCOMES)
            )

        # Resolves the target and proves it exists in one step: subscribing to a
        # name nothing answers to is a subscription that can never fire, and a
        # typo is the likely cause.
        holder, kind, collection, name = self._listener_holder(identifier)

        doc_ref = holder.collection(LISTENERS_SUBCOLLECTION).document(user)
        if doc_ref.get().exists:
            raise ListenerAlreadyExists(f"{user} already listens to {collection}.{name}")

        doc_ref.set(
            {
                # Stored as a FIELD as well as the document id: the collection
                # group query in `list_listeners_for_user` cannot filter on a
                # document id across a collection group, and the workspace is
                # what confines that query to one tenant.
                "user": user,
                "workspace": self.workspace,
                "collection": collection,
                "object": name,
                # Recorded rather than re-derived at read time: a listing would
                # otherwise cost a lookup per row to say what it is subscribed
                # to, and the answer cannot change - the namespace is one.
                "kind": kind,
                "outcome": outcome,
                "created-at-ms": int(time.time() * 1000),
            }
        )

        emit_audit(
            "add_listener",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=name,
            author=user,
        )

    def drop_listener(self, identifier: str | tuple, user: str) -> None:
        """Remove `user`'s subscription to a task.

        Raises when there is no subscription rather than deleting nothing. A
        silent no-op tells someone they have unsubscribed from notifications
        they were never receiving, and leaves the real subscription - under the
        name they meant - still running.
        """
        if not user:
            raise ValueError("user must be provided when dropping a listener")

        holder, _kind, collection, name = self._listener_holder(identifier)
        doc_ref = holder.collection(LISTENERS_SUBCOLLECTION).document(user)
        if not doc_ref.get().exists:
            raise ListenerNotFound(f"{user} does not listen to {collection}.{name}")

        doc_ref.delete()

        emit_audit(
            "drop_listener",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=name,
            author=user,
        )

    def list_listeners(self, identifier: str | tuple) -> list:
        """Every subscription on a task - the fan-out list at fire time.

        NOT a SQL surface. `SHOW LISTENERS` answers for one user; this answers
        for one task, which would tell whoever asked who else is watching it.
        """
        holder, _kind, _collection, _name = self._listener_holder(identifier)
        listeners = []
        for doc in holder.collection(LISTENERS_SUBCOLLECTION).stream():
            data = doc.to_dict() or {}
            data.setdefault("user", doc.id)
            listeners.append(data)
        return listeners

    def list_listeners_for_user(self, user: str) -> list:
        """Every subscription `user` holds in this workspace, of either kind.

        A collection group query, because subscriptions live under the tasks
        they belong to and there is no per-user index of them. The workspace
        filter is the only thing confining this to one tenant, so - as in
        `list_relationships_in_workspace` - a row from elsewhere is a hard
        failure rather than something to skip.
        """
        if not user:
            raise ValueError("user must be provided when listing listeners")

        from google.cloud.firestore_v1 import FieldFilter

        query = (
            self.firestore_client.collection_group(LISTENERS_SUBCOLLECTION)
            .where(filter=FieldFilter("workspace", "==", self.workspace))
            .where(filter=FieldFilter("user", "==", user))
        )
        listeners = []
        for doc in query.stream():
            data = doc.to_dict() or {}
            if data.get("workspace") != self.workspace:
                raise ValueError(
                    "collection group query returned a listener from workspace "
                    f"{data.get('workspace')!r} while reading {self.workspace!r} - "
                    "the workspace filter is the only thing confining this query to "
                    "one tenant and it is not holding"
                )
            data.setdefault("user", doc.id)
            listeners.append(data)
        return listeners

    def mark_task_fired(
        self,
        identifier: str | tuple,
        status: str,
        window_to: int | None = None,
    ) -> None:
        """Stamp a task's last-fired fields, and its window on success.

        `window_to` is recorded ONLY when the run succeeded: a failed run
        consumed nothing, and advancing it past one would hide the very gap it
        exists to expose - and, now that `_fire_task` widens a window back to
        this value, the gap is what makes the next run cover those commits.

        The status vocabulary, as `information_schema.tasks.last_fired_status`
        reports it. Stamped at FIRE time by `trigger_firing._fire_task`:
        `enqueued` (a run was submitted), `superseded` (the window guard found
        this commit already consumed, so nothing was submitted), `suspended`,
        `owner-missing`, `egress-blocked`, `error`. Stamped at COMPLETION by
        worker.opteryx (`_stamp_fired_task`), which is the only writer of
        `window_to`: `succeeded`, `failed`, `denied` - the same words the
        engine writes for a materialized view's `last-refresh-status`. Because
        completion overwrites `enqueued`, a task whose every run fails does not
        read as healthy; and because only success carries `window_to`, the
        guard's floor moves only when rows were actually consumed.
        """
        collection, task_name = self._task_parts(identifier)

        update = {
            "last-fired-at-ms": int(time.time() * 1000),
            "last-fired-status": status,
        }
        task_ref = self._task_doc_ref(collection, task_name)
        if window_to is not None and self.tables_are_external:
            self._consume_task_window(task_ref, window_to, update)
            return
        if window_to is not None:
            update["last-window-to"] = window_to
        task_ref.update(update)

    def note_task_window(self, identifier: str | tuple, version: TableVersion) -> None:
        """Remember the order of the version a run is about to be sent to consume to.

        The worker that later reports the run knows only the snapshot id in its statement,
        and an Iceberg id says nothing about which version is later. Noted BEFORE the run is
        submitted, so that the report cannot get here first.
        """
        collection, task_name = self._task_parts(identifier)
        task_ref = self._task_doc_ref(collection, task_name)

        @firestore.transactional
        def _note(transaction) -> None:
            doc = task_ref.get(transaction=transaction)
            if not doc.exists:
                return
            windows = dict((doc.to_dict() or {}).get(TASK_WINDOWS_FIELD) or {})
            windows.pop(str(version.snapshot_id), None)
            windows[str(version.snapshot_id)] = {
                "order": version.order,
                "sequence": version.sequence,
                "noted-at-ms": int(time.time() * 1000),
            }
            newest = sorted(windows.items(), key=lambda item: item[1]["noted-at-ms"])
            transaction.update(task_ref, {TASK_WINDOWS_FIELD: dict(newest[-TASK_WINDOWS_KEPT:])})

        _note(self.firestore_client.transaction())

    def _consume_task_window(self, task_ref, window_to: int, update: dict) -> None:
        """Stamp a successful run over a table in a bound catalog.

        The window moves forward only: two runs can finish in the other order, and the
        earlier one finishing last must not hand the later one's rows out again. A window
        whose order was not kept does not move it, so its rows are read again rather than
        assumed done."""

        @firestore.transactional
        def _stamp(transaction) -> None:
            data = task_ref.get(transaction=transaction).to_dict() or {}
            windows = dict(data.get(TASK_WINDOWS_FIELD) or {})
            noted = windows.get(str(window_to))
            stamped = dict(update)
            if noted is None:
                logger.warning(
                    "%s consumed version %s, whose order is not on record; its window was "
                    "not moved",
                    task_ref.id,
                    window_to,
                )
            else:
                consumed = TableVersion(window_to, noted["order"], noted["sequence"])
                last = _stored_version(data, "last-window-to", id_field="last-window-to")
                if (
                    last is None
                    or last.sequence != consumed.sequence
                    or last.order < consumed.order
                ):
                    stamped |= _version_fields(
                        "last-window-to", consumed, id_field="last-window-to"
                    )
                stamped[TASK_WINDOWS_FIELD] = {
                    snapshot: window
                    for snapshot, window in windows.items()
                    if window["sequence"] == consumed.sequence and window["order"] > consumed.order
                }
            transaction.update(task_ref, stamped)

        _stamp(self.firestore_client.transaction())

    def view_exists(
        self, identifier_or_collection: str | tuple, view_name: str | None = None
    ) -> bool:
        """Return True if the view exists.

        Supports two call forms:
        - view_exists("collection.view")
        - view_exists(("collection", "view"))
        - view_exists("collection", "view")
        """
        # Normalize inputs
        if view_name is None:
            if isinstance(identifier_or_collection, (tuple, list)):
                collection, view_name = identifier_or_collection[0], identifier_or_collection[1]
            else:
                if "." not in identifier_or_collection:
                    raise ValueError(
                        "identifier must be 'collection.view' or pass view_name separately"
                    )
                collection, view_name = identifier_or_collection.rsplit(".", 1)
        else:
            collection = identifier_or_collection

        try:
            doc_ref = self._view_doc_ref(collection, view_name)
            return doc_ref.get().exists
        except Exception as exc:  # noqa: BLE001 - Firestore client boundary, see above
            logger.debug("view_exists(%s) failed (%s)", collection, exc)
            return False

    # ------------------------------------------------------------------
    # Triggers
    # ------------------------------------------------------------------

    def _triggers_collection(self, collection: str, dataset_name: str):
        return self._table_record_ref(collection, dataset_name).collection(TRIGGERS_SUBCOLLECTION)

    def _trigger_holder(self, identifier: str | tuple, holder_kind: str = DATASET_HOLDER):
        """`(collection, leaf, triggers subcollection)` for whatever holds triggers.

        The one place the two holders are told apart. A dataset holds the
        commit triggers its commits fire; a task holds the schedule or signal
        trigger that fires it. Every trigger method resolves through here so
        the holder kind is a parameter of the lookup rather than a second copy
        of each method.
        """
        if holder_kind == DATASET_HOLDER:
            collection, leaf = self._local_parts(identifier)
            return collection, leaf, self._triggers_collection(collection, leaf)
        if holder_kind == TASK_HOLDER:
            collection, leaf = self._task_parts(identifier)
            return (
                collection,
                leaf,
                self._task_doc_ref(collection, leaf).collection(TRIGGERS_SUBCOLLECTION),
            )
        raise ValueError(
            f"unknown trigger holder kind: {holder_kind!r}; one of "
            + ", ".join(sorted(TRIGGER_HOLDER_KINDS))
        )

    def _holder_identifier(self, identifier: str | tuple, holder_kind: str = DATASET_HOLDER) -> str:
        """The holder's fully-qualified name, as trigger records and back-pointers store it."""
        if holder_kind == TASK_HOLDER:
            collection, leaf = self._task_parts(identifier)
            return f"{self.workspace}.{collection}.{leaf}"
        return self._qualify(identifier)

    def head_version(self, dataset_identifier: str) -> TableVersion | None:
        """The dataset's current version, or None for one nothing has landed in.

        The firing path binds a schedule- or signal-fired run's window from
        this - the head at fire time against the task's `last-window-to` - so
        it reads the head pointer and nothing else: no manifest, no schema, no
        snapshot document, because a tick on a quiet dataset must cost one read.

        For a table in a bound catalog it is the head as of the last commit made through
        Opteryx (`external_table_committed`): the clock has no access to that catalog.
        """
        collection, dataset_name = self._local_parts(dataset_identifier)
        doc = self._table_record_ref(collection, dataset_name).get()
        if not doc.exists:
            raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")
        data = doc.to_dict() or {}
        if self.tables_are_external:
            return _stored_version(data, "head")
        head = data.get("current-snapshot-id")
        return None if head is None else TableVersion(int(head), int(head))

    # ------------------------------------------------------------------
    # Tables in the catalog a workspace is bound to
    # ------------------------------------------------------------------

    def external_table_committed(
        self,
        identifier: str,
        version: TableVersion,
        parent: TableVersion | None = None,
        author: str | None = None,
        user_created: bool = True,
    ) -> None:
        """Opteryx committed `version` to a table in the bound catalog: fire its triggers.

        The counterpart of `Dataset._after_commit` for a table whose commits do not land
        here, on the same terms: `user_created` False is housekeeping (OPTIMIZE), which
        moves the head and fires nothing, and nothing here is raised, because the commit
        has landed. A table with no record has no trigger, and costs the one read.

        ONLY commits made through Opteryx arrive here. One made by another engine fires
        nothing: seeing it would mean polling a catalog that is not ours.
        """
        try:
            collection, name = self._local_parts(identifier)
            reference = self._table_record_ref(collection, name)
            if not reference.get().exists:
                return
            self._note_external_head(reference, version)
            if user_created:
                from .trigger_firing import fire_triggers

                fire_triggers(
                    self,
                    f"{collection}.{name}",
                    author=author,
                    snapshot_id=version.snapshot_id,
                    parent_snapshot_id=None if parent is None else parent.snapshot_id,
                    version=version,
                    parent=parent,
                )
        except Exception as exc:  # noqa: BLE001 - the commit already landed
            _alert(
                exc,
                note="trigger firing failed after a commit to a bound catalog",
                fingerprint=("after-external-commit", self.workspace, identifier),
                context={"dataset": identifier},
            )

    def note_external_head(self, identifier: str, version: TableVersion | None) -> None:
        """Record the current version of a table a schedule or signal is windowed over, as
        its trigger is made: until Opteryx next commits to it, nothing else would."""
        collection, name = self._local_parts(identifier)
        if self._table_record_exists(collection, name) and version is not None:
            self._note_external_head(self._table_record_ref(collection, name), version)

    def _note_external_head(self, reference, version: TableVersion) -> None:
        """Move the recorded head to `version`, unless a later commit has been there first:
        two commits land in one order and may report in the other."""

        @firestore.transactional
        def _move(transaction) -> None:
            doc = reference.get(transaction=transaction)
            if not doc.exists:
                return  # dropped since
            head = _stored_version(doc.to_dict() or {}, "head")
            if head and head.sequence == version.sequence and head.order >= version.order:
                return
            transaction.update(reference, _version_fields("head", version))

        _move(self.firestore_client.transaction())

    def refuse_drop_of_external_table(self, identifier: str) -> None:
        """Raise if a materialized view reads the table, as `drop_dataset` does. Asked
        before the bound catalog is told to drop it."""
        collection, name = self._local_parts(identifier)
        relative = f"{collection}.{name}"
        self._refuse_drop_if_read(relative, self._materialized_views_reading(relative))

    def external_table_dropped(self, identifier: str, author: str) -> None:
        """The bound catalog dropped the table: its triggers, its relationships, and its
        registration if it was a materialized view, go with it. A table made under the name later is another
        table, and must not find them waiting."""
        if not author:
            raise ValueError("author must be provided when dropping a dataset")
        collection, name = self._local_parts(identifier)
        # Other tables' relationships name this one whether or not it has a record.
        self._after_external_change(
            self._break_inbound_relationships,
            collection,
            name,
            reason="dataset-dropped",
            detail=f"dataset {collection}.{name} was dropped",
            author=author,
        )
        self._after_external_change(self._unlist_external_table, collection, name)
        reference = self._table_record_ref(collection, name)
        doc = reference.get()
        if not doc.exists:
            return
        data = doc.to_dict() or {}
        if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
            trigger_name = self._mv_trigger_name(f"{self.workspace}.{collection}.{name}")
            for source in data.get("source-tables") or []:
                self.drop_trigger(source, trigger_name, author=author, missing_ok=True)
        for trigger in self.list_triggers(f"{collection}.{name}"):
            self.drop_trigger(
                f"{collection}.{name}", trigger["name"], author=author, missing_ok=True
            )
        self._delete_external_record(reference)

    def refuse_rename_of_external_table(self, identifier: str, new_identifier: str) -> None:
        """Raise if the table may not take the new name, on `rename_dataset`'s terms: it is a
        materialized view, it has triggers (which name it), or a view, task or property graph
        holds the name. Asked before the bound catalog is told to rename it; that catalog says
        whether another table has the name."""
        collection, name = self._local_parts(identifier)
        doc = self._table_record_ref(collection, name).get()
        if doc.exists and (doc.to_dict() or {}).get("dataset-type") == MATERIALIZED_VIEW_TYPE:
            raise MaterializedViewError(f"Cannot rename a materialized view: {identifier}")
        if self.list_triggers(f"{collection}.{name}"):
            raise MaterializedViewError(
                f"Cannot rename a dataset with triggers attached: {identifier}"
            )
        self.assert_name_free(*self._local_parts(new_identifier), "dataset")

    def external_table_renamed(
        self, identifier: str, new_identifier: str | None = None, author: str | None = None
    ) -> None:
        """The bound catalog renamed the table: its relationships, in both directions, follow
        it, and the rest of what was kept under its old name goes. That is no trigger
        (`refuse_rename_of_external_table`), only the version it was last at."""
        old = self._local_parts(identifier)
        reference = self._table_record_ref(*old)
        if new_identifier is not None:
            new = self._local_parts(new_identifier)
            self._carry_relationships(old, new)
            self._after_external_change(
                self._repoint_inbound_relationships, *old, *new, author=author
            )
            self._after_external_change(self._relist_external_table, old, new)
        self._delete_external_record(reference)

    def _carry_relationships(self, old: tuple[str, str], new: tuple[str, str]) -> None:
        """Copy what table `old` declares, and the pairs its owner turned down, to `new`."""
        for held in (
            self._relationships_collection,
            self._relationship_suppressions_collection,
            self._unique_keys_collection,
        ):
            for doc in held(*old).stream():
                self._table_record_exists(*new)
                moved = {**(doc.to_dict() or {}), "collection": new[0], "dataset": new[1]}
                held(*new).document(doc.id).set(moved)

    def external_table_changed(self, identifier: str, dataset) -> None:
        """Opteryx created or changed a table in the bound catalog, and `dataset` is the
        table as that left it: list it so, where readers look, without waiting for a
        refresh. Nothing is raised, because the change has landed.

        ONLY changes made through Opteryx arrive here; another engine's show after the
        listing is next refreshed."""
        collection, name = self._local_parts(identifier)

        def _list() -> None:
            list_table(
                self.firestore_client, self.workspace, collection, name, table_detail(dataset)
            )

        self._after_external_change(_list)

    def _unlist_external_table(self, collection: str, name: str) -> dict | None:
        return unlist_table(self.firestore_client, self.workspace, collection, name)

    def _relist_external_table(self, old: tuple[str, str], new: tuple[str, str]) -> None:
        """Move a renamed table's listing to its new name."""
        listed = self._unlist_external_table(*old)
        if listed is not None:
            detail = {key: listed.get(field) for key, field in PROJECTED_FIELDS.items()}
            list_table(self.firestore_client, self.workspace, *new, detail)

    def external_table_described(self, identifier: str, description: str | None) -> None:
        """Opteryx changed the description the bound catalog holds of a table: say the same
        in the listing, where readers look, without waiting for its next refresh."""
        collection, name = self._local_parts(identifier)
        listed = self._dataset_doc_ref(collection, name)
        if self.tables_are_external and listed.get().exists:
            self._after_external_change(listed.update, {"description": description or None})

    def _after_external_change(self, work: Callable, *args, **kwargs) -> None:
        """Run what follows a change the bound catalog has already made. It cannot be taken
        back, so a failure here is not the statement's."""
        try:
            work(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - the change already landed
            logger.warning(
                "%s failed after a change to a bound catalog's table: %s: %s",
                getattr(work, "__name__", work),
                type(exc).__name__,
                exc,
            )

    def _delete_external_record(self, reference) -> None:
        for subcollection in (
            TRIGGERS_SUBCOLLECTION,
            "statement",
            LISTENERS_SUBCOLLECTION,
            RELATIONSHIPS_SUBCOLLECTION,
            RELATIONSHIP_SUPPRESSIONS_SUBCOLLECTION,
            UNIQUE_KEYS_SUBCOLLECTION,
        ):
            self._delete_subcollection(reference.collection(subcollection))
        reference.delete()

    def list_trigger_holders(self, collection: str) -> list[str]:
        """The tables in `collection` that may carry triggers."""
        if self.tables_are_external:
            return [doc.id for doc in self._external_tables_collection(collection).stream()]
        return list(self.list_datasets(collection))

    def collection_holds_definitions(self, collection: str) -> bool:
        """Whether a collection still holds a view, property graph or task. Asked before a
        bound catalog drops the namespace of that name, which it knows nothing about."""
        holders = (
            self._views_collection,
            self._property_graphs_collection,
            self._tasks_collection,
        )
        return any(any(True for _ in holder(collection).stream()) for holder in holders)

    def _assert_task_windowless(self, task_identifier: str, event_kind: str) -> None:
        """Refuse to arm a sourceless clock or signal on a statement that consumes a window.

        A commit binds `:parent_version`/`:current_version` from the commit; a
        tick or a signal has no commit, so without an OVER dataset there is
        nothing to bind and the engine would refuse the run - as a job failure
        nobody is reading, on every fire. Refused at arming instead, naming the
        fix. The statement can be replaced after arming, which is why
        `trigger_firing._fire_task` asks again at fire time.
        """
        task = self.get_task(task_identifier)
        wanted = sorted(set(WINDOW_PARAMETER_PATTERN.findall(task.get("sql") or "")))
        if wanted:
            raise ValueError(
                f"task {task_identifier} consumes a window ("
                + ", ".join(f":{name}" for name in wanted)
                + f") and a {event_kind} has no commit to bind one from. Name the "
                "dataset the run is windowed over with OVER <table>, or remove the "
                "window parameters from the statement."
            )

    def _relationships_collection(self, collection: str, dataset_name: str):
        return self._table_record_ref(collection, dataset_name).collection(
            RELATIONSHIPS_SUBCOLLECTION
        )

    def _relationship_suppressions_collection(self, collection: str, dataset_name: str):
        return self._table_record_ref(collection, dataset_name).collection(
            RELATIONSHIP_SUPPRESSIONS_SUBCOLLECTION
        )

    def _unique_keys_collection(self, collection: str, dataset_name: str):
        return self._table_record_ref(collection, dataset_name).collection(
            UNIQUE_KEYS_SUBCOLLECTION
        )

    def _materialized_views_reading(self, dataset_identifier: str) -> set[str]:
        """Qualified names of the materialized views that read this dataset.

        Read from the dataset's own triggers subcollection, not by scanning for
        views whose source list mentions it: an MV's refresh trigger lives on
        each of its sources, so the answer is already here as one keyed read -
        the same read the commit path makes on every write.
        """
        try:
            collection, dataset_name = self._local_parts(dataset_identifier)
        except MaterializedViewError:
            return set()
        readers = set()
        for doc in self._triggers_collection(collection, dataset_name).stream():
            trigger = doc.to_dict() or {}
            if trigger.get("kind") != MV_REFRESH_TRIGGER_KIND:
                continue
            target = trigger.get("target-view")
            if target and "." in target:
                readers.add(self._qualify(target))
        return readers

    def _qualify(self, table: str) -> str:
        """The fully-qualified 'workspace.collection.dataset' form of a name.

        The single place a workspace is ever inferred, and the only shape the
        materialized-view and trigger records store. A 3+-part name already
        carries its workspace and is returned untouched; a 2-part name is read
        as relative to this catalog.

        This replaced a rule that reduced names the other way, toward
        'collection.dataset'. That rule was lossy and could not be made
        otherwise: `a.b.c` was returned unchanged whether `a` was a collection
        here holding a dataset called `b.c`, or the name of another workspace
        entirely - so a foreign source silently became a local lookup. Storing
        the qualified form removes the guess rather than improving it.

        Idempotent, so callers may hand over either form and methods can
        normalize on entry without caring which they were given.
        """
        parts = table.split(".")
        if len(parts) >= 3:
            return table
        if len(parts) == 2:
            return f"{self.workspace}.{table}"
        raise MaterializedViewError(f"table name must be at least 'collection.dataset': {table}")

    @staticmethod
    def _split_qualified(table: str) -> tuple[str, str, str]:
        """Split a qualified name into (workspace, collection, dataset).

        Left-anchored with maxsplit, so a dataset name containing dots stays
        whole: 'ws.coll.a.b' is dataset 'a.b' in collection 'coll'. That is
        unambiguous only because workspace and collection names may not contain
        dots - enforced in `create_collection`, and the precondition the whole
        qualified-name scheme rests on.
        """
        parts = table.split(".", 2)
        if len(parts) != 3:
            raise MaterializedViewError(
                f"expected a qualified 'workspace.collection.dataset' name: {table}"
            )
        return parts[0], parts[1], parts[2]

    def _local_parts(self, table: str) -> tuple[str, str]:
        """(collection, dataset) for a name that must live in THIS workspace.

        The replacement for every `_relative_identifier(x).split(".", 1)` in the
        trigger and materialized-view paths. A name belonging to another
        workspace raises here rather than being written into this one - the
        failure the old reduction produced silently.
        """
        workspace, collection, dataset_name = self._split_qualified(self._qualify(table))
        if workspace != self.workspace:
            raise MaterializedViewError(
                f"{table} belongs to workspace {workspace}, not {self.workspace}; "
                "this catalog handle cannot read or write it"
            )
        return collection, dataset_name

    def _source_workspace(self, table: str) -> str:
        """Which workspace a source-table name refers to.

        Now a split rather than a guess. This used to probe Firestore to
        resolve the ambiguity in the old relative form - a name that resolved
        to a local dataset was read as local - which was the best available
        answer while sources did not carry their workspace. They do now, so the
        probe is gone along with its Firestore read.
        """
        return self._split_qualified(self._qualify(table))[0]

    def enforce_materialized_view_egress(
        self, identifier: str, source_tables: Iterable[str], operation: str = "refresh"
    ) -> None:
        """Egress gate for a materialized view, at creation and at refresh.

        Resolves each source's workspace and hands the answer to
        `enforce_egress_policy`. The destination is always this catalog's
        workspace: an MV materializes into its own workspace.

        Checked at BOTH ends of the view's life because the lock and the view
        move independently - a workspace can be locked long after a view that
        reads it was registered, and each refresh is a fresh copy that the lock
        has to be able to stop.

        Where this stands relative to the feature it guards: cross-workspace MV
        sources are not representable yet - `_relative_identifier` collapses a
        foreign prefix into a relative name, and the engine's
        `register_materialized_view` rejects one outright - but they are coming,
        and this is the guard waiting for them. Building it first is the point:
        the flag defaults to ON, so the day a view can read another workspace,
        it needs that workspace's owner to have said yes, and there is no
        window in which the feature ships ahead of the boundary. Until then it
        fires for a caller driving this library directly with a
        foreign-qualified source, and CTAS (in the engine) is the path where
        `enforce_egress_policy` is load-bearing today.
        """
        self.enforce_egress_policy(
            (self._source_workspace(source) for source in source_tables),
            self.workspace,
            f"{operation} materialized view {identifier}",
            secured=self._qualify(identifier),
        )

    def enforce_task_egress(
        self, identifier: str, writes: Iterable[str], operation: str = "run"
    ) -> None:
        """Egress gate for an unattended task run, at fire time.

        The MV gate's mirror image, and the direction is genuinely inverted. A
        materialized view materializes INTO its own workspace, so the sources
        are the foreign end. A trigger-fired task is the opposite: the source is
        the dataset whose commit fired it - always this workspace, because a
        trigger can only target a task the firing dataset's own catalog can
        resolve - and the DESTINATIONS are what the statement writes, which is
        where a foreign workspace shows up.

        That copy is exactly what egress protection exists to refuse: automated,
        durable and repeating, one per commit, forever. The engine refuses it
        again when the run binds; this is the earlier of the two, so a blocked
        task is reported as a blocked FIRE - alert, audit, `last-fired-status:
        egress-blocked` - instead of an engine error in a job nobody is reading.

        Only the firing dataset counts as a source. A task's statement may read
        other workspaces, and this cannot see them: `writes` is recorded on the
        task, the read set is not. The engine's bind-time gate has the whole
        list and is what covers them; this covers the copy the TRIGGER creates.

        ⛔ An empty `writes` means the question was never asked - a task
        registered before the field existed, or by a caller that omitted it -
        and is indistinguishable from a task that writes nothing. Nothing is
        checked in that case. It is the hole in this gate, not a decision that
        the copy is allowed.
        """
        destinations = []
        for target in writes:
            destination = self._source_workspace(target)
            if destination not in destinations:
                destinations.append(destination)

        for destination in destinations:
            self.enforce_egress_policy(
                (self.workspace,),
                destination,
                f"{operation} task {identifier}",
                secured=self._qualify(identifier),
            )

    def _assert_no_trigger_cycle(self, dataset_identifier: str, target_view: str) -> None:
        """Refuse a refresh trigger that would close a loop in the trigger graph.

        The trigger graph is the one that actually fires: a node is a dataset,
        and an edge D -> V is a refresh trigger on D targeting view V, meaning
        a user commit on D enqueues a refresh that commits on V. It must stay a
        DAG. A cycle in it refreshes forever - every refresh lands a
        user-created commit, `_after_commit` fires that dataset's triggers
        afresh, and nothing carries a hop count or lineage that could notice
        the loop at run time.

        Checked here rather than only over `source-tables` because the two
        graphs are not the same graph. `create_materialized_view` keeps them
        consistent by reconciling triggers against the source list, but a
        trigger written through this method directly - or one left behind by a
        reconciliation that failed partway - is a firing edge that appears in
        no source list, and a source-based walk cannot see it.

        The edge being added is `dataset_identifier -> target_view`, so it
        closes a cycle exactly when `dataset_identifier` is already reachable
        FROM `target_view`. Walks forward from the target, one subcollection
        read per node, terminating at datasets with no refresh triggers - which
        is every leaf of a chain, and the common case at depth one.
        """
        source = self._qualify(dataset_identifier)
        target = self._qualify(target_view)
        stack: list[tuple[str, list[str]]] = [(target, [source])]
        seen: set[str] = set()
        while stack:
            current, path = stack.pop()
            if current == source:
                raise MaterializedViewError(
                    "trigger cycle: a refresh trigger on "
                    f"{dataset_identifier} targeting {target_view} would make "
                    f"{source} refresh itself ({' -> '.join([*path, current])})"
                )
            if current in seen:
                continue
            seen.add(current)
            if self._split_qualified(current)[0] != self.workspace:
                # Another workspace's dataset - its triggers are unreadable from
                # this handle, so the walk cannot continue through it. It also
                # cannot close a cycle back to us without a trigger on a foreign
                # dataset targeting one of ours, which is not representable.
                continue
            coll, name = self._local_parts(current)
            for doc in self._triggers_collection(coll, name).stream():
                trigger = doc.to_dict() or {}
                if trigger.get("kind") != MV_REFRESH_TRIGGER_KIND:
                    continue
                downstream = trigger.get("target-view")
                # A target too short to name a dataset is a broken trigger, not
                # an edge; leave it to whoever fires it to complain.
                if not downstream or "." not in downstream:
                    continue
                stack.append((self._qualify(downstream), [*path, current]))

    def _release_task_trigger(self, task_ref, name: str, source: str) -> None:
        """Clear a task's `trigger` back-pointer, if it names THIS trigger.

        Conditional on the name and the source because the pointer is what the
        one-trigger rule reads: clearing one that names a different, live
        trigger would let a second one through. A task document that is gone
        holds no pointer and needs no clearing - `drop_task` runs before its
        triggers are noticed, and that ordering is unchanged.
        """
        if task_ref is None:
            return
        doc = task_ref.get()
        if not doc.exists:
            return
        held = (doc.to_dict() or {}).get("trigger") or {}
        if (held.get("name"), held.get("source")) == (name, source):
            task_ref.update({"trigger": None})

    def create_trigger(
        self,
        dataset_identifier: str,
        name: str,
        target_view: str | None = None,
        statement_id: str | None = None,
        author: str | None = None,
        kind: str = MV_REFRESH_TRIGGER_KIND,
        target_task: str | None = None,
        minimum_interval_seconds: int | None = None,
        holder_kind: str = DATASET_HOLDER,
        event_kind: str | None = None,
        schedule: str | None = None,
        time_zone: str | None = None,
        window_source: str | None = None,
    ) -> None:
        """Attach a trigger to its holder: a dataset, or a task.

        THE HOLDER IS WHERE THE EVENT HAPPENS. A commit trigger is held by the
        dataset whose commits fire it (`holder_kind="dataset"`, the default,
        and the only form until clock and signal events existed). A schedule
        or signal trigger has no dataset - nothing in the catalog ticks or is
        signalled - so it is held by the task it fires
        (`holder_kind="task"`), and `target_task` must be that task. The
        event is `event_kind`: `commit` for a dataset holder, `schedule` or
        `signal` for a task holder; a schedule carries a five-field cron
        `schedule` and an IANA `time_zone` (UTC when omitted), validated and
        stamped with its first `next-due-at-ms` here.

        `window_source` names the dataset a schedule- or signal-fired run is
        windowed OVER: at fire time the window is that dataset's head snapshot
        against the task's `last-window-to`. Without one the task must be
        windowless, and this refuses to arm a statement that consumes
        `:parent_version` or `:current_version` - see
        `_assert_task_windowless`; the fire path asks again, because the
        statement can change after arming.

        `minimum_interval_seconds` is the floor between two firings of this
        trigger (see `DEFAULT_MINIMUM_INTERVAL_SECONDS`). Named, it is written as
        given, 0 meaning none. Left None, a record that already carries the
        field keeps what it has - re-registering a view over its sources must
        not quietly reset a floor an operator set - and a record that does not
        takes the default.

        A trigger is an instruction to the commit path: when this dataset takes
        a user-created data commit, enqueue the reaction described by `kind` -
        a materialized-view refresh of `target_view`, or a run of `target_task`.
        Creating a trigger is an update to the dataset that carries it, which
        is why the caller-side permission model demands writer on that dataset,
        not on the target.

        A trigger is an EVENT plus a `runs-as`. The event - a commit today, a
        clock tick or a signal later - has no identity of its own, so the
        trigger carries the identity the work it starts will execute as. The
        work itself has none: a task and a materialized view are both stored
        SQL, and a person running EXECUTE or REFRESH runs them as themselves.
        `runs-as` is the author's on first registration and survives
        re-registration; `set_trigger_owner` moves one trigger's, and
        `set_materialized_view_owner` moves every refresh trigger of a view
        at once.

        Refuses to close a cycle in the trigger graph - see
        `_assert_no_trigger_cycle` - and refuses to overwrite a trigger of the
        same name aimed at a DIFFERENT view. Trigger names are derived from the target's collection and
        dataset (`_mv_trigger_name`), so two views can in principle want the
        same document; a blind write would leave the first view with no trigger
        and nothing to report it - it would simply never refresh again. The
        digest in the generated name makes this collision implausible, and this
        guard makes it impossible.
        """
        if author is None:
            raise ValueError("author must be provided when creating a trigger")
        if minimum_interval_seconds is not None:
            _validate_minimum_interval(minimum_interval_seconds)
        if holder_kind not in TRIGGER_HOLDER_KINDS:
            raise ValueError(
                f"unknown trigger holder kind: {holder_kind!r}; one of "
                + ", ".join(sorted(TRIGGER_HOLDER_KINDS))
            )
        if event_kind is None and holder_kind == DATASET_HOLDER:
            event_kind = COMMIT_EVENT_KIND
        if event_kind not in TRIGGER_EVENT_KINDS:
            raise ValueError(
                f"unknown trigger event kind: {event_kind!r}; one of "
                + ", ".join(sorted(TRIGGER_EVENT_KINDS))
            )

        # The event and the holder must agree, and the event decides which of
        # the schedule fields may be present. Each mismatch is refused by name
        # rather than stored and ignored: a schedule on a commit trigger would
        # sit in the record looking honoured while the commit path never read it.
        if holder_kind == DATASET_HOLDER:
            if event_kind != COMMIT_EVENT_KIND:
                raise ValueError(
                    f"a trigger held by a dataset fires on that dataset's commits; a "
                    f"{event_kind} trigger is held by the task it fires"
                )
            if schedule is not None or time_zone is not None or window_source is not None:
                raise ValueError(
                    "schedule, time_zone and window_source belong to a schedule or "
                    "signal trigger, which is held by its task, not to a commit trigger"
                )
        else:
            if event_kind == COMMIT_EVENT_KIND:
                raise ValueError(
                    "a commit trigger is held by the dataset whose commits fire it, not by a task"
                )
            if kind != TASK_TRIGGER_KIND or target_task is None:
                raise ValueError("a trigger held by a task runs that task: pass target_task")
            if event_kind == SCHEDULE_EVENT_KIND:
                schedule, time_zone = validate_schedule(schedule, time_zone)
            elif schedule is not None or time_zone is not None:
                raise ValueError("a signal trigger has no schedule; it fires when signalled")

        # The author becomes `runs-as` below, so the ownership rule applies here
        # too - and applies at creation rather than only on transfer, which is
        # the ordering that actually keeps a platform identity off the field.
        #
        # EVERY kind, with no allowlist and no exemption. The refresh used to be
        # exempt because it resolved its identity from the view's own record;
        # it carries its own now, like any other trigger, and is gated like any
        # other. A kind added later therefore arrives gated, and an author who
        # cannot be billed is refused by default rather than by someone
        # remembering to extend a list - `http_endpoint` posts a workspace's
        # data outward under a stored credential, and it would have slipped
        # straight through an allowlist keyed on `task`.
        _assert_can_own(author, f"trigger {name} on {dataset_identifier}", workspace=self.workspace)
        collection, dataset_name, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        if holder_kind == DATASET_HOLDER:
            if not self._table_record_exists(collection, dataset_name):
                raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")
        elif not self._task_doc_ref(collection, dataset_name).get().exists:
            # Unlike a commit trigger's TARGET task, which may be registered
            # later, the holder must exist: the trigger lives under it.
            raise TaskNotFound(f"Task not found: {collection}.{dataset_name}")
        source = self._holder_identifier(dataset_identifier, holder_kind)

        # Which field names the target depends on what the trigger runs. Both are
        # written - one of them None - so a reader never has to know the kind to
        # find the field, and a trigger can never carry two targets at once.
        if target_task is not None:
            if target_view is not None:
                raise ValueError("a trigger targets a view or a task, never both")
            target_task = self._qualify(target_task)
            target, target_field = target_task, "target-task"
        else:
            if target_view is None:
                raise ValueError("a trigger requires a target")
            target_view = self._qualify(target_view)
            target, target_field = target_view, "target-view"

        if holder_kind == TASK_HOLDER:
            if target_task != source:
                raise ValueError(
                    f"a trigger held by task {source} runs that task, not {target_task}; "
                    "a task's own trigger is the one that fires it"
                )
            if window_source is not None:
                # `_local_parts` refuses another workspace's dataset. The window
                # is bound from this handle's records at fire time, so a foreign
                # source could never be read - and the run's own read of it is
                # the engine's to judge, as `runs-as`, when the job binds.
                window_collection, window_dataset = self._local_parts(window_source)
                if not self._table_record_exists(window_collection, window_dataset):
                    raise DatasetNotFound(
                        f"window source not found: {window_collection}.{window_dataset}"
                    )
                window_source = self._qualify(window_source)
            else:
                self._assert_task_windowless(target_task, event_kind)

        # Before any write: the trigger graph must stay a DAG. Task targets are
        # not nodes in it - a task declares only its SQL, never what that SQL
        # writes, so there is no edge to draw and no walk that could find a loop
        # through one.
        if target_view is not None:
            self._assert_no_trigger_cycle(dataset_identifier, target_view)

        trigger_ref = triggers.document(name)

        # THE ONE-TRIGGER RULE. A task has at most one trigger; a materialized
        # view keeps as many as it has sources, so this is gated on the target
        # being a task and MV refresh wiring is untouched by it.
        #
        # Why a flat rule over all tasks rather than only window-consuming ones:
        # a task's unattended window is the committing snapshot and its parent,
        # bound at fire time from the source dataset (`_fire_task`). Two sources
        # feed two INCOMPARABLE version sequences through the same two parameter
        # names, and nothing in the statement can tell whose it was handed - the
        # result is plausible wrong rows and no error, ever. The same interleave
        # corrupts `last-window-to`, which is why that stayed a breadcrumb rather
        # than becoming the supersession guard it now is. Refusing by CARDINALITY
        # kills the ambiguity without classifying statements at creation time:
        # with one source there is nothing to declare and nothing to mis-bind.
        #
        # The cost is fan-in: "run t when either A or B changes" is now two tasks
        # (each correctly windowed on its own source) or a materialized view (if
        # the work is a derivation, it was a rewrite all along). That case was
        # exactly the broken one.
        #
        # The rule counts across HOLDERS. A task fired on commit and again on a
        # schedule would be windowed on two sequences too - the commit's and,
        # via OVER, whatever the schedule names - and the back-pointer holds one
        # `{source, name}`, so a task-held trigger and a dataset-held one refuse
        # each other exactly as two dataset-held ones do.
        #
        # Triggers live under their holder, so "does this task have a trigger"
        # is a reverse lookup for a commit trigger. The answer is kept as a
        # back-pointer on the task document and written in the SAME transaction
        # as the trigger, because either half alone is the half-wired state: a
        # back-pointer with no trigger locks the task out of ever getting one,
        # and a trigger with no back-pointer lets a second one through.
        task_ref = None
        if target_task is not None:
            task_collection, task_document = self._task_parts(target_task)
            task_ref = self._task_doc_ref(task_collection, task_document)

            # EGRESS, AT THE MOMENT THE COPY BECOMES AUTOMATED. A trigger is
            # what turns a task into an automated, durable, repeating write -
            # the three words the egress rule is written in - so arming one is
            # the creation-time moment that matches `create_materialized_view`'s
            # check, and like that one it REFUSES rather than warns. Before the
            # trigger document is written: a refused arming must leave nothing
            # behind, not a trigger that fails forever at fire time.
            #
            # Placed after the validation above - and after the holder's
            # existence check in particular - mirroring `_enforce_egress` in the
            # engine (opteryx/planner/binder/relation.py): a caller who cannot
            # name an object they may attach a trigger to learns that first, and
            # so cannot use this path to probe another workspace's protection
            # state. It goes through `enforce_egress_policy` like every other
            # caller, so a policy that grows (an object-level exemption, say) is
            # answered here without this path being touched.
            #
            # The fire-time check in `_fire_task` is NOT made redundant by this
            # one. Protection can be taken, and a task repointed at a foreign
            # destination, long after its trigger was armed - the same
            # both-ends-of-the-object's-life reasoning
            # `enforce_materialized_view_egress` gives for a view.
            #
            # A task with no document has no recorded `writes` and is left to
            # the fire-time check, as this method deliberately does not require
            # a commit trigger's target task to exist.
            #
            # The hole is `enforce_task_egress`'s and stays open here: a task
            # whose `writes` was never declared passes vacuously, because an
            # empty list means the question was never asked rather than that
            # the task writes nothing.
            task_snapshot = task_ref.get()
            if task_snapshot.exists:
                self.enforce_task_egress(
                    target_task, (task_snapshot.to_dict() or {}).get("writes") or (), "arm"
                )

        now_ms = int(time.time() * 1000)
        # Recomputed on every registration, including OR REPLACE with an
        # unchanged expression: the due instant is a function of the schedule
        # and now, and carrying a prior one forward across a changed expression
        # would fire the old schedule once more.
        next_due = (
            next_due_ms(schedule, time_zone, now_ms) if event_kind == SCHEDULE_EVENT_KIND else None
        )

        def _record(prior: dict) -> dict:
            return {
                "name": name,
                "kind": kind,
                "holder": source,
                "holder-kind": holder_kind,
                "event-kind": event_kind,
                "schedule": schedule,
                "time-zone": time_zone,
                "next-due-at-ms": next_due,
                "window-source": window_source,
                "target-view": target_view,
                "target-task": target_task,
                "statement-id": statement_id,
                # Preserved across re-registration: repointing or recreating a
                # trigger must not quietly un-pause one an operator paused.
                "suspended-at-ms": prior.get("suspended-at-ms"),
                "suspended-by": prior.get("suspended-by"),
                # The identity an UNATTENDED run executes as. On the trigger and
                # not the task, because that is what separates unattended from
                # attended: a person running EXECUTE runs the task as themselves
                # and answers for it, so there is nothing to pin - a trigger
                # fires with nobody present. A clock and a signal make the same
                # point more plainly: neither event has an identity to offer.
                #
                # ALWAYS the author on first registration, with no override.
                # There used to be a `runs_as` argument "for trusted platform
                # callers", and every caller that used it pinned `federator` -
                # which is how five ops ingest triggers came to run unattended
                # with the one credential shipped to every committing service.
                # A creation path that can name someone other than the person
                # creating it is a path for pinning work on an identity that
                # never agreed to carry it; moving an owner is a deliberate,
                # audited act, so it belongs to `set_trigger_owner` alone.
                #
                # Preserved across re-registration so an edit never silently
                # transfers whose authority the work runs with.
                "runs-as": prior.get("runs-as") or author,
                "created-by": author,
                "created-at-ms": now_ms,
                "last-fired-at-ms": None,
                "last-fired-status": None,
                # The firing floor, and the claim `claim_trigger_fire` holds
                # under it. The claim is carried across re-registration so a
                # redefinition cannot open a window the floor was closing.
                "minimum-interval-seconds": (
                    minimum_interval_seconds
                    if minimum_interval_seconds is not None
                    else prior.get("minimum-interval-seconds", DEFAULT_MINIMUM_INTERVAL_SECONDS)
                ),
                "last-claimed-at-ms": prior.get("last-claimed-at-ms"),
            }

        @firestore.transactional
        def _attach(transaction) -> None:
            # Every read first: a Firestore transaction refuses a read that
            # follows a write in the same transaction.
            existing = trigger_ref.get(transaction=transaction)
            prior = (existing.to_dict() or {}) if existing.exists else {}
            task_doc = None if task_ref is None else task_ref.get(transaction=transaction)

            if existing.exists:
                claimed = prior.get(target_field)
                if claimed and claimed != target:
                    raise MaterializedViewError(
                        f"trigger {name} on {collection}.{dataset_name} already refreshes "
                        f"{claimed}; refusing to repoint it at {target}"
                    )

            # A task with no document holds no back-pointer, so the rule cannot
            # be enforced for one - and this method deliberately does not require
            # a commit trigger's target task to exist (`drop_task` leaves its
            # triggers behind, and integrity reports the dangling pair). Writing
            # a stub task document to carry the pointer would invent a task
            # nobody created, which is worse than leaving a dangling trigger the
            # sweep already surfaces.
            if task_doc is not None and task_doc.exists:
                held = (task_doc.to_dict() or {}).get("trigger") or {}
                held_name = held.get("name")
                if held_name and (held_name, held.get("source")) != (name, source):
                    raise MaterializedViewError(
                        f"task {target_task} is already fired by {held_name} ON "
                        f"{held.get('source')}; a task has one trigger - its window "
                        "is one source's version sequence."
                    )

            transaction.set(trigger_ref, _record(prior))
            if task_doc is not None and task_doc.exists:
                transaction.update(task_ref, {"trigger": {"source": source, "name": name}})

        _attach(self.firestore_client.transaction())

        # The existence check at the top and the write above are separate
        # operations, so a concurrent drop can interleave: its sweep of the
        # triggers subcollection runs before this document lands, then the
        # holder's document is deleted - and this trigger survives as the only
        # thing under a ghost path, invisible to every code path but
        # `list_documents()`. Re-checking after the write turns that
        # interleaving into a clean failure instead of an orphan.
        holder_ref = (
            self._table_record_ref(collection, dataset_name)
            if holder_kind == DATASET_HOLDER
            else self._task_doc_ref(collection, dataset_name)
        )
        if not holder_ref.get().exists:
            trigger_ref.delete()
            # The back-pointer goes with it. Leaving one behind would be worse
            # than the orphan this arm exists to prevent: the task would be
            # locked out of ever taking a trigger by one that no longer exists.
            self._release_task_trigger(task_ref, name, source)
            if holder_kind == DATASET_HOLDER:
                raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")
            raise TaskNotFound(f"Task not found: {collection}.{dataset_name}")

        emit_audit(
            "create_trigger",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            trigger=name,
            kind=kind,
            holder_kind=holder_kind,
            event_kind=event_kind,
            target=target,
        )

    def drop_trigger(
        self,
        dataset_identifier: str,
        name: str,
        author: str | None = None,
        missing_ok: bool = False,
        holder_kind: str = DATASET_HOLDER,
    ) -> None:
        """Remove a trigger from its holder - a dataset, or a task.

        Dropping a materialized view's refresh trigger orphans the view: it
        stays queryable but stops refreshing. That is the supported way to
        pause an MV, and `information_schema.triggers` is where the absence
        shows.

        An author is required, as it is to create one.
        """
        if not author:
            raise ValueError("author must be provided when dropping a trigger")
        collection, dataset_name, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        doc_ref = triggers.document(name)
        existing = doc_ref.get()
        if not existing.exists:
            if missing_ok:
                return
            raise TriggerNotFound(f"Trigger not found: {name} on {collection}.{dataset_name}")
        target_task = (existing.to_dict() or {}).get("target-task")
        doc_ref.delete()

        # The back-pointer the one-trigger rule reads goes with the trigger.
        # Left standing it would be a phantom: the task could never take another
        # trigger, refused on behalf of one that no longer exists - and repoint,
        # which is a drop followed by a create, would be the first thing to hit
        # it. Cleared AFTER the delete so a failure here leaves a task that is
        # over-constrained rather than one that could take a second trigger.
        if target_task is not None:
            task_collection, task_document = self._task_parts(target_task)
            self._release_task_trigger(
                self._task_doc_ref(task_collection, task_document),
                name,
                self._holder_identifier(dataset_identifier, holder_kind),
            )

        emit_audit(
            "drop_trigger",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            trigger=name,
        )

    def list_triggers(
        self, dataset_identifier: str, holder_kind: str = DATASET_HOLDER
    ) -> list[dict]:
        """All triggers a holder carries, as plain dicts.

        The holder is a dataset by default - the commit path's question, "what
        does this commit fire" - or, with `holder_kind="task"`, the task whose
        schedule or signal trigger is wanted.
        """
        _, _, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        results = []
        for doc in triggers.stream():
            data = doc.to_dict() or {}
            data.setdefault("name", doc.id)
            results.append(data)
        return results

    # ------------------------------------------------------------------
    # Declared relationships
    # ------------------------------------------------------------------

    def _assert_related_tables(self, near: tuple[str, str], far: tuple[str, str]) -> None:
        """Raise unless both ends of a relationship are tables here. Of a table in a bound
        catalog the engine has asked that already, and only the near one needs a record."""
        ends = [near] if self.tables_are_external else [near, far]
        for collection, name in ends:
            if not self._table_record_exists(collection, name):
                raise DatasetNotFound(f"Dataset not found: {collection}.{name}")

    def declare_relationship(
        self,
        dataset_identifier: str,
        constraint_name: str,
        column: str,
        references_dataset: str,
        references_column: str,
        cardinality: str,
        author: str | None = None,
    ) -> None:
        """Declare, without enforcing, that `column` corresponds to
        `references_column` on another dataset in this workspace.

        `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ... NOT ENFORCED`.
        Nothing validates it now or later: a write that breaks the relationship
        succeeds, and no query plan consults it. It exists so tools and people
        can see how datasets relate.

        Both ends are in this workspace - `_local_parts` refuses anything else,
        the same boundary a trigger's target has - which is what lets one
        dataset's subcollection hold the whole relationship.

        The constraint name is the document id rather than a field, so
        uniqueness is Firestore's rather than ours: a create-if-absent write
        with no read-then-write race to lose, the same reason snapshot tags key
        on the tag name.

        THIS STATEMENT ALSO CONFIRMS A PROPOSAL, and that is why it is not a
        plain create. Inference writes candidate rows that already exist in this
        subcollection (`propose_relationship`), and the design's first answer -
        that an owner confirms one "by issuing the DDL, which flips the row to
        asserted" - could not work against a create-if-absent write: the
        document is already there, so the statement raised "already exists" and
        there was no way to confirm anything. So `ADD CONSTRAINT` means CREATE
        OR UPGRADE:

        - no row for this name and no proposal for this pair -> create, asserted
        - an INFERRED row, by name or by pair -> upgrade it in place to asserted
        - an ASSERTED row -> ValueError, unchanged

        The duplicate-name error therefore still fires for the case it was
        written for. What it no longer does is fire for a proposal, which was
        never a duplicate declaration - it was the thing being confirmed.

        Matching by PAIR as well as by name is what stops a confirmed proposal
        coming back. An owner who types their own constraint name rather than
        the generated one is making exactly the claim the proposal made; if that
        wrote a second document, the proposal would sit beside the asserted row
        and be re-proposed on every subsequent run.

        CARDINALITY. The statement cannot say one, so the engine always passes
        `many_to_one`, and that is a default rather than somebody's claim. A
        confirmed proposal therefore keeps the `one_to_one` its owner was shown;
        any other `cardinality` passed here is taken as given. A unique key on
        the near column then makes many-to-one one-to-one.
        """
        if not author:
            raise ValueError("author must be provided when declaring a relationship")

        collection, dataset_name = self._local_parts(dataset_identifier)
        references = self._qualify(references_dataset)
        # Refuses a far end in another workspace, and does it before writing.
        far_collection, far_dataset = self._local_parts(references)
        self._assert_related_tables((collection, dataset_name), (far_collection, far_dataset))

        relationships = self._relationships_collection(collection, dataset_name)
        unique_keys = self._unique_keys_collection(collection, dataset_name)
        digest = relationship_pair_digest(column, far_collection, far_dataset, references_column)

        # One transaction with `declare_unique_key`'s, so that a key declared at the same
        # moment cannot miss this row nor this row miss the key. Every read comes first.
        @firestore.transactional
        def _declare(transaction) -> bool:
            held = {
                doc.id: doc.to_dict() or {} for doc in relationships.stream(transaction=transaction)
            }
            keys = {
                doc.id: doc.to_dict() or {} for doc in unique_keys.stream(transaction=transaction)
            }

            # The proposal this statement might be confirming, found either way it
            # can be named: by the generated name the Studio's confirm button sends
            # back, or by the pair, for an owner who typed a name of their own.
            confirmed = None
            if constraint_name in held and held[constraint_name].get("origin") == "inferred":
                confirmed = constraint_name
            elif constraint_name in held or constraint_name in keys:
                # The case the original error was written for, and it still
                # fires: a second declaration cannot share a handle with the
                # first, because the handle is all `DROP CONSTRAINT` has.
                raise ValueError(
                    f"constraint {constraint_name} already exists on {collection}.{dataset_name}"
                )
            else:
                for name, data in held.items():
                    if data.get("origin") == "inferred" and data.get("pair-digest") == digest:
                        confirmed = name
                        break

            proposed = held[confirmed] if confirmed is not None else {}
            stated = cardinality
            if cardinality == "many_to_one" and proposed.get("cardinality") == "one_to_one":
                stated = "one_to_one"

            # An upgrade REPLACES the proposal's document rather than editing it,
            # so a confirmation under a name of the owner's own choosing ends up
            # under that name and the generated one is gone. Anything else leaves
            # two handles for one relationship, only one of which drops it.
            if confirmed is not None and confirmed != constraint_name:
                transaction.delete(relationships.document(confirmed))

            transaction.set(
                relationships.document(constraint_name),
                _row(proposed, _raised_cardinality(stated, _keyed(keys.values(), column))),
            )
            return confirmed is not None

        def _row(proposed: dict, cardinality_fields: dict) -> dict:
            return {
                "name": constraint_name,
                "kind": "maps",
                # The NEAR end, denormalised from the path this document already
                # lives at. Redundant for the forward read, where the parent
                # says it - and required for the reverse one, which arrives via
                # a collection group query holding a document and no context
                # about whose child it is. This is not a mirrored row: it is one
                # row carrying its own address, so there is nothing to drift.
                "workspace": self.workspace,
                "collection": collection,
                "dataset": dataset_name,
                "column": column,
                # Stored SPLIT, never as a dotted string: a dataset name may
                # contain dots and every consumer that re-parsed one would have
                # to agree where the boundaries are.
                "references-workspace": self.workspace,
                "references-collection": far_collection,
                "references-dataset": far_dataset,
                "references-column": references_column,
                # Declared, never measured - nothing samples the data to check.
                **cardinality_fields,
                "origin": "asserted",
                "status": "active",
                "asserted-by": author,
                "asserted-at-ms": int(time.time() * 1000),
                "verified-at-ms": None,
                # Keyed on the pair so a later proposal of the same claim finds
                # this row and does not write itself beside it.
                "pair-digest": digest,
                # What was proposed, kept after confirmation rather than
                # cleared. `confidence` and `evidence` are how this row came to
                # be looked at, and an owner reviewing the graph later is
                # entitled to see that it began as a machine proposal and on
                # what evidence. Both are absent on a relationship nobody
                # proposed, which is the honest thing for a row that was typed
                # from knowledge rather than measured.
                "confidence": proposed.get("confidence"),
                "evidence": proposed.get("evidence"),
                "proposed-at-ms": proposed.get("proposed-at-ms"),
                "proposed-by": proposed.get("proposed-by"),
            }

        was_proposed = _declare(self.firestore_client.transaction())

        emit_audit(
            "confirm_relationship" if was_proposed else "declare_relationship",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            constraint=constraint_name,
            references=f"{far_collection}.{far_dataset}",
        )

    def propose_relationship(
        self,
        dataset_identifier: str,
        column: str,
        references_dataset: str,
        references_column: str,
        cardinality: str,
        confidence: float,
        evidence: dict,
        proposer: str,
    ) -> str | None:
        """Record a relationship inference SUGGESTS, for a person to judge.

        Returns the constraint name written, or None if the pair was already
        settled - suppressed by a rejection, or already asserted by someone.

        NOT REACHABLE FROM DDL, and that is the point.
        `ALTER TABLE ... ADD CONSTRAINT` means asserted by definition: someone
        wrote the statement, so a person is standing behind the claim. A
        proposal has nobody standing behind it, so it gets its own entrance and
        the inference job calls this directly. There is no SQL for it, and there
        should not be - a statement that wrote `origin='inferred'` would let a
        person disclaim a claim they had in fact made.

        `status='unverified'`, so the row is VISIBLE BUT INERT: it appears in
        `information_schema.column_relationships` and in the Studio carrying its
        evidence, and it is filtered out of every OData surface that a BI client
        would act on. A `NavigationProperty` is a promise that joining two
        entity sets returns rows, and that is not something a guess may say.

        Idempotent on the pair. The constraint name is generated from the pair
        alone, so a second run over unchanged data addresses the same document
        and updates its score; it does not accumulate a proposal per run. What
        does NOT survive a re-proposal is anything a person did to the row - an
        asserted row is left alone, and a suppressed pair is not written at all.

        Args:
            column: the near end, on this dataset
            references_dataset: the far end's dataset, in this workspace
            confidence: 0..1, the job's own score
            evidence: what was observed - overlap ratio, sample size, the
                cardinalities compared. Stored as a map and shown to the owner
                in full, because a bare score is not something anyone can judge.
            proposer: the job identity, recorded where a person's name goes on
                an assertion. It must be visibly not a person.
        """
        if not proposer:
            raise ValueError("proposer must be provided when proposing a relationship")
        if not 0.0 <= float(confidence) <= 1.0:
            raise ValueError(f"confidence must be between 0 and 1, got {confidence!r}")

        collection, dataset_name = self._local_parts(dataset_identifier)
        far_collection, far_dataset = self._local_parts(self._qualify(references_dataset))
        self._assert_related_tables((collection, dataset_name), (far_collection, far_dataset))

        digest = relationship_pair_digest(column, far_collection, far_dataset, references_column)

        # A rejected pair is not proposed again. Checked here rather than left
        # to the job because the job is not the only caller that could exist,
        # and a suppression that only holds when the caller remembers to look
        # is not a suppression.
        suppression = self._relationship_suppressions_collection(collection, dataset_name).document(
            digest
        )
        if suppression.get().exists:
            return None

        relationships = self._relationships_collection(collection, dataset_name)
        constraint_name = generated_constraint_name(
            column, far_collection, far_dataset, references_column
        )

        # Never overwrite a person. An asserted row for this pair - under the
        # generated name or under one an owner chose - means the question is
        # already answered, and a proposal beside it would ask it again.
        # Streamed rather than queried for the reason `declare_relationship`
        # gives: the field is hyphenated and the subcollection is tens of rows.
        for existing_doc in relationships.stream():
            data = existing_doc.to_dict() or {}
            if data.get("origin") == "inferred":
                continue
            if existing_doc.id == constraint_name or data.get("pair-digest") == digest:
                return None
            if (
                (data.get("column") or "").casefold() == (column or "").casefold()
                and (data.get("references-collection") or "").casefold()
                == far_collection.casefold()
                and (data.get("references-dataset") or "").casefold() == far_dataset.casefold()
                and (data.get("references-column") or "").casefold()
                == (references_column or "").casefold()
            ):
                # An asserted row written before `pair-digest` existed. Matched
                # on its parts so the first inference run against an existing
                # catalog does not re-propose every relationship already
                # declared by hand.
                return None

        relationships.document(constraint_name).set(
            {
                "name": constraint_name,
                "kind": "maps",
                "workspace": self.workspace,
                "collection": collection,
                "dataset": dataset_name,
                "column": column,
                "references-workspace": self.workspace,
                "references-collection": far_collection,
                "references-dataset": far_dataset,
                "references-column": references_column,
                # Inferred from the shape of the data, and the weakest part of
                # the proposal: a cardinality read off statistics is a guess
                # about a join's fan-out, shown to the person who confirms it.
                "cardinality": cardinality,
                "origin": "inferred",
                "status": "unverified",
                "confidence": float(confidence),
                "evidence": dict(evidence or {}),
                "pair-digest": digest,
                "proposed-by": proposer,
                "proposed-at-ms": int(time.time() * 1000),
                # An assertion's fields, deliberately empty. A proposal has no
                # author and has not been verified; filling either in with the
                # job's name would make a guess look like a person's statement
                # to every consumer that reads these fields.
                "asserted-by": None,
                "asserted-at-ms": None,
                "verified-at-ms": None,
            }
        )

        emit_audit(
            "propose_relationship",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=proposer,
            constraint=constraint_name,
            references=f"{far_collection}.{far_dataset}",
        )
        return constraint_name

    def reject_relationship(
        self,
        dataset_identifier: str,
        constraint_name: str,
        author: str | None = None,
        reason: str | None = None,
    ) -> bool:
        """Reject one proposal, and record that the pair is not to be proposed again.

        Returns True if a proposal was rejected.

        Two writes, and the second is the one that matters. Deleting the
        proposal without recording the rejection would leave the owner facing
        the same claim after the next run, which is how a review queue stops
        being reviewed.

        THE SUPPRESSION KEYS ON THE PAIR, not on this constraint name - see
        `RELATIONSHIP_SUPPRESSIONS_SUBCOLLECTION`. The name is generated, so a
        record against it would be defeated by the next run generating another.

        Only a proposal can be rejected. An asserted relationship is removed
        with `DROP CONSTRAINT`, which says what it does and leaves no
        suppression behind - dropping a relationship someone declared should not
        quietly forbid inference from ever raising it again.
        """
        if not author:
            raise ValueError("author must be provided when rejecting a relationship")

        collection, dataset_name = self._local_parts(dataset_identifier)
        doc_ref = self._relationships_collection(collection, dataset_name).document(constraint_name)
        snapshot = doc_ref.get()
        if not snapshot.exists:
            raise ConstraintNotFound(
                f"Constraint not found: {constraint_name} on {collection}.{dataset_name}"
            )

        data = snapshot.to_dict() or {}
        if data.get("origin") != "inferred":
            raise ValueError(
                f"constraint {constraint_name} on {collection}.{dataset_name} was asserted, "
                "not proposed - remove it with DROP CONSTRAINT"
            )

        digest = data.get("pair-digest") or relationship_pair_digest(
            data.get("column") or "",
            data.get("references-collection") or "",
            data.get("references-dataset") or "",
            data.get("references-column") or "",
        )

        # The suppression goes in FIRST. If the second write fails the owner
        # sees the proposal again and can reject it again, which is a nuisance;
        # the other order loses the rejection and re-proposes forever, which is
        # the failure this method exists to prevent.
        self._relationship_suppressions_collection(collection, dataset_name).document(digest).set(
            {
                "pair-digest": digest,
                "workspace": self.workspace,
                "collection": collection,
                "dataset": dataset_name,
                "column": data.get("column"),
                "references-collection": data.get("references-collection"),
                "references-dataset": data.get("references-dataset"),
                "references-column": data.get("references-column"),
                # What was rejected, kept so the record can be read back as a
                # decision rather than as a bare prohibition: someone reviewing
                # this later needs to know the claim was rejected at 0.94
                # confidence, not merely that it was rejected.
                "rejected-confidence": data.get("confidence"),
                "rejected-evidence": data.get("evidence"),
                "rejected-by": author,
                "rejected-at-ms": int(time.time() * 1000),
                "reason": reason,
            }
        )
        doc_ref.delete()

        emit_audit(
            "reject_relationship",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            constraint=constraint_name,
            references=(f"{data.get('references-collection')}.{data.get('references-dataset')}"),
        )
        return True

    def list_relationship_suppressions(self, dataset_identifier: str) -> list[dict]:
        """The column pairs this dataset's owner has rejected.

        Read by the inference job before it proposes, and by nothing else -
        a suppression is not part of the graph and does not appear in the
        projection. It records the absence of a relationship, and
        `information_schema.column_relationships` lists relationships.
        """
        collection, dataset_name = self._local_parts(dataset_identifier)
        results = []
        for doc in self._relationship_suppressions_collection(collection, dataset_name).stream():
            data = doc.to_dict() or {}
            data.setdefault("pair-digest", doc.id)
            results.append(data)
        return results

    def drop_relationship(
        self,
        dataset_identifier: str,
        constraint_name: str,
        author: str | None = None,
        missing_ok: bool = False,
    ) -> bool:
        """Remove one constraint by name: a declared relationship, or a unique key.

        `DROP CONSTRAINT` names a constraint without saying which kind, and the two
        share one set of names on a table.

        Returns True if one was removed, False if there was none and
        `missing_ok` allowed that - a drop that silently matched nothing would
        let a typo read as success.

        DROPPING A PROPOSAL IS REJECTING IT, and that is why this branches. An
        `origin='inferred'` row is a question nobody has answered; there is no
        reason to remove one except to answer "no", and if the removal left no
        record the next inference run would ask again. So a drop against a
        proposal records the suppression `reject_relationship` writes.

        This also gives the Studio a write path that needs no new grammar. The
        confirm button emits `ADD CONSTRAINT` and the dismiss button emits
        `DROP CONSTRAINT`, both of which the engine already parses, and both of
        which are a person making a statement - which is the only kind of thing
        DDL should carry (see `propose_relationship` for the other side of
        that rule).

        Dropping an ASSERTED relationship is unchanged and leaves nothing
        behind. Removing something a person declared should not quietly forbid
        inference from ever raising it again.
        """
        if not author:
            raise ValueError("author must be provided when dropping a relationship")

        collection, dataset_name = self._local_parts(dataset_identifier)
        doc_ref = self._relationships_collection(collection, dataset_name).document(constraint_name)
        snapshot = doc_ref.get()
        if not snapshot.exists:
            if self._drop_unique_key(collection, dataset_name, constraint_name, author):
                return True
            if missing_ok:
                return False
            raise ConstraintNotFound(
                f"Constraint not found: {constraint_name} on {collection}.{dataset_name}"
            )
        if (snapshot.to_dict() or {}).get("origin") == "inferred":
            return self.reject_relationship(dataset_identifier, constraint_name, author=author)
        doc_ref.delete()

        emit_audit(
            "drop_relationship",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            constraint=constraint_name,
        )
        return True

    # -- Unique keys -----------------------------------------------------

    def declare_unique_key(
        self, dataset_identifier: str, constraint_name: str, column: str, author: str | None = None
    ) -> None:
        """Declare, without enforcing, that `column` holds no value twice.

        `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE (column) NOT ENFORCED`. Nothing checks
        it, now or later. The foreign keys on the column become one-to-one with it.
        """
        if not author:
            raise ValueError("author must be provided when declaring a unique key")
        collection, dataset_name = self._local_parts(dataset_identifier)
        if not self._table_record_exists(collection, dataset_name):
            raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")
        keys = self._unique_keys_collection(collection, dataset_name)
        relationships = self._relationships_collection(collection, dataset_name)

        @firestore.transactional
        def _declare(transaction) -> None:
            related = list(relationships.stream(transaction=transaction))
            taken = {doc.id for doc in keys.stream(transaction=transaction)}
            if constraint_name in taken | {doc.id for doc in related}:
                raise ValueError(
                    f"constraint {constraint_name} already exists on {collection}.{dataset_name}"
                )
            transaction.set(
                keys.document(constraint_name),
                {
                    "name": constraint_name,
                    # Its own address, for the workspace-wide read.
                    "workspace": self.workspace,
                    "collection": collection,
                    "dataset": dataset_name,
                    "column": column,
                    "asserted-by": author,
                    "asserted-at-ms": int(time.time() * 1000),
                },
            )
            for doc in related:
                data = doc.to_dict() or {}
                # A proposal is a measurement, and takes the key into account when confirmed.
                if data.get("origin") == "inferred" or not _keyed([data], column):
                    continue
                if data.get("cardinality") == "many_to_one":
                    transaction.set(
                        relationships.document(doc.id),
                        _raised_cardinality("many_to_one", True),
                        merge=True,
                    )

        _declare(self.firestore_client.transaction())

        emit_audit(
            "declare_unique_key",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            constraint=constraint_name,
            column=column,
        )

    def _drop_unique_key(
        self, collection: str, dataset_name: str, constraint_name: str, author: str | None
    ) -> bool:
        """Remove a unique key, and what it alone made of the foreign keys on its column.
        Returns whether there was one."""
        keys = self._unique_keys_collection(collection, dataset_name)
        relationships = self._relationships_collection(collection, dataset_name)

        @firestore.transactional
        def _drop(transaction) -> bool:
            held = {doc.id: doc.to_dict() or {} for doc in keys.stream(transaction=transaction)}
            related = list(relationships.stream(transaction=transaction))
            dropped = held.pop(constraint_name, None)
            if dropped is None:
                return False
            transaction.delete(keys.document(constraint_name))
            column = dropped.get("column")
            if _keyed(held.values(), column):  # by another key
                return True
            for doc in related:
                data = doc.to_dict() or {}
                without_key = data.get("cardinality-without-key")
                if without_key and _keyed([data], column):
                    transaction.set(
                        relationships.document(doc.id),
                        _raised_cardinality(without_key, False),
                        merge=True,
                    )
            return True

        if not _drop(self.firestore_client.transaction()):
            return False
        emit_audit(
            "drop_unique_key",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            constraint=constraint_name,
        )
        return True

    def list_unique_keys(self, dataset_identifier: str) -> list[dict]:
        """Every unique key declared on this dataset, as plain dicts."""
        keys = self._unique_keys_collection(*self._local_parts(dataset_identifier))
        return [{"name": doc.id, **(doc.to_dict() or {})} for doc in keys.stream()]

    def list_workspace_unique_keys(self) -> list[dict]:
        """Every unique key declared in this workspace, as plain dicts, unauthorized.

        One collection group query, on `list_workspace_relationships`' terms: the workspace
        filter is all that confines it to one tenant, and a row from elsewhere is a hard
        failure. REQUIRES collection-group scope on `unique-keys`.`workspace` (README,
        "Firestore indexes").
        """
        from google.cloud.firestore_v1 import FieldFilter

        query = self.firestore_client.collection_group(UNIQUE_KEYS_SUBCOLLECTION).where(
            filter=FieldFilter("workspace", "==", self.workspace)
        )
        results = []
        for doc in query.stream():
            data = {"name": doc.id, **(doc.to_dict() or {})}
            if data.get("workspace") != self.workspace:
                raise ValueError(
                    "collection group query returned a unique key from workspace "
                    f"{data.get('workspace')!r} while reading {self.workspace!r}"
                )
            results.append(data)
        return results

    def constrained_column_renamed(
        self, dataset_identifier: str, column: str, new_column: str, author: str | None = None
    ) -> None:
        """A column was renamed: the constraints that name it, here and on other tables,
        follow it. Unlike a dropped column it is still the data they were declared about.

        Proposals are left for the next inference run. Their name is a digest of the pair, so
        one moved here would be proposed a second time under the new name.
        """
        collection, dataset_name = self._local_parts(dataset_identifier)
        identifier = f"{collection}.{dataset_name}"

        keys = self._unique_keys_collection(collection, dataset_name)
        for key in self.list_unique_keys(identifier):
            if _keyed([key], column):
                keys.document(key["name"]).set({"column": new_column}, merge=True)

        # A table can reference itself, so one row can change at both ends.
        rows = {}
        for end, found in (
            ("column", self.list_relationships(identifier)),
            ("references-column", self.find_relationships_to(identifier)),
        ):
            for row in found:
                address = (row.get("collection"), row.get("dataset"), row.get("name"))
                if (row.get(end) or "").casefold() != column.casefold():
                    continue
                if row.get("origin") == "inferred" or not all(address):
                    continue
                rows.setdefault(address, (row, {}))[1][end] = new_column
        for (near_collection, near_dataset, name), (row, change) in rows.items():
            now = {**row, **change}
            change["pair-digest"] = relationship_pair_digest(
                now["column"],
                now["references-collection"],
                now["references-dataset"],
                now["references-column"],
            )
            self._relationships_collection(near_collection, near_dataset).document(name).set(
                change, merge=True
            )
            emit_audit(
                "repoint_relationship",
                resource_type=ResourceType.DATASET,
                workspace=self.workspace,
                collection=near_collection,
                resource=near_dataset,
                author=author,
                constraint=name,
                renamed_column=f"{identifier}.{column}",
                new_column=new_column,
            )

    # -- Verification and decay (design §9) -----------------------------
    #
    # SPLIT INTO TWO MECHANISMS, deliberately, and the design's single periodic
    # checker was wrong for half of it.
    #
    # EXISTENCE is checked WHEN THE THING STOPS EXISTING - here, on the write
    # that removes it. A rename, a drop or a dropped column is the moment the
    # fact is known for certain and for nothing: the write is already holding
    # the identifiers, and the reverse lookup answers "what points at this" in
    # one query. Scanning for missing endpoints later would re-derive, at a
    # cost and after a delay, something a write path had in hand.
    #
    # VALUES are re-checked by the inference job, which builds the sketches a
    # re-score needs anyway - see `opteryx_catalog.inference.relationships`.
    #
    # A BROKEN EDGE IS KEPT. "These used to correspond and no longer do" is
    # information; deleting it hides a data problem instead of surfacing one.

    def _mark_relationship_broken(
        self,
        collection: str,
        dataset_name: str,
        constraint_name: str,
        *,
        reason: str,
        detail: str,
        author: str | None,
    ) -> None:
        """Flip one relationship to `broken`, keeping everything it recorded.

        A MERGE, never a set. The row's `evidence` is the last thing anyone
        measured about this pair, and it is what makes a break readable as
        "these used to correspond" rather than as a bare flag - so this adds
        fields and overwrites `status`, and touches nothing else.

        `verified-at-ms` is stamped because an existence check IS a check, and
        the strongest kind: it did not sample, it observed. A reader comparing
        that stamp against today is entitled to know this was settled now.
        """
        self._relationships_collection(collection, dataset_name).document(constraint_name).set(
            {
                "status": "broken",
                # Why, in two registers. `broken-reason` is a token a consumer
                # can branch on; `broken-detail` is the sentence a person
                # reads, and it names what went missing - which is the only
                # part that makes the row actionable rather than alarming.
                "broken-reason": reason,
                "broken-detail": detail,
                "broken-at-ms": int(time.time() * 1000),
                "verified-at-ms": int(time.time() * 1000),
            },
            merge=True,
        )

        emit_audit(
            "break_relationship",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            constraint=constraint_name,
            reason=reason,
            detail=detail,
        )

    def _break_inbound_relationships(
        self,
        collection: str,
        dataset_name: str,
        *,
        reason: str,
        detail: str,
        author: str | None,
        column: str | None = None,
    ) -> list[dict]:
        """Break every relationship elsewhere that points at this dataset.

        THE DESIGN SAID NOT TO DO THIS, and the reasoning has been superseded.
        `rename_dataset` used to leave inbound references stale on purpose,
        because "chasing inbound references would mean scanning every dataset
        in the workspace". That was true when it was written and is not now:
        `find_relationships_to` is a collection group query - ONE indexed read,
        the same one `information_schema.column_relationships` already makes on
        every `$metadata` build. The punt now costs more than the fix.

        `column` narrows it to references at one column, which is what
        `ALTER TABLE ... DROP COLUMN` needs; without it the whole dataset went.

        Returns the rows it broke, so the caller can say who to tell. Each one
        was ASSERTED BY SOMEONE ELSE, on a dataset this author may not own -
        which is exactly why the return value matters and a status column
        alone would not be enough.
        """
        broken = []
        for row in self.find_relationships_to(f"{collection}.{dataset_name}"):
            if (
                column is not None
                and (row.get("references-column") or "").casefold() != column.casefold()
            ):
                continue
            near_collection = row.get("collection")
            near_dataset = row.get("dataset")
            name = row.get("name")
            if not (near_collection and near_dataset and name):
                # A row with no near address cannot be located to be updated.
                # It also cannot be rendered, since the projection reads these
                # same fields, so this is an integrity problem rather than a
                # verification one - `integrity.py` is where it belongs.
                logger.warning(
                    "inbound relationship with no near address on %s.%s: %r",
                    collection,
                    dataset_name,
                    name,
                )
                continue
            if row.get("status") == "broken":
                continue
            self._mark_relationship_broken(
                near_collection,
                near_dataset,
                name,
                reason=reason,
                detail=detail,
                author=author,
            )
            broken.append(row)
        return broken

    def _repoint_inbound_relationships(
        self,
        old_collection: str,
        old_dataset: str,
        new_collection: str,
        new_dataset: str,
        *,
        author: str | None,
    ) -> list[dict]:
        """Follow every inbound reference across a rename.

        REPOINTED, NOT BROKEN, and the distinction is the whole reason rename
        and drop are handled separately. A renamed dataset is the same dataset:
        its snapshots, tags and relationships all travel, so a reference to it
        is still a reference to the data it names. Marking those broken would
        report a data problem where there is none, and an owner who "fixed" it
        by dropping the constraint would lose a true relationship to a
        bookkeeping event.

        A drop is the opposite - the referenced thing is gone - and that is
        what `_break_inbound_relationships` is for.

        This writes to relationship documents under OTHER datasets, which the
        renamer may not own. That is repair, not escalation: the reference
        already named this dataset, and the alternative is leaving a row that
        points at nothing. Nothing new is disclosed - the rows are not returned
        to a caller, only to the audit trail.
        """
        repointed = []
        for row in self.find_relationships_to(f"{old_collection}.{old_dataset}"):
            near_collection = row.get("collection")
            near_dataset = row.get("dataset")
            name = row.get("name")
            if not (near_collection and near_dataset and name):
                logger.warning(
                    "inbound relationship with no near address on %s.%s: %r",
                    old_collection,
                    old_dataset,
                    name,
                )
                continue
            self._relationships_collection(near_collection, near_dataset).document(name).set(
                {
                    "references-collection": new_collection,
                    "references-dataset": new_dataset,
                },
                merge=True,
            )
            emit_audit(
                "repoint_relationship",
                resource_type=ResourceType.DATASET,
                workspace=self.workspace,
                collection=near_collection,
                resource=near_dataset,
                author=author,
                constraint=name,
                references=f"{new_collection}.{new_dataset}",
                previous_references=f"{old_collection}.{old_dataset}",
            )
            repointed.append(row)
        return repointed

    def relationships_through_column(self, dataset_identifier: str, column: str) -> list[dict]:
        """Every relationship that would point at nothing if `column` went.

        BOTH DIRECTIONS, and they are not equivalent to the caller:

          * outbound - declared ON this dataset, at this column. Its author is
            this dataset's owner, so naming it back to them discloses nothing.
          * inbound - declared elsewhere, referencing this column. Its far end
            is a dataset the asker may hold no grant on, so these rows are
            marked `"inbound": True` and a caller that renders a message MUST
            NOT name them (§8.2). They are here to be broken and to be
            notified about, not to be shown to whoever dropped the column.

        Read at plan time by `ALTER TABLE ... DROP COLUMN`, which is the whole
        point: telling someone before the damage beats recording it after.
        """
        collection, dataset_name = self._local_parts(dataset_identifier)
        target = (column or "").casefold()

        through = []
        for row in self.list_relationships(dataset_identifier):
            if (row.get("column") or "").casefold() == target:
                through.append({**row, "inbound": False})
        for row in self.find_relationships_to(f"{collection}.{dataset_name}"):
            if (row.get("references-column") or "").casefold() == target:
                through.append({**row, "inbound": True})
        return through

    def break_relationships_through_column(
        self,
        dataset_identifier: str,
        column: str,
        *,
        author: str | None = None,
    ) -> list[dict]:
        """Mark broken every relationship that ran through a dropped column.

        Called AFTER the column is gone, by whoever executed the drop. The
        plan-time check refuses the case worth refusing (an asserted outbound
        relationship, §6.1); what reaches here is what was allowed through -
        proposals, and inbound references the dropper was deliberately not
        told about because naming them would disclose a dataset they cannot
        read.

        A unique key on the column goes: it said something about that column and
        nothing else.

        Returns what it broke, including inbound rows, so the caller can notify
        the people who asserted them. That notification is the point: an
        inbound reference nobody is told about is a status field nobody reads.
        """
        collection, dataset_name = self._local_parts(dataset_identifier)
        detail = f"column {collection}.{dataset_name}.{column} was dropped"

        for key in self.list_unique_keys(dataset_identifier):
            if _keyed([key], column):
                self._drop_unique_key(collection, dataset_name, key["name"], author)

        broken = []
        for row in self.list_relationships(dataset_identifier):
            if (row.get("column") or "").casefold() != (column or "").casefold():
                continue
            if row.get("status") == "broken":
                continue
            self._mark_relationship_broken(
                collection,
                dataset_name,
                row.get("name"),
                reason="column-dropped",
                detail=detail,
                author=author,
            )
            broken.append({**row, "inbound": False})

        broken.extend(
            {**row, "inbound": True}
            for row in self._break_inbound_relationships(
                collection,
                dataset_name,
                reason="column-dropped",
                detail=detail,
                author=author,
                column=column,
            )
        )
        return broken

    def record_relationship_verification(
        self,
        dataset_identifier: str,
        constraint_name: str,
        *,
        status: str,
        evidence: dict | None = None,
        confidence: float | None = None,
        cardinality_observed: str | None = None,
        verifier: str | None = None,
    ) -> None:
        """Write back what a re-score of a declared pair observed.

        A NARROW MERGE over a row the job already located, which is the one
        bulk write the cluster key does nothing for - and the reason this takes
        a constraint name rather than re-deriving one.

        `status=None` records the MEASUREMENT and leaves the status alone,
        which is the honest outcome more often than it looks. A score that is
        neither good enough to confirm nor bad enough to condemn should move
        `verified-at-ms` and the evidence and nothing else - and a proposal
        stays 'unverified' whatever it scores, because a machine re-measuring
        its own guess does not turn it into a claim; only a person's
        confirmation does (§7.4).

        `cardinality_observed` is recorded BESIDE the declared cardinality and
        never over it. The person who wrote `many_to_one` is the authority on
        what the relationship means; a fan-out read off statistics is a
        measurement of what the data currently is. Where they disagree, both
        belong on the row - overwriting would destroy the disagreement, which
        is the finding.
        """
        if status is not None and status not in {"active", "broken", "unverified"}:
            raise ValueError(f"unknown verification status: {status!r}")

        collection, dataset_name = self._local_parts(dataset_identifier)
        now_ms = int(time.time() * 1000)
        payload: dict = {
            "verified-at-ms": now_ms,
            "verified-by": verifier,
            "cardinality-observed": cardinality_observed,
        }
        if status is not None:
            payload["status"] = status
        if evidence is not None:
            payload["evidence"] = dict(evidence)
        if confidence is not None:
            payload["confidence"] = float(confidence)
        if status == "broken":
            payload["broken-reason"] = "values-diverged"
            payload["broken-detail"] = (
                "the values no longer correspond - see this row's evidence for what was compared"
            )
            payload["broken-at-ms"] = now_ms
        elif status == "active":
            # A repair is as much a fact as a break. Clearing these stops a row
            # that has come back from reading as broken forever, which is how a
            # status column stops being believed. Only an explicit 'active'
            # clears them: an inconclusive re-score (`status=None`) knows
            # nothing about why the row broke and must not erase the answer.
            payload["broken-reason"] = None
            payload["broken-detail"] = None
            payload["broken-at-ms"] = None

        self._relationships_collection(collection, dataset_name).document(constraint_name).set(
            payload, merge=True
        )

        emit_audit(
            "verify_relationship",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=verifier,
            constraint=constraint_name,
            status=status,
            cardinality_observed=cardinality_observed,
        )

    def find_relationships_to(self, dataset_identifier: str) -> list[dict]:
        """Every relationship pointing AT this dataset, from anywhere in this
        workspace - the reverse of `list_relationships`.

        A collection group query, which matches every `relationships`
        subcollection in the database whatever its parent, so this is one
        indexed read rather than a walk over every dataset in the workspace.
        That is what makes it affordable to store one row per relationship
        instead of a mirrored copy keyed the other way.

        THE WORKSPACE FILTER IS LOAD-BEARING. Workspaces are root collections in
        a single database, so a collection group query crosses all of them: this
        would return other workspaces' relationships if the filter were dropped
        or mistyped. It is sound because a relationship cannot cross a workspace
        - refused at plan time - so `references-workspace` always equals the
        workspace whose datasets are being asked about. That makes the filter an
        invariant rather than a hope, but it is still the one place in this
        feature where visibility depends on a predicate being right, and a
        caller must not treat these rows as already authorized: whoever renders
        them still owes a read check on each near end.

        REQUIRES A COLLECTION GROUP INDEX on `relationships` over
        (references-workspace, references-collection, references-dataset).
        Collection-group scope is not automatic; until the index exists Firestore
        refuses the query outright rather than answering it slowly.

        THE BACKTICKS ARE LOAD-BEARING. Every field this catalog stores is
        hyphenated (`created-by`, `target-view`, and these), which is fine until
        one is used in a QUERY: an unquoted Firestore property path must match
        `[a-zA-Z_][a-zA-Z_0-9]*`, so a bare "references-workspace" is rejected
        outright with InvalidArgument. Quoting is the documented escape and
        changes nothing about how the field is stored.
        """
        from google.cloud.firestore_v1 import FieldFilter

        collection, dataset_name = self._local_parts(dataset_identifier)
        query = (
            self.firestore_client.collection_group(RELATIONSHIPS_SUBCOLLECTION)
            .where(filter=FieldFilter("`references-workspace`", "==", self.workspace))
            .where(filter=FieldFilter("`references-collection`", "==", collection))
            .where(filter=FieldFilter("`references-dataset`", "==", dataset_name))
        )
        results = []
        for doc in query.stream():
            data = doc.to_dict() or {}
            data.setdefault("name", doc.id)
            results.append(data)
        return results

    def list_relationships(self, dataset_identifier: str) -> list[dict]:
        """Every relationship declared ON this dataset, as plain dicts.

        Only the near side - what this dataset points at. The reverse question
        is `find_relationships_to`, which is a collection group query rather
        than the mirrored row an earlier draft of the design proposed.
        """
        collection, dataset_name = self._local_parts(dataset_identifier)
        results = []
        for doc in self._relationships_collection(collection, dataset_name).stream():
            data = doc.to_dict() or {}
            data.setdefault("name", doc.id)
            results.append(data)
        return results

    def list_workspace_relationships(self) -> list[dict]:
        """Every relationship declared anywhere in this workspace, as plain dicts.

        ONE collection group query, not a walk. The alternative - enumerate the
        collections, enumerate each one's datasets, then read each dataset's
        subcollection - costs `1 + collections + datasets` sequential round
        trips to return a set of rows that numbers in the tens, and it grows
        with the size of the workspace rather than with the number of
        relationships in it. Measured on a 25-dataset workspace: 31 round trips
        and 10.1s, against 150ms for this query, for an identical row set.

        Every document carries its own near address (`workspace`, `collection`,
        `dataset`), denormalised by `declare_relationship` from the path it
        lives at, so a row that arrives here with no context about whose child
        it is still says which dataset declared it. That is what makes the
        walk redundant rather than merely slow.

        THE WORKSPACE FILTER IS LOAD-BEARING, exactly as in
        `find_relationships_to`. Workspaces are root collections in a single
        database, so a collection group query crosses all of them and this
        would return other tenants' relationships if the filter were dropped or
        mistyped. It is sound because a relationship cannot cross a workspace -
        refused at plan time - so `workspace` is an invariant rather than a
        hope. The re-check below cannot fire against a correct query; it is
        there so that an edit which breaks the filter fails loudly here instead
        of quietly widening what the caller downstream is handed.

        Unlike `find_relationships_to`'s three, this field needs NO backticks:
        `workspace` already matches Firestore's bare property path grammar. It
        needs no declared composite index either - the automatic single-field
        index carries it, provided collection group scope has not been removed
        by a field exemption.

        The rows are NOT authorized. Both ends of every row still owe a read
        check to whoever renders them - see
        `information_schema.column_relationships`, which is this method's only
        caller and makes both.
        """
        from google.cloud.firestore_v1 import FieldFilter

        query = self.firestore_client.collection_group(RELATIONSHIPS_SUBCOLLECTION).where(
            filter=FieldFilter("workspace", "==", self.workspace)
        )
        results = []
        for doc in query.stream():
            data = doc.to_dict() or {}
            if data.get("workspace") != self.workspace:
                raise ValueError(
                    "collection group query returned a relationship from workspace "
                    f"{data.get('workspace')!r} while reading {self.workspace!r} - "
                    "the workspace filter is the only thing confining this query to "
                    "one tenant and it is not holding"
                )
            data.setdefault("name", doc.id)
            results.append(data)
        return results

    def set_trigger_suspended(
        self,
        dataset_identifier: str,
        name: str,
        suspended: bool,
        author: str | None = None,
        holder_kind: str = DATASET_HOLDER,
    ) -> None:
        """Suspend or resume one trigger.

        A suspended trigger still exists and `fire_triggers` still reaches it;
        it enqueues nothing and records why. Deliberately distinct from dropping
        it - the suppression stays visible where an operator looks for the reason
        a table stopped updating, rather than leaving no trace at all.
        """
        collection, dataset_name, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        ref = triggers.document(name)
        existing = ref.get()
        if not existing.exists:
            raise TriggerNotFound(f"Trigger not found: {name} on {collection}.{dataset_name}")
        update = {
            "suspended-at-ms": int(time.time() * 1000) if suspended else None,
            "suspended-by": author if suspended else None,
        }
        data = existing.to_dict() or {}
        if not suspended and data.get("event-kind") == SCHEDULE_EVENT_KIND:
            # RESUME RECOMPUTES FROM NOW. A schedule suspended for a week still
            # holds the due instant it was paused on; left alone, the clock
            # would fire it the moment it was resumed, for a slot nobody
            # meant to backfill. The next occurrence after now is what a
            # resumed schedule means.
            update["next-due-at-ms"] = next_due_ms(
                data.get("schedule"), data.get("time-zone"), int(time.time() * 1000)
            )
        ref.update(update)

        emit_audit(
            "suspend_trigger" if suspended else "resume_trigger",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            trigger=name,
        )

    def set_trigger_owner(
        self,
        dataset_identifier: str,
        name: str,
        new_owner: str,
        author: str | None = None,
        holder_kind: str = DATASET_HOLDER,
    ) -> None:
        """Repoint the identity a trigger's unattended runs execute as.

        A platform identity is refused here, not merely by whatever surface the
        caller came in through. The engine's binder asks the same question of
        `ALTER TRIGGER ... OWNER TO`, but this method is reachable by anything
        holding the library, and the direct calls are exactly how the ops ingest
        triggers came to be pinned to `federator` - a check only the SQL path
        applied was a check the SQL path alone obeyed.
        """
        _assert_can_own(
            new_owner, f"trigger {name} on {dataset_identifier}", workspace=self.workspace
        )
        collection, dataset_name, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        ref = triggers.document(name)
        if not ref.get().exists:
            raise TriggerNotFound(f"Trigger not found: {name} on {collection}.{dataset_name}")
        ref.update({"runs-as": new_owner})

        emit_audit(
            "alter_trigger_owner",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            trigger=name,
            new_owner=new_owner,
        )

    def set_trigger_signal_salt(
        self,
        task_identifier: str | tuple,
        name: str,
        salt: str | None,
        author: str | None = None,
    ) -> None:
        """Arm, rotate or disarm a signal trigger's pre-shared-URL firing.

        The URL a webhook sender calls carries a signature: an HMAC over the
        task's qualified name and this salt, under a key only dispatch.opteryx
        holds. The catalog stores the SALT, which is not secret - it exists so
        one trigger's URL can be revoked (salt cleared) or rotated (new salt)
        without rotating the platform key and invalidating every other URL.
        A trigger with no salt has no URL: the fire endpoint answers 404 for
        it, exactly as for a task that does not exist.

        Signal triggers only. A schedule fires on its own clock and a commit
        trigger on its dataset; a URL that fired either would be a second
        event on a trigger that has one.
        """
        collection, task_name, triggers = self._trigger_holder(task_identifier, TASK_HOLDER)
        ref = triggers.document(name)
        existing = ref.get()
        if not existing.exists:
            raise TriggerNotFound(f"Trigger not found: {name} on {collection}.{task_name}")
        if (existing.to_dict() or {}).get("event-kind") != SIGNAL_EVENT_KIND:
            raise ValueError(
                f"trigger {name} on {collection}.{task_name} is not a signal trigger; "
                "only a signal trigger can be fired by URL"
            )
        now_ms = int(time.time() * 1000)
        ref.update(
            {
                "signal-salt": salt,
                "signal-salt-rotated-at-ms": now_ms if salt else None,
                "signal-salt-rotated-by": author if salt else None,
            }
        )

        emit_audit(
            "rotate_trigger_signal_url" if salt else "revoke_trigger_signal_url",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=task_name,
            author=author,
            trigger=name,
        )

    def mark_trigger_fired(
        self,
        dataset_identifier: str,
        name: str,
        status: str,
        holder_kind: str = DATASET_HOLDER,
    ) -> None:
        """Stamp a trigger's last-fired fields. Called by the enqueue path."""
        _, _, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        triggers.document(name).update(
            {
                "last-fired-at-ms": int(time.time() * 1000),
                "last-fired-status": status,
            }
        )

    def claim_trigger_fire(
        self, dataset_identifier: str, name: str, holder_kind: str = DATASET_HOLDER
    ) -> TriggerFireClaim:
        """Atomically claim the right to fire one trigger now.

        THE RACE THIS CLOSES. A floor between firings implemented as "read the
        last stamp, compare, then fire" is two operations with a gap between
        them, and two commits landing within milliseconds both read the old
        stamp and both fire - the floor holds for everything except the burst
        it exists for. Here the read and the stamp are ONE Firestore
        transaction. Firestore serializes conflicting transactions: of two
        concurrent claims one commits, and the other is retried against the
        committed stamp and refused. There is no window between them of any
        width, so this is not "usually" one fire per interval - it is one.

        The claim is `last-claimed-at-ms`, deliberately NOT `last-fired-at-ms`.
        That stamp records every outcome - `error`, `egress-blocked`,
        `owner-missing` - so a floor keyed on it would let a fire that failed
        silence the next interval. The claim is taken BEFORE the submission and
        handed back by `release_trigger_fire` if the submission raises, so a
        fire that did nothing consumes nothing.

        A record with no floor (`minimum-interval-seconds` absent or 0) is granted
        without a write, so a trigger that predates the field costs what it
        always did. `fire_triggers` does not call this for one at all.
        """
        collection, dataset_name, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        ref = triggers.document(name)

        @firestore.transactional
        def _claim(transaction) -> TriggerFireClaim:
            snapshot = ref.get(transaction=transaction)
            if not snapshot.exists:
                raise TriggerNotFound(f"Trigger not found: {name} on {collection}.{dataset_name}")
            data = snapshot.to_dict() or {}
            interval = int(data.get("minimum-interval-seconds") or 0)
            previous = data.get("last-claimed-at-ms")
            previous = None if previous is None else int(previous)
            now_ms = int(time.time() * 1000)

            if interval > 0 and previous is not None and now_ms - previous < interval * 1000:
                return TriggerFireClaim(
                    granted=False, at_ms=previous, previous_ms=None, interval_seconds=interval
                )
            if interval > 0:
                transaction.update(ref, {"last-claimed-at-ms": now_ms})
            return TriggerFireClaim(
                granted=True, at_ms=now_ms, previous_ms=previous, interval_seconds=interval
            )

        return _claim(self.firestore_client.transaction())

    def release_trigger_fire(
        self,
        dataset_identifier: str,
        name: str,
        claim: TriggerFireClaim,
        holder_kind: str = DATASET_HOLDER,
    ) -> None:
        """Hand back a granted claim whose fire did not happen.

        Only while the record still holds THIS claim. A release that runs late
        - after the interval elapsed and a later commit claimed - would
        otherwise put an old stamp under a live claim and let a second fire
        through under it, which is the race `claim_trigger_fire` closes.
        Checked and written in one transaction for the same reason the claim
        is. A claim that wrote nothing has nothing to give back.
        """
        if not claim.granted or claim.interval_seconds <= 0:
            return
        _, _, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        ref = triggers.document(name)

        @firestore.transactional
        def _release(transaction) -> None:
            snapshot = ref.get(transaction=transaction)
            if not snapshot.exists:
                return
            if (snapshot.to_dict() or {}).get("last-claimed-at-ms") != claim.at_ms:
                return
            transaction.update(ref, {"last-claimed-at-ms": claim.previous_ms})

        _release(self.firestore_client.transaction())

    def claim_schedule_tick(
        self, task_identifier: str | tuple, name: str, now_ms: int | None = None
    ) -> ScheduleTickClaim:
        """Atomically claim a schedule trigger's due tick, advancing it past now.

        COMPARE-AND-ADVANCE, in one transaction, for the reason
        `claim_trigger_fire` gives: dispatch.opteryx runs one instance, but
        "one" is a soft guarantee - a rollout serves two revisions at once -
        and two loops reading the same due record must resolve to one fire.
        Both read `next-due-at-ms`; one commits the advance; the other is
        retried against the committed value, finds it in the future, and is
        refused. The singleton is an optimisation, not what correctness rests
        on.

        A MISSED SLOT FIRES ONCE. A record due an hour ago is advanced to the
        first occurrence after NOW, not to the next after its old due instant:
        an outage does not replay every slot it covered. A run windowed OVER a
        dataset covers the gap by construction (its window starts where the
        last success ended), and a windowless task has nothing to replay. The
        number of slots skipped is returned so the fire's audit record can say
        so.

        Handed back by `release_schedule_tick` if the fire raises, so a tick
        that submitted nothing consumes nothing. A hard kill between the
        advance and the submission loses that one slot; the next still fires.
        At-most-once per slot, which is the only order that cannot double-fire
        under overlap.
        """
        now_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
        collection, task_name, triggers = self._trigger_holder(task_identifier, TASK_HOLDER)
        ref = triggers.document(name)

        @firestore.transactional
        def _claim(transaction) -> ScheduleTickClaim:
            snapshot = ref.get(transaction=transaction)
            if not snapshot.exists:
                raise TriggerNotFound(f"Trigger not found: {name} on {collection}.{task_name}")
            data = snapshot.to_dict() or {}
            if data.get("event-kind") != SCHEDULE_EVENT_KIND:
                raise ValueError(
                    f"trigger {name} on {collection}.{task_name} is a "
                    f"{data.get('event-kind') or COMMIT_EVENT_KIND} trigger, not a schedule"
                )
            due = data.get("next-due-at-ms")
            if due is None or int(due) > now_ms:
                return ScheduleTickClaim(granted=False, previous_due_ms=due, next_due_ms=due)
            due = int(due)
            schedule, zone = data.get("schedule"), data.get("time-zone")
            following = next_due_ms(schedule, zone, now_ms)
            skipped = occurrences_between(schedule, zone, due, now_ms)
            transaction.update(ref, {"next-due-at-ms": following})
            return ScheduleTickClaim(
                granted=True,
                previous_due_ms=due,
                next_due_ms=following,
                skipped_occurrences=skipped,
            )

        return _claim(self.firestore_client.transaction())

    def rotate_signal_token(self, task_identifier: str | tuple, author: str | None = None) -> str:
        """Mint a new signal token for a task's signal trigger, replacing any before it.

        The token backs the SIGNED URL form of a signal: dispatch.opteryx hands
        an owner `/invoke/{ws}/{coll}/{task}/by/{identity}/{signature}` where the
        signature is `signal_signature(token, task, identity)`, and a sender
        holding that URL - and nothing else - can fire the trigger attributed
        to `identity`. The token is the platform's, never shown to anyone: the
        signature is what leaves the building, and it is bound to one task and
        one identity, so a URL minted for one pipeline cannot fire another or
        be attributed to someone else.

        Stored in the clear on the trigger record, because verifying a
        signature needs the token and not a digest of it; the record is readable
        only through the catalog's Firestore access, which already guards
        `runs-as`. Never surfaced by `information_schema.triggers`, which
        reports only that a token exists and when it was rotated.

        Rotation invalidates EVERY URL minted from the old token at once. That is
        the point: a URL that has leaked into a log line is revoked by
        rotating, and the owner re-mints for the identities that should keep
        firing. Returns the new key so a caller that must mint immediately
        need not re-read the record; nothing else should hold it.
        """
        if not author:
            raise ValueError("author must be provided when rotating a signal token")
        collection, task_name, triggers = self._trigger_holder(task_identifier, TASK_HOLDER)
        task_doc = self._task_doc_ref(collection, task_name).get()
        if not task_doc.exists:
            raise TaskNotFound(f"Task not found: {collection}.{task_name}")
        pointer = (task_doc.to_dict() or {}).get("trigger") or {}
        ref = triggers.document(pointer.get("name") or "")
        record = ref.get() if pointer.get("name") else None
        if record is None or not record.exists:
            raise TriggerNotFound(f"task {collection}.{task_name} has no trigger held by it")
        if (record.to_dict() or {}).get("event-kind") != SIGNAL_EVENT_KIND:
            raise TriggerNotFound(
                f"trigger {pointer['name']} on {collection}.{task_name} is not a signal trigger"
            )
        token = secrets.token_urlsafe(32)
        ref.update({"signal-token": token, "signal-token-rotated-at-ms": int(time.time() * 1000)})
        emit_audit(
            "rotate_signal_token",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=task_name,
            author=author,
            trigger=pointer["name"],
        )
        return token

    def clear_signal_token(self, task_identifier: str | tuple, author: str | None = None) -> None:
        """Revoke a signal trigger's signal token; every signed URL stops working."""
        if not author:
            raise ValueError("author must be provided when clearing a signal token")
        collection, task_name, triggers = self._trigger_holder(task_identifier, TASK_HOLDER)
        task_doc = self._task_doc_ref(collection, task_name).get()
        if not task_doc.exists:
            raise TaskNotFound(f"Task not found: {collection}.{task_name}")
        pointer = (task_doc.to_dict() or {}).get("trigger") or {}
        ref = triggers.document(pointer.get("name") or "")
        if not pointer.get("name") or not ref.get().exists:
            raise TriggerNotFound(f"task {collection}.{task_name} has no trigger held by it")
        ref.update({"signal-token": None, "signal-token-rotated-at-ms": None})
        emit_audit(
            "clear_signal_token",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=task_name,
            author=author,
            trigger=pointer["name"],
        )

    def release_schedule_tick(
        self, task_identifier: str | tuple, name: str, claim: ScheduleTickClaim
    ) -> None:
        """Hand back a granted tick whose fire did not happen.

        Only while the record still holds THIS claim's advance: a release that
        lands after a later tick claimed again would put a stale due instant
        under a live one and fire the slot twice. Checked and written in one
        transaction, as the claim is.
        """
        if not claim.granted:
            return
        _, _, triggers = self._trigger_holder(task_identifier, TASK_HOLDER)
        ref = triggers.document(name)

        @firestore.transactional
        def _release(transaction) -> None:
            snapshot = ref.get(transaction=transaction)
            if not snapshot.exists:
                return
            if (snapshot.to_dict() or {}).get("next-due-at-ms") != claim.next_due_ms:
                return
            transaction.update(ref, {"next-due-at-ms": claim.previous_due_ms})

        _release(self.firestore_client.transaction())

    def set_trigger_minimum_interval(
        self,
        dataset_identifier: str,
        name: str,
        seconds: int,
        author: str | None = None,
        holder_kind: str = DATASET_HOLDER,
    ) -> None:
        """Set the floor between two firings of one trigger; 0 removes it.

        The only way a trigger that predates the field acquires one, and the
        way an operator turns the default off for a trigger that needs every
        commit. The standing claim is left alone: lowering the floor takes
        effect at the next commit, and raising it does not retroactively
        excuse a fire that already happened.
        """
        seconds = _validate_minimum_interval(seconds)
        collection, dataset_name, triggers = self._trigger_holder(dataset_identifier, holder_kind)
        ref = triggers.document(name)
        if not ref.get().exists:
            raise TriggerNotFound(f"Trigger not found: {name} on {collection}.{dataset_name}")
        ref.update({"minimum-interval-seconds": seconds})

        emit_audit(
            "alter_trigger_minimum_interval",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            trigger=name,
            minimum_interval_seconds=seconds,
        )

    # ------------------------------------------------------------------
    # Fork registry (docs/design/FORKS_DESIGN.md S3.2)
    # ------------------------------------------------------------------
    #
    # Every method here addresses an UPSTREAM, which is very often in another
    # workspace - a fork of `samples.tpch_sf1.lineitem` into `personal.justin`
    # registers on the sample, not on the fork. So these take FULLY QUALIFIED
    # names and resolve their own document refs, rather than going through
    # `_local_parts` like the tag methods beside them, which would refuse the
    # common case.

    @staticmethod
    def fork_registry_id(fork_identifier: str) -> str:
        """The registry document id for a fork, from its fully qualified name.

        The name IS the id (with `.` as `:`, which Firestore document ids may
        not contain): registering twice writes the same document twice rather
        than creating a second row, and dropping a fork deletes by id without
        a query. `:` rather than `_` because a dataset name may contain `_`,
        and two different forks must never collide onto one id.
        """
        return fork_identifier.replace(".", ":")

    def _catalog_for(self, workspace: str) -> OpteryxCatalog:
        """A handle bound to `workspace`, reusing this one's connection settings.

        For the questions a raw document ref cannot answer. `_foreign_properties_ref`
        reaches across workspaces to read ONE flag and deliberately avoids
        constructing a second catalog, because an egress check asks about
        workspaces whose own gates would refuse it. Loading a dataset is the
        opposite case: a clone genuinely needs the source's manifests, history
        and FileIO, and if the source workspace does not exist the clone SHOULD
        fail on that - which is exactly what the constructor's gate says.

        Cached per workspace, because a collection-level clone asks for the same
        one once per dataset and each construction is a Firestore read.
        """
        if workspace == self.workspace:
            return self
        handle = self._sibling_catalogs.get(workspace)
        if handle is None:
            handle = OpteryxCatalog(
                workspace=workspace,
                firestore_project=self._firestore_project,
                firestore_database=self._firestore_database,
                gcs_bucket=self.gcs_bucket,
                firestore_client=self.firestore_client,
            )
            self._sibling_catalogs[workspace] = handle
        return handle

    def _load_qualified(self, identifier: str, load_history: bool = False):
        """Load a dataset by FULLY QUALIFIED name, from whichever workspace owns it.

        `load_dataset` takes a name local to this handle's workspace, so a
        three-part name naming another workspace is not something it can answer
        - it reads the first segment as a collection. This routes to the owning
        workspace's handle first.
        """
        workspace, collection, dataset_name = self._split_qualified(self._qualify(identifier))
        return self._catalog_for(workspace).load_dataset(
            f"{collection}.{dataset_name}", load_history=load_history
        )

    def _foreign_dataset_doc_ref(self, identifier: str):
        """The dataset document for any fully-qualified name in this database.

        Workspaces are sibling root collections (see `_foreign_properties_ref`,
        which reaches across for the same reason): a handle bound to one
        workspace can read another's dataset documents without constructing a
        second catalog, which would re-run the constructor's existence and
        soft-delete gates.
        """
        workspace, collection, dataset_name = self._split_qualified(self._qualify(identifier))
        if workspace == self.workspace:
            return self._dataset_doc_ref(collection, dataset_name)
        return (
            self.firestore_client.collection(workspace)
            .document(collection)
            .collection("datasets")
            .document(dataset_name)
        )

    def _forks_collection(self, upstream_identifier: str):
        return self._foreign_dataset_doc_ref(upstream_identifier).collection(FORKS_SUBCOLLECTION)

    def register_fork(
        self,
        upstream_identifier: str,
        fork_identifier: str,
        pinned_snapshot_id: int,
        author: str | None = None,
    ) -> None:
        """Record on the upstream that `fork_identifier` rests on one of its snapshots.

        WRITTEN BEFORE THE FORK EXISTS, and moved before the old pin is
        released on a resync. The ordering is the safety property: from the
        moment this returns, `pinned_snapshot_ids` reports the snapshot and
        expiration will not retire it, so a fork's manifest can never come to
        name a file that has been deleted. The reverse order has a window in
        which it can.

        Idempotent - the id is the fork's name - so a retried clone re-writes
        one document rather than accruing registrations that each pin a
        snapshot forever.
        """
        payload = {
            "fork": fork_identifier,
            "pinned-snapshot": int(pinned_snapshot_id),
            "created-at-ms": int(time.time() * 1000),
        }
        if author is not None:
            payload["created-by"] = author
        self._forks_collection(upstream_identifier).document(
            self.fork_registry_id(fork_identifier)
        ).set(payload, merge=True)

    def deregister_fork(self, upstream_identifier: str, fork_identifier: str) -> None:
        """Release this fork's pin on `upstream_identifier`.

        Deleting an absent document is not an error in Firestore, which is the
        behaviour wanted: dropping a fork deregisters from every upstream it
        was pinned on, and a registration that was never written (or was
        already cleaned up) must not stop the drop.
        """
        self._forks_collection(upstream_identifier).document(
            self.fork_registry_id(fork_identifier)
        ).delete()

    def list_forks(self, upstream_identifier: str) -> list[dict]:
        """Every fork registered against `upstream_identifier`, as plain dicts.

        A PROTECTED INPUT, in the same sense `list_tags` is one: expiration
        reads these rows to learn which snapshots it may not retire, and
        `drop_dataset` reads them to learn it must refuse. A caller that cannot
        read this must not proceed as though the answer were "none" - see
        `pinned_snapshot_ids`, which turns a failure here into
        `ManifestProtectionError` rather than an empty set.
        """
        rows = []
        for doc in self._forks_collection(upstream_identifier).stream():
            data = doc.to_dict() or {}
            data.setdefault("fork", doc.id.replace(":", "."))
            rows.append(data)
        return sorted(rows, key=lambda row: row.get("fork") or "")

    # ------------------------------------------------------------------
    # Clone and resync (docs/design/FORKS_DESIGN.md S4, S7)
    # ------------------------------------------------------------------

    def _upstream_entries(self, upstream, snapshot_id: int | None):
        """(snapshot, entries) for the upstream snapshot a fork will rest on.

        The entries are taken VERBATIM - statistics, delete-vector columns and
        all. Nothing here recomputes anything: every number in them was
        computed once, by the writer that had the bytes in memory, and reading
        4 GB back to rediscover it is the cost this whole design exists to
        remove.
        """
        # A projection of a relation another catalog owns is not forkable, and
        # it is checked BEFORE the snapshot is asked for: a stub has no
        # snapshots at all - nothing commits to one - so the test below would
        # report it as a dataset with no commits yet, which reads as "come back
        # once you have written something" when the truth is that this dataset
        # can never be cloned. Iceberg and Postgres relations are governed by
        # their own catalogs; there is no manifest of ours to borrow and no way
        # for our fork registry to stop the files moving underneath it.
        #
        # opteryx-core refuses the same statement at BIND time, off the source
        # metastore's `supports_forking` (which is how it also catches a
        # workspace resolved live to a non-native metastore, with no stub
        # document in this catalog at all). This is the backstop for a caller
        # driving the catalog API directly.
        if upstream.metadata.external_catalog:
            raise ForkError(
                f"{upstream.identifier} is projected from an external catalog, so it has "
                "no manifest of ours to borrow and cannot be cloned - copy it with "
                "CREATE TABLE ... AS SELECT instead."
            )

        snapshot = upstream.snapshot(snapshot_id)
        if snapshot is None:
            raise ForkError(
                f"{upstream.identifier} has no snapshot "
                f"{snapshot_id if snapshot_id is not None else '(it has no commits yet)'}."
            )
        if not getattr(snapshot, "manifest_list", None):
            raise ForkError(
                f"Cannot clone {upstream.identifier} at version {snapshot.snapshot_id}: "
                "that snapshot has no manifest. A dataset projected from an external "
                "catalog has no manifest to borrow - copy it with CREATE TABLE AS SELECT."
            )
        return snapshot, upstream._parent_manifest_entries(snapshot)

    def _stored_schema_of(self, identifier: str) -> dict:
        """The STORED column documents of a dataset's current schema.

        Returned in the stored spelling - `{"columns": [{"name", "type", ...}]}` -
        which `create_dataset` accepts directly, so a clone carries its
        upstream's schema across verbatim rather than through a conversion.
        That matters twice over: the round trip through this catalog's
        dependency-free `RelationSchema` is LOSSY in the direction needed here
        (it produces a display `type` string, while `_schema_to_columns` wants a
        core `column_type` object), and a fork's schema is not merely similar to
        its upstream's - it IS its upstream's, and copying the bytes is the only
        way to say that without a translation table in between.

        `load_dataset` does NOT hydrate `metadata.schema` - it resolves the id
        and leaves the object alone - so reading `upstream.metadata.schema`
        after a load gets None. A clone that passed that None created a dataset
        with rows, a manifest, and nothing able to say what its columns were.

        Raises rather than returning None. A fork with no schema is not a
        degraded fork, it is a broken one, and it must not be created.
        """
        workspace, collection, dataset_name = self._split_qualified(self._qualify(identifier))
        catalog = self._catalog_for(workspace)
        doc_ref = catalog._dataset_doc_ref(collection, dataset_name)
        schema_id = (doc_ref.get().to_dict() or {}).get("current-schema-id")
        if not schema_id:
            raise ForkError(
                f"{identifier} has no current schema, so there is nothing to clone its shape from."
            )
        stored = (doc_ref.collection("schemas").document(str(schema_id)).get().to_dict() or {}).get(
            "columns"
        )
        if not stored:
            raise ForkError(f"{identifier}'s schema document {schema_id} is missing or empty.")
        return {"columns": stored}

    def clone_dataset(
        self,
        source_identifier: str,
        target_identifier: str,
        author: str | None = None,
        snapshot_id: int | None = None,
    ):
        """Create `target` as a fork of `source`, moving no bytes.

        The target's first manifest lists the same files the source's manifest
        listed. Nothing is copied, nothing is decoded, and the cost is one
        manifest object and a handful of Firestore writes whether the source is
        3 MB or 3 TB.

        ORDER IS THE SAFETY PROPERTY. The registration on the upstream is
        written BEFORE the target exists, so from the moment the fork's
        manifest names those files, expiration is already refusing to retire
        the snapshot that keeps them. The reverse order has a window in which a
        sweep between the two steps deletes the files the fork is about to
        claim. A registration whose target then fails to be created is
        harmless: it pins a snapshot the upstream was retaining anyway, and the
        integrity sweep reports it.

        Egress is NOT checked here. The catalog executes; the engine decides
        (see `assert_egress_allowed`, called from the binder) - the same split
        every other cross-workspace write in this codebase uses.
        """
        if author is None:
            raise ValueError("author must be provided when cloning a dataset")

        source_fq = self._qualify(source_identifier)
        target_fq = self._qualify(target_identifier)
        if source_fq == target_fq:
            raise ForkError(f"Cannot clone {source_fq} onto itself.")

        collection, dataset_name = self._local_parts(target_identifier)
        if self._dataset_doc_ref(collection, dataset_name).get().exists:
            raise DatasetAlreadyExists(f"Dataset already exists: {target_fq}")

        upstream = self._load_qualified(source_fq, load_history=True)
        if upstream is None:
            raise DatasetNotFound(f"Dataset not found: {source_fq}")
        snapshot, entries = self._upstream_entries(upstream, snapshot_id)

        # 1. Pin, before anything can reference it.
        self.register_fork(source_fq, target_fq, snapshot.snapshot_id, author=author)

        # 2. Create with the upstream's schema. A fork IS the upstream's
        #    content, so it is the upstream's schema too - reading it from the
        #    entries instead would rediscover what the catalog already knows.
        dataset = self.create_dataset(
            f"{collection}.{dataset_name}", self._stored_schema_of(source_fq), author=author
        )

        # 3. Commit the borrowed entries. `truncate_and_add_files` rather than
        #    `add_files` because "the content IS that content" is a rewrite,
        #    not an addition - which is also what makes the standing source
        #    list come out as exactly [upstream] rather than accumulating.
        sequence_number = int(getattr(snapshot, "sequence_number", 0) or 0)
        dataset.truncate_and_add_files(
            entries=entries,
            borrowed_paths=_borrowed_paths(entries),
            author=author,
            commit_message=f"CLONE {source_fq} AT VERSION {snapshot.snapshot_id}",
            read_sources=[(source_fq, snapshot.snapshot_id, "version")],
        )

        # 4. Record the relationship. Last, because it is the only step that
        #    cannot leave anything dangerous behind if it fails - a dataset
        #    holding borrowed entries without a fork block is a dataset whose
        #    upstream is still pinning them.
        now_ms = int(time.time() * 1000)
        dataset.metadata.fork = Fork(
            source=ForkSource(
                dataset=source_fq,
                snapshot_id=int(snapshot.snapshot_id),
                sequence_number=sequence_number,
            ),
            target=ForkTarget(
                sequence_number=dataset.current_sequence_number(),
                last_sync_ms=now_ms,
            ),
            forked_at_ms=now_ms,
            forked_by=author,
        )
        self.save_dataset_metadata(f"{collection}.{dataset_name}", dataset.metadata)

        emit_audit(
            "clone_dataset",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            upstream=source_fq,
            base_snapshot=int(snapshot.snapshot_id),
        )
        return self.load_dataset(f"{collection}.{dataset_name}", load_history=True)

    def clone_collection(
        self,
        source_collection: str,
        target_collection: str,
        author: str | None = None,
    ) -> int:
        """Fork every dataset in `source_collection` into `target_collection`.

        The table-level clone, applied across a collection - which is what makes
        "give me a copy of that sample" one statement rather than one per table.

        REFUSED WHOLESALE IF ANY ONE WOULD BE REFUSED. The membership is read
        and every target name checked for a collision BEFORE the first fork is
        created, because a half-cloned collection is the state nobody can act
        on: re-running collides on what already landed, and the caller cannot
        tell which datasets are theirs. The check is not a transaction - a
        dataset appearing in the source between the check and the copy is
        simply not copied - but it removes the failure that a person would
        actually hit, which is a name that was already taken.

        Views are not cloned. A view is a query over datasets whose names it
        records, and copying one into a collection where those names mean
        something else - or nothing - produces a view that silently reads the
        wrong data. Cloning is about bytes; a view has none.
        """
        if author is None:
            raise ValueError("author must be provided when cloning a collection")

        source_fq = self._qualify_collection(source_collection)
        target_collection_name = self._local_collection(target_collection)

        datasets = sorted(self._foreign_list_datasets(source_fq))
        if not datasets:
            raise ForkError(f"{source_fq} holds no datasets to clone.")

        for name in datasets:
            if self._dataset_doc_ref(target_collection_name, name).get().exists:
                raise DatasetAlreadyExists(
                    f"Cannot clone {source_fq} into {self.workspace}.{target_collection_name}: "
                    f"{self.workspace}.{target_collection_name}.{name} already exists."
                )

        for name in datasets:
            self.clone_dataset(
                f"{source_fq}.{name}",
                f"{target_collection_name}.{name}",
                author=author,
            )
        return len(datasets)

    def _qualify_collection(self, collection: str) -> str:
        """`workspace.collection` for a collection name, inferring this workspace."""
        parts = str(collection).split(".")
        if len(parts) == 2:
            return f"{parts[0]}.{parts[1]}"
        if len(parts) == 1:
            return f"{self.workspace}.{parts[0]}"
        raise ValueError(f"A collection is named <workspace>.<collection> (got {collection})")

    def _local_collection(self, collection: str) -> str:
        """The collection part of a name that must live in THIS workspace."""
        qualified = self._qualify_collection(collection)
        workspace, name = qualified.split(".", 1)
        if workspace != self.workspace:
            raise ValueError(
                f"{collection} belongs to workspace {workspace}, not {self.workspace}; "
                "this catalog handle cannot write it"
            )
        return name

    def _foreign_list_datasets(self, collection_fq: str):
        """Dataset names in any collection in this database, by qualified name."""
        workspace, collection = collection_fq.split(".", 1)
        if workspace == self.workspace:
            return list(self.list_datasets(collection))
        return [
            doc.id
            for doc in self.firestore_client.collection(workspace)
            .document(collection)
            .collection("datasets")
            .stream()
        ]

    def resync_fork(
        self,
        fork_identifier: str,
        author: str | None = None,
        force: bool = False,
    ) -> dict:
        """Make a fork equal its upstream's current content again.

        Refuses when the fork has commits of its own since it was last in sync,
        unless `force` - those commits are what would be superseded, and
        silently dropping someone's edits is not a refresh. `force` discards
        nothing physically: every prior snapshot is still there, so
        `VERSION AS OF PREVIOUS` reads the pre-resync content until the fork's
        own retention retires it, and the fork's own files are then reclaimed
        by the fork's own sweep - which S5.2 permits, because they are its own.

        Refuses when there is nothing to do. A no-op resync that committed
        anyway would put a lie in the history: a snapshot saying the content
        changed, on a day it did not.
        """
        if author is None:
            raise ValueError("author must be provided when resyncing a fork")

        collection, dataset_name = self._local_parts(fork_identifier)
        fork_fq = self._qualify(fork_identifier)
        dataset = self.load_dataset(f"{collection}.{dataset_name}", load_history=True)
        if dataset is None:
            raise DatasetNotFound(f"Dataset not found: {fork_fq}")

        fork = dataset.metadata.fork
        if fork is None:
            raise ForkError(
                f"{fork_fq} is not a fork - it was not created by CLONE, so there is "
                "nothing to resync it to."
            )

        upstream = self._load_qualified(fork.source.dataset, load_history=True)
        if upstream is None:
            raise DatasetNotFound(
                f"Cannot resync {fork_fq}: its upstream {fork.source.dataset} no longer exists."
            )

        state = dataset.fork_state(upstream=upstream)
        if state["revisions_ahead"] and not force:
            raise ForkError(
                f"{fork_fq} has been edited since it was forked (at most "
                f"{state['revisions_ahead']} revision(s) of its own). Resyncing would "
                f"replace its contents with {fork.source.dataset}'s. Re-run with FORCE "
                "to do that - the superseded commits stay readable through time travel "
                "until they expire."
            )
        if not state["revisions_behind"]:
            raise ForkError(f"{fork_fq} is already up to date with {fork.source.dataset}.")

        snapshot, entries = self._upstream_entries(upstream, None)

        # New pin first, old pin released after - the same ordering, and for
        # the same reason, as the clone.
        self.register_fork(fork.source.dataset, fork_fq, snapshot.snapshot_id, author=author)

        dataset.truncate_and_add_files(
            entries=entries,
            borrowed_paths=_borrowed_paths(entries),
            author=author,
            commit_message=(
                f"RESYNC {fork_fq} FROM {fork.source.dataset} AT VERSION {snapshot.snapshot_id}"
            ),
            read_sources=[(fork.source.dataset, snapshot.snapshot_id, "version")],
        )

        now_ms = int(time.time() * 1000)
        dataset.metadata.fork = Fork(
            source=ForkSource(
                dataset=fork.source.dataset,
                snapshot_id=int(snapshot.snapshot_id),
                sequence_number=int(getattr(snapshot, "sequence_number", 0) or 0),
            ),
            target=ForkTarget(
                sequence_number=dataset.current_sequence_number(),
                last_sync_ms=now_ms,
            ),
            forked_at_ms=fork.forked_at_ms,
            forked_by=fork.forked_by,
        )
        # The upstream's schema comes with its content: a resync is "become
        # the upstream again", and a fork left describing columns its manifest
        # no longer has would read as corrupt.
        dataset.metadata.schema = self._stored_schema_of(fork.source.dataset)
        self.save_dataset_metadata(f"{collection}.{dataset_name}", dataset.metadata)

        emit_audit(
            "resync_fork",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            upstream=fork.source.dataset,
            base_snapshot=int(snapshot.snapshot_id),
            forced=bool(force),
        )
        return {
            "fork": fork_fq,
            "upstream": fork.source.dataset,
            "base_snapshot": int(snapshot.snapshot_id),
            "previous_base_snapshot": int(fork.source.snapshot_id),
            "forced": bool(force),
        }

    def detach_fork(self, fork_identifier: str, author: str | None = None) -> dict:
        """Turn a fork into an ordinary dataset by copying what it borrowed.

        THE ONE OPERATION HERE THAT MOVES BYTES, which is why it is its own
        statement and nobody's default. Every borrowed file is copied into this
        dataset's own location (server-side, so the bytes do not travel through
        this process), the manifest is rewritten to name the copies, and the
        fork block and its registrations go.

        It is the escape hatch the drop and rename refusals point at: once
        nothing is borrowed, the upstream owes this dataset nothing and may be
        renamed or dropped.

        Only the CURRENT snapshot's entries are copied. Older snapshots of this
        fork keep naming the upstream's paths, and they must: rewriting history
        would mean copying every file every snapshot ever borrowed, to make
        readable a past this dataset is about to expire anyway. The pin is
        released regardless, so those older snapshots become time-travel reads
        that may stop resolving once the upstream moves on - which is the
        trade DETACH makes, and the reason it is not automatic.
        """
        if author is None:
            raise ValueError("author must be provided when detaching a fork")

        collection, dataset_name = self._local_parts(fork_identifier)
        fork_fq = self._qualify(fork_identifier)
        dataset = self.load_dataset(f"{collection}.{dataset_name}", load_history=True)
        if dataset is None:
            raise DatasetNotFound(f"Dataset not found: {fork_fq}")

        fork = dataset.metadata.fork
        if fork is None:
            raise ForkError(f"{fork_fq} is not a fork; there is nothing to detach.")

        snapshot = dataset.snapshot(None)
        entries = dataset._parent_manifest_entries(snapshot) if snapshot else []
        location = dataset.metadata.location

        copied = 0
        rewritten = []
        for entry in entries:
            row = dict(entry)
            source_path = row.get("file_path")
            if not source_path or is_own_path(location, source_path):
                rewritten.append(row)
                continue
            target_path = f"{location}/data/{source_path.rsplit('/', 1)[-1]}"
            self._copy_object(source_path, target_path)
            row["file_path"] = target_path
            # A borrowed delete vector is borrowed too, and by the same rule.
            sidecar = row.get(DELETE_FILE_PATH_KEY)
            if sidecar and not is_own_path(location, sidecar):
                sidecar_target = f"{location}/deletes/{sidecar.rsplit('/', 1)[-1]}"
                self._copy_object(sidecar, sidecar_target)
                row[DELETE_FILE_PATH_KEY] = sidecar_target
            rewritten.append(row)
            copied += 1

        if copied:
            dataset.truncate_and_add_files(
                entries=rewritten,
                author=author,
                commit_message=f"DETACH {fork_fq} FROM {fork.source.dataset}",
                read_sources=[],
            )

        # The block goes before the pin: a dataset that still says it is a fork
        # while nothing pins its upstream is the dangerous half of this pair.
        dataset.metadata.fork = None
        self.save_dataset_metadata(f"{collection}.{dataset_name}", dataset.metadata)
        self.deregister_fork(fork.source.dataset, fork_fq)

        emit_audit(
            "detach_fork",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            upstream=fork.source.dataset,
            files_copied=copied,
        )
        return {"fork": fork_fq, "upstream": fork.source.dataset, "files_copied": copied}

    # ------------------------------------------------------------------
    # Snapshot tags
    # ------------------------------------------------------------------

    def _tags_collection(self, collection: str, dataset_name: str):
        return self._dataset_doc_ref(collection, dataset_name).collection(TAGS_SUBCOLLECTION)

    @staticmethod
    def normalize_tag_name(name: str) -> str:
        """Validate a tag name and return its canonical (lowercase) spelling.

        Tag names are SQL identifiers, and they are normalized to lowercase on
        the way in: `MyTag` and `mytag` are one tag with one spelling, and
        nothing downstream has to remember which casing was typed. The
        normalized name is also the Firestore document id, so document-id
        uniqueness and tag-name uniqueness are the same constraint rather than
        two that could disagree.
        """
        if not isinstance(name, str) or not name:
            raise ValueError("A tag name is required.")
        if len(name) > MAX_TAG_NAME_LENGTH:
            raise ValueError(
                f"Tag name is {len(name)} characters; the maximum is {MAX_TAG_NAME_LENGTH}."
            )
        if not _TAG_NAME_PATTERN.match(name):
            raise ValueError(
                f"'{name}' is not a valid tag name. A tag name starts with a letter and "
                "contains only letters, digits and underscores - no dots, no hyphens."
            )
        normalized = name.lower()
        if normalized in RETIRED_TAG_NAMES:
            raise ValueError(
                f"'{normalized}' is a retired name and cannot be used for a tag. "
                "The snapshot pointer once spelled `latest` is now `current`; use "
                "that. The old spelling is not accepted as a tag either, because a "
                "tag of that name would make `VERSION AS OF latest` resolve again - "
                "to one frozen snapshot - instead of failing."
            )
        if normalized in RESERVED_TAG_NAMES:
            raise ValueError(
                f"'{normalized}' is a reserved name and cannot be used for a tag. "
                "It names the snapshot the dataset points at now, or the version "
                "behind it, and a tag is immutable - one holding that word would "
                "take it over and then never move again. Reserved: "
                f"{', '.join(sorted(RESERVED_TAG_NAMES))}."
            )
        return normalized

    def create_tag(
        self,
        dataset_identifier: str,
        name: str,
        snapshot_id: int,
        author: str | None = None,
        comment: str | None = None,
    ) -> dict:
        """Bind a name to one snapshot, and pin that snapshot from expiry.

        A tag is immutable and immortal: the binding never changes, and nothing
        ages it out. It holds its snapshot - and every data file that snapshot
        references - alive until someone drops it, and the storage it holds is
        charged. Creating one is therefore an open-ended cost commitment, which
        is why the returned record carries the pinned byte count for the caller
        to report.

        The liveness check and the create are ONE transaction across two
        documents. Expiration retires a snapshot by writing its snapshot
        document; a read-then-write here could create a tag against a snapshot
        being tombstoned in the same instant, which is precisely the dangling
        tag that pinning exists to make impossible.
        """
        if author is None:
            raise ValueError("author must be provided when creating a tag")

        tag_name = self.normalize_tag_name(name)
        collection, dataset_name = self._local_parts(dataset_identifier)
        if not self._dataset_doc_ref(collection, dataset_name).get().exists:
            raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")

        snapshot_id = int(snapshot_id)
        tags_collection = self._tags_collection(collection, dataset_name)
        tag_ref = tags_collection.document(tag_name)
        snapshot_ref = self._snapshots_collection(collection, dataset_name).document(
            str(snapshot_id)
        )
        qualified = f"{collection}.{dataset_name}"

        @firestore.transactional
        def _create(transaction) -> dict:
            # Every read first: a Firestore transaction refuses a read that
            # follows a write in the same transaction.
            snapshot_doc = snapshot_ref.get(transaction=transaction)
            existing = tag_ref.get(transaction=transaction)
            held = sum(1 for _ in tags_collection.stream(transaction=transaction))

            if not snapshot_doc.exists:
                raise SnapshotMissingError(
                    f"No snapshot {snapshot_id} for {qualified} - it may not exist, "
                    "or may have expired."
                )
            if snapshot_is_tombstoned(snapshot_doc.to_dict() or {}):
                raise SnapshotMissingError(
                    f"Snapshot {snapshot_id} of {qualified} has expired and cannot be tagged."
                )
            if existing.exists:
                bound = (existing.to_dict() or {}).get("snapshot-id")
                raise TagAlreadyExists(
                    f"Tag {tag_name} already exists on {qualified} and names snapshot "
                    f"{bound}. Tags are immutable - drop it first to release that "
                    "snapshot, then create it again."
                )
            if held >= MAX_TAGS_PER_DATASET:
                raise TagLimitExceeded(
                    f"{qualified} already holds {held} tags, the maximum is "
                    f"{MAX_TAGS_PER_DATASET}. Each tag pins its snapshot's storage "
                    "indefinitely; drop one that is no longer needed."
                )

            summary = (snapshot_doc.to_dict() or {}).get("summary") or {}
            record = {
                "name": tag_name,
                "snapshot-id": snapshot_id,
                "created-by": author,
                "created-at-ms": int(time.time() * 1000),
                "comment": comment,
            }
            transaction.set(tag_ref, record)
            # The LOGICAL size, because that is what the pin will be CHARGED.
            # Storage billing meters `uncompressed_size_in_bytes` deliberately -
            # a customer is billed for the data they handed over, whatever we
            # manage to compress it to, and the spread is margin (see the
            # "Logical bytes, deliberately" note in xb500.opteryx
            # app/operations/record_storage_billing.py). Reporting the on-disk
            # size here would quote a number ~96% below the invoice, which is
            # the one way this figure could mislead the person taking on the
            # cost. The physical size is carried alongside, never as the answer.
            record["pinned-bytes"] = _as_int(summary.get("total-data-size")) or 0
            record["pinned-bytes-on-disk"] = _as_int(summary.get("total-files-size")) or 0
            return record

        record = _create(self.firestore_client.transaction())

        emit_audit(
            "create_tag",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            tag=tag_name,
            snapshot_id=snapshot_id,
            pinned_bytes=record["pinned-bytes"],
            pinned_bytes_on_disk=record["pinned-bytes-on-disk"],
        )
        return record

    def drop_tag(
        self,
        dataset_identifier: str,
        name: str,
        author: str | None = None,
        missing_ok: bool = False,
    ) -> None:
        """Remove a tag, releasing the snapshot it pinned.

        The snapshot returns to the ordinary retention rules immediately, and
        if it is already past the window it expires on the next run. That is
        the intended consequence, not a side effect: dropping a tag IS how you
        agree to lose the data it was holding.
        """
        if not author:
            raise ValueError("author must be provided when dropping a tag")

        tag_name = self.normalize_tag_name(name)
        collection, dataset_name = self._local_parts(dataset_identifier)
        tag_ref = self._tags_collection(collection, dataset_name).document(tag_name)

        existing = tag_ref.get()
        if not existing.exists:
            if missing_ok:
                return
            raise TagNotFound(f"Tag not found: {tag_name} on {collection}.{dataset_name}")
        snapshot_id = (existing.to_dict() or {}).get("snapshot-id")
        tag_ref.delete()

        emit_audit(
            "drop_tag",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            tag=tag_name,
            snapshot_id=snapshot_id,
        )

    def list_tags(self, dataset_identifier: str) -> list[dict]:
        """Every STORED tag on a dataset, as plain dicts, ordered by name.

        One subcollection read. Expiration reads these rows to know which
        snapshots it may not retire, which makes this a protected input: every
        row here pins its snapshot.

        Stored tags only. The virtual `current` and `previous` pin nothing and
        are not returned - see `virtual_tags`. A display listing (what
        `SHOW SNAPSHOTS` groups by `snapshot-id`) wants both, and gets them from
        `list_tags_for_display`.
        """
        collection, dataset_name = self._local_parts(dataset_identifier)
        tags = []
        for doc in self._tags_collection(collection, dataset_name).stream():
            data = doc.to_dict() or {}
            data.setdefault("name", doc.id)
            tags.append(data)
        return sorted(tags, key=lambda tag: tag["name"])

    # ------------------------------------------------------------------
    # Maintenance lease (catalog/maintenance_lease.py)
    # ------------------------------------------------------------------

    def _lease_ref(self, collection: str, dataset_name: str):
        return (
            self._dataset_doc_ref(collection, dataset_name)
            .collection(MAINTENANCE_SUBCOLLECTION)
            .document(LEASE_DOCUMENT)
        )

    def _auto_compaction_ref(self, collection: str, dataset_name: str):
        from .auto_compaction import STATE_DOCUMENT

        return (
            self._dataset_doc_ref(collection, dataset_name)
            .collection(MAINTENANCE_SUBCOLLECTION)
            .document(STATE_DOCUMENT)
        )

    def claim_auto_compaction(self, dataset_identifier: str, small: int, threshold: int):
        """Atomically decide whether this commit may ask for a compaction, and if so
        record the request (`auto_compaction.decide`).

        Read, decide and stamp are ONE transaction, the `claim_trigger_fire` pattern:
        a burst of commits that all cross the threshold resolves to one request.

        When the record ends in a request, the dataset's compaction snapshots are read
        first (`auto_compaction.compaction_from_history`): a compaction that left no record is
        taken from the history and written back as one, so it is counted from whether or
        not this commit asks. That read is outside the transaction - snapshots are only
        ever added, and the transaction re-checks that it is still newer than the record.
        Returns the `Decision`; otherwise nothing is written unless it is granted.
        """
        from .auto_compaction import compaction_from_history
        from .auto_compaction import decide
        from .auto_compaction import needs_history

        collection, dataset_name = self._local_parts(dataset_identifier)
        ref = self._auto_compaction_ref(collection, dataset_name)

        found = None
        current = ref.get()
        since = needs_history((current.to_dict() or {}) if current.exists else {})
        if since is not None:
            found = compaction_from_history(
                self._compaction_snapshot_docs(collection, dataset_name), since
            )

        @firestore.transactional
        def _claim(transaction):
            current = ref.get(transaction=transaction)
            state = (current.to_dict() or {}) if current.exists else {}
            if found is not None and int(found["compacted-at-ms"]) > int(
                state.get("compacted-at-ms") or 0
            ):
                state = {**state, **found}
                transaction.set(ref, dict(found), merge=True)
            now_ms = int(time.time() * 1000)
            decision = decide(state, small, threshold, now_ms)
            if decision.granted:
                transaction.set(
                    ref,
                    {"claimed-at-ms": now_ms, "small-files-at-claim": int(small)},
                    merge=True,
                )
            return decision

        return _claim(self.firestore_client.transaction())

    def _compaction_snapshot_docs(self, collection: str, dataset_name: str) -> list:
        """The dataset's `compact` snapshot documents, with only what
        `compaction_from_history` reads. Equality on one field, so the single-field index
        serves it; filtering by time as well would need a composite index, and a
        dataset holds only the compactions its retention keeps."""
        from google.cloud.firestore_v1 import FieldFilter

        from .auto_compaction import COMPACT_OPERATION

        query = (
            self._snapshots_collection(collection, dataset_name)
            # Backquoted: a field path with a hyphen must be, or Firestore refuses it.
            .where(filter=FieldFilter("`operation-type`", "==", COMPACT_OPERATION))
            .select(["`timestamp-ms`", "summary"])
        )
        return [doc.to_dict() or {} for doc in query.stream()]

    def record_compaction(self, dataset_identifier: str, small_after: int) -> None:
        """Note what a compaction left behind, so the next request is counted from it
        (`auto_compaction`). Called by every compaction commit, scheduled or not."""
        collection, dataset_name = self._local_parts(dataset_identifier)
        self._auto_compaction_ref(collection, dataset_name).set(
            {
                "compacted-at-ms": int(time.time() * 1000),
                "small-files-after-compaction": int(small_after),
            },
            merge=True,
        )

    def claim_maintenance_lease(
        self, dataset_identifier: str, *, holder: str, operation: str, ttl_seconds: int
    ) -> MaintenanceLease:
        """Claim the dataset's maintenance lease, or refuse loudly.

        Read, check free-or-expired and set are ONE transaction, so of two concurrent
        claims exactly one is granted. A refusal (MaintenanceLeaseHeld) names the holder;
        nothing is queued. An expired lease is claimable: its holder crashed or overran,
        and its uncommitted files are orphans for deep clean."""
        validate_lease_request(holder, operation, ttl_seconds)
        collection, dataset_name = self._local_parts(dataset_identifier)
        dataset_ref = self._dataset_doc_ref(collection, dataset_name)
        lease_ref = self._lease_ref(collection, dataset_name)
        qualified = f"{collection}.{dataset_name}"

        @firestore.transactional
        def _claim(transaction) -> MaintenanceLease:
            dataset_doc = dataset_ref.get(transaction=transaction)
            current = lease_ref.get(transaction=transaction)
            if not dataset_doc.exists:
                raise DatasetNotFound(f"Dataset not found: {qualified}")
            now_ms = int(time.time() * 1000)
            if current.exists:
                held = current.to_dict() or {}
                if int(held.get("expires-at-ms") or 0) > now_ms:
                    raise MaintenanceLeaseHeld(
                        f"{qualified} is held for maintenance: {describe_holder(held)}. "
                        f"Compaction and index builds never run at the same time on a table; "
                        f"this {operation} was not started."
                    )
            lease = MaintenanceLease(
                dataset=qualified,
                claim_id=uuid.uuid4().hex,
                holder=holder,
                operation=operation,
                claimed_at_ms=now_ms,
                expires_at_ms=now_ms + ttl_seconds * 1000,
            )
            transaction.set(lease_ref, lease.to_document())
            return lease

        return _claim(self.firestore_client.transaction())

    def renew_maintenance_lease(
        self, lease: MaintenanceLease, *, ttl_seconds: int
    ) -> MaintenanceLease:
        """Extend a held lease. MaintenanceLeaseLost if this claim no longer holds it -
        the holder must stop: someone else may now be compacting or building."""
        validate_lease_request(lease.holder, lease.operation, ttl_seconds)
        collection, dataset_name = self._local_parts(lease.dataset)
        lease_ref = self._lease_ref(collection, dataset_name)

        @firestore.transactional
        def _renew(transaction) -> MaintenanceLease:
            current = lease_ref.get(transaction=transaction)
            held = (current.to_dict() or {}) if current.exists else {}
            now_ms = int(time.time() * 1000)
            if (
                held.get("claim-id") != lease.claim_id
                or int(held.get("expires-at-ms") or 0) <= now_ms
            ):
                raise MaintenanceLeaseLost(
                    f"The {lease.operation} lease on {lease.dataset} claimed by {lease.holder} "
                    f"at {lease.claimed_at_ms} is no longer held"
                    + (f"; it is now held for {describe_holder(held)}" if held else "")
                    + ". Stop: anything not yet committed is an orphan for deep clean."
                )
            renewed = MaintenanceLease(
                dataset=lease.dataset,
                claim_id=lease.claim_id,
                holder=lease.holder,
                operation=lease.operation,
                claimed_at_ms=lease.claimed_at_ms,
                expires_at_ms=now_ms + ttl_seconds * 1000,
            )
            transaction.set(lease_ref, renewed.to_document())
            return renewed

        return _renew(self.firestore_client.transaction())

    def release_maintenance_lease(self, lease: MaintenanceLease) -> bool:
        """Release a lease after its holder's commit. Only THIS claim is ever removed: a
        release that runs after the lease expired and was claimed again leaves the new
        claim alone and returns False, so the caller can report that it overran."""
        collection, dataset_name = self._local_parts(lease.dataset)
        lease_ref = self._lease_ref(collection, dataset_name)

        @firestore.transactional
        def _release(transaction) -> bool:
            current = lease_ref.get(transaction=transaction)
            if not current.exists or (current.to_dict() or {}).get("claim-id") != lease.claim_id:
                return False
            transaction.delete(lease_ref)
            return True

        return _release(self.firestore_client.transaction())

    def virtual_tags(
        self, dataset_identifier: str, dataset: SimpleDataset | None = None
    ) -> list[dict]:
        """`current` and `previous` as tag-shaped rows, for display beside real tags.

        These are computed on every call, never stored. That is the whole point:
        a stored tag is immutable and pins its snapshot from expiry, and both of
        these words must instead MOVE as the dataset moves. Writing them down
        would freeze them at the moment of writing and pin two snapshots nobody
        asked to keep.

        `previous` is the previous VERSION OF THE DATA, not the previous
        snapshot. Compaction and statistics refresh write a new snapshot without
        changing a single row, so the snapshot immediately behind the head is
        very often the same data the unqualified read already returns - the
        worst possible answer, because it looks like a successful time-travel
        read. `SimpleDataset.previous_user_snapshot` does the skipping, and the
        reasoning lives there.

        A row is emitted only when the word resolves to a snapshot that exists.
        `previous` is absent for a dataset with one version, and absent when the
        version behind the current one has expired: there is no row in the
        listing to attach it to either way, and inventing one would name a
        snapshot the caller cannot read.

        Deliberately NOT part of `list_tags`. That method is a protected input to
        expiration - it decides what may not be deleted - and a virtual tag is
        not a pin. Keeping them in separate methods means the retention path
        cannot pick one up by accident.
        """
        if dataset is None:
            dataset = self.load_dataset(dataset_identifier)

        rows: list[dict] = []

        head = dataset.metadata.current_snapshot()
        if head is not None and head.snapshot_id is not None:
            rows.append(
                _virtual_tag_row(
                    "current",
                    head.snapshot_id,
                    "The snapshot every unqualified read of this dataset sees.",
                )
            )

        try:
            previous = dataset.previous_user_snapshot()
        except (SnapshotMissingError, SnapshotAncestryTooDeep) as exc:
            # Neither is fatal to a listing. The first means the previous
            # version has expired, the second that the walk gave up; in both
            # cases there is no snapshot in this listing to label, so the row
            # is omitted rather than the whole listing failing.
            logger.debug("No `previous` virtual tag for %s (%s)", dataset_identifier, exc)
            previous = None

        if previous is not None and previous.snapshot_id is not None:
            rows.append(
                _virtual_tag_row(
                    "previous",
                    previous.snapshot_id,
                    "The version of the data before the current one. Compaction and "
                    "statistics refresh are skipped - they rewrite files without "
                    "changing rows.",
                )
            )

        return rows

    def list_tags_for_display(
        self, dataset_identifier: str, dataset: SimpleDataset | None = None
    ) -> list[dict]:
        """Every tag on a dataset as a viewer should see it: virtual, then real.

        What `SHOW SNAPSHOTS` groups by `snapshot-id`. Virtual tags lead because
        they are the two rows a reader is looking for - where the dataset is now
        and what it was before - and real tags follow by name, as `list_tags`
        orders them.

        Nothing here may be passed to expiration: `virtual` rows are not pins.
        Use `list_tags` for that.
        """
        return self.virtual_tags(dataset_identifier, dataset=dataset) + self.list_tags(
            dataset_identifier
        )

    def resolve_tag(self, dataset_identifier: str, name: str) -> int:
        """The snapshot id a tag names.

        One document get by id - the read path pays this only when a statement
        actually names a tag.

        A tag that resolves to nothing is not a normal outcome to degrade
        through: pinning means the snapshot cannot have expired underneath it,
        so an unresolvable tag is a broken pin and says so.
        """
        tag_name = self.normalize_tag_name(name)
        collection, dataset_name = self._local_parts(dataset_identifier)
        doc = self._tags_collection(collection, dataset_name).document(tag_name).get()
        if not doc.exists:
            raise TagNotFound(f"Tag not found: {tag_name} on {collection}.{dataset_name}")
        snapshot_id = (doc.to_dict() or {}).get("snapshot-id")
        if snapshot_id is None:
            raise SnapshotMissingError(
                f"Tag {tag_name} on {collection}.{dataset_name} names no snapshot."
            )
        return int(snapshot_id)

    # ------------------------------------------------------------------
    # Rollback
    # ------------------------------------------------------------------

    def rollback_dataset(
        self,
        dataset_identifier: str,
        snapshot_id: int,
        author: str | None = None,
    ) -> dict:
        """Move the head to an existing snapshot - what a rollback is.

        Every unqualified read of a dataset sees the snapshot the head points
        at, so pointing it at an older one restores that version of the data for
        everybody, at once, without moving a single byte.

        Nothing is deleted and nothing is rewritten. The snapshots this moves
        OFF stay live: they keep their documents, their manifests and their data
        files, they still appear in `SHOW SNAPSHOTS`, and they can still be read
        by id - so a rollback is itself reversible, by rolling forward to the id
        it moved off. That id is in the returned record, because it is the only
        thing the caller needs to undo this and nothing else records it.

        What it does NOT do is protect those snapshots. Ordinary retention still
        applies to them, and once they age out they expire like any other
        snapshot - after which the rollback can no longer be undone. A rollback
        somebody may want to reverse later should be preceded by a tag, which is
        the mechanism that pins a snapshot indefinitely.

        The head moves with the schema pointer, not on its own: a dataset whose
        data is at yesterday's snapshot but which still advertises today's
        schema describes columns its files do not have, and the next append
        would be built against that schema.

        The check and the move are ONE transaction, conditional on the head
        still being where it was read. A rollback that raced a commit would
        otherwise discard that commit silently, which is exactly the failure
        `SnapshotRaceError` exists to prevent on the write path.
        """
        if not author:
            raise ValueError("author must be provided when rolling back a dataset")

        collection, dataset_name = self._local_parts(dataset_identifier)
        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        snapshot_ref = self._snapshots_collection(collection, dataset_name).document(
            str(int(snapshot_id))
        )
        qualified = f"{collection}.{dataset_name}"
        snapshot_id = int(snapshot_id)

        from .catalog.provenance import recompute_sources

        snapshots_coll = self._snapshots_collection(collection, dataset_name)

        def _fetch_snapshot_document(sid: int) -> dict | None:
            doc = snapshots_coll.document(str(sid)).get()
            return (doc.to_dict() or {}) if doc.exists else None

        sources, sources_complete = recompute_sources(
            snapshot_id, _fetch_snapshot_document, qualified, self.workspace
        )

        @firestore.transactional
        def _rollback(transaction) -> dict:
            # Reads before writes - Firestore refuses the other order.
            doc = doc_ref.get(transaction=transaction)
            snapshot_doc = snapshot_ref.get(transaction=transaction)

            if not doc.exists:
                raise DatasetNotFound(f"Dataset not found: {qualified}")
            data = doc.to_dict() or {}

            # The same per-asset guard `drop_dataset` honours: a locked dataset
            # is one two people agreed not to change, and replacing every row in
            # it is a change.
            if data.get("locked-by") is not None:
                raise DatasetLocked(f"Dataset is locked: {qualified}")

            if not snapshot_doc.exists:
                raise SnapshotMissingError(
                    f"No snapshot {snapshot_id} for {qualified} - it may not exist, "
                    "or may have expired."
                )
            snapshot_data = snapshot_doc.to_dict() or {}
            if snapshot_is_tombstoned(snapshot_data):
                raise SnapshotMissingError(
                    f"Snapshot {snapshot_id} of {qualified} has expired; there is no "
                    "longer a guarantee its data files exist, so it cannot be made "
                    "the current snapshot."
                )
            if not snapshot_data.get("manifest"):
                # A snapshot with no manifest cannot be scanned. Pointing the
                # head at one would present the dataset as empty rather than
                # rolled back.
                raise SnapshotMissingError(
                    f"Snapshot {snapshot_id} of {qualified} has no manifest and cannot "
                    "be read; it cannot be made the current snapshot."
                )

            previous_head = data.get("current-snapshot-id")
            if previous_head == snapshot_id:
                # Already there. Not an error - a rollback that has to be
                # retried should be safe to retry - but reported honestly so
                # the caller does not tell someone data moved when it did not.
                return {
                    "dataset": qualified,
                    "snapshot-id": snapshot_id,
                    "previous-snapshot-id": previous_head,
                    "moved": False,
                }

            update = {
                # The head pointer - see DatasetMetadata.current_snapshot_id.
                "current-snapshot-id": snapshot_id,
                # The standing source list describes the CURRENT content, and
                # the content is about to be a different snapshot's. Recomputed
                # from the receipts behind the new head (PROVENANCE_DESIGN.md
                # S4.3). Read before the transaction: the chain behind a
                # snapshot is immutable, so a concurrent commit cannot change
                # this answer, and Firestore refuses reads after writes anyway.
                "sources": sources,
                "sources-complete": sources_complete,
            }
            schema_id = snapshot_data.get("schema-id")
            if schema_id is not None:
                update["current-schema-id"] = schema_id
            transaction.update(doc_ref, update)

            return {
                "dataset": qualified,
                "snapshot-id": snapshot_id,
                "previous-snapshot-id": previous_head,
                "moved": True,
            }

        record = _rollback(self.firestore_client.transaction())

        # The id-keyed snapshot cache is safe across this (snapshot documents
        # are write-once), but a dataset object already held by this process has
        # the OLD pointer in memory, and nothing here can reach it.
        emit_audit(
            "rollback_dataset",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            snapshot_id=snapshot_id,
            previous_snapshot_id=record["previous-snapshot-id"],
            moved=record["moved"],
        )
        return record

    # ------------------------------------------------------------------
    # Materialized views
    # ------------------------------------------------------------------

    @staticmethod
    def _mv_trigger_name(qualified_target: str) -> str:
        """The auto-generated name of an MV's refresh trigger on a source.

        The readable part is the target's collection and dataset - the name
        appears in `information_schema.triggers` and in `DROP TRIGGER <name> ON
        <table>`, which people type. The digest is what makes it unique: the
        readable part alone collides ('mart' + 'a__b' against 'mart__a' + 'b',
        and dataset names may contain dots), and a collision would silently
        hand one view's trigger document to another.
        """
        _, collection, dataset_name = OpteryxCatalog._split_qualified(qualified_target)
        digest = hashlib.sha256(qualified_target.encode("utf-8")).hexdigest()[:8]
        return f"refresh__{collection}__{dataset_name}__{digest}"

    def _assert_no_materialized_view_cycle(self, identifier: str, source_tables: list[str]) -> None:
        """Reject a source graph that reaches back to the MV being registered.

        A view may read another view, so the walk is the only thing standing
        between a chain and a loop: it follows `source-tables` transitively
        through every source that is itself a materialized view, and refuses
        the registration if it arrives back at `identifier`.

        This is the early refusal, before the registration writes anything.
        The enforcing check is `_assert_no_trigger_cycle`, on the graph that
        actually fires; the two agree for any view registered through here,
        because this method reconciles one trigger per source. Keeping this one
        means a cyclic registration is rejected with nothing half-written,
        rather than partway through creating its triggers.
        """
        stack = list(source_tables)
        seen = set()
        while stack:
            current = stack.pop()
            if current == identifier:
                raise MaterializedViewError(
                    f"materialized view source cycle: {identifier} would (transitively) "
                    "depend on itself"
                )
            if current in seen:
                continue
            seen.add(current)
            if self._source_workspace(current) != self.workspace:
                # Another workspace's dataset - unreadable from this handle, so
                # the walk cannot continue through it. It also cannot close a
                # cycle back to this view without a foreign MV reading us, which
                # the same check on that side would refuse.
                continue
            coll, name = self._local_parts(current)
            doc = self._table_record_ref(coll, name).get()
            if not doc.exists:
                continue
            data = doc.to_dict() or {}
            if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
                stack.extend(self._qualify(s) for s in data.get("source-tables") or [])

    def create_materialized_view(
        self,
        identifier: str,
        sql: str,
        source_tables: list[str],
        author: str | None = None,
        update_if_exists: bool = False,
    ) -> None:
        """Register an existing dataset as a materialized view.

        The backing table is created by the engine's CTAS write path before
        this is called - this registers what makes it an MV: the defining SQL
        (versioned in the dataset's `statement` subcollection, exactly as views
        version theirs), the source list, and one refresh trigger on each
        source dataset. Re-registration (`update_if_exists`, the CoRTAS path)
        writes a new statement version and reconciles triggers against the new
        source list.

        A source may itself be a materialized view: chains are allowed, and the
        chain refreshes a hop at a time as each view's refresh commit fires the
        triggers below it. What is not allowed is a loop - see
        `_assert_no_materialized_view_cycle`. A source in a workspace that
        restricts egress is refused with `EgressRestricted`, at refresh time as
        well as here.

        The view carries NO identity of its own. A refresh runs as the
        `runs-as` of the TRIGGER that fired it, exactly as a task runs as its
        trigger's: the identity belongs to what starts the work, and a person
        running REFRESH runs it as themselves. Each refresh trigger landed here
        is pinned to the author under the same platform-identity gate a task
        trigger gets, and a trigger that already exists keeps the `runs-as` it
        has - so a re-registration pins only the triggers it creates (a newly
        read source) to the editor, and editing a view never transfers the
        identity behind the sources it already had. Moving all of them at once
        is `set_materialized_view_owner`. The confused-deputy risk that leaves
        is closed on the caller side: the engine re-runs the full creation
        authorization against whoever is editing, so an editor can never
        repoint a view at sources they could not read themselves.

        Args:
            identifier: the (existing) backing table, 'collection.dataset' or
                fully qualified. Stored and returned fully qualified.
            sql: the defining SELECT, as executable text.
            source_tables: every catalog table the SELECT reads - triggers land
                on each. Accepted in either form, stored fully qualified.
            author: the identity registering the MV. Recorded as the
                statement's author, and becomes `runs-as` on every refresh
                trigger this call CREATES; a trigger that already exists keeps
                its own.
            update_if_exists: allow re-registration of an existing MV.
        """
        if author is None:
            raise ValueError("author must be provided when creating a materialized view")
        # The author becomes `runs-as` on every refresh trigger created below,
        # and `create_trigger` refuses a platform identity on the same terms it
        # refuses one for a task. Asked here as well so the refusal lands before
        # the statement version and the source list are written, rather than
        # partway through the triggers.
        _assert_can_own(
            author,
            f"the refresh triggers of materialized view {identifier}",
            workspace=self.workspace,
        )

        identifier = self._qualify(identifier)
        collection, dataset_name = self._local_parts(identifier)
        doc_ref = self._table_record_ref(collection, dataset_name)
        if not self._table_record_exists(collection, dataset_name):
            raise DatasetNotFound(
                f"Materialized view backing table not found: {identifier} "
                "(the CTAS creates it before registration)"
            )
        doc = doc_ref.get()
        data = doc.to_dict() or {}
        already_mv = data.get("dataset-type") == MATERIALIZED_VIEW_TYPE
        if already_mv and not update_if_exists:
            raise MaterializedViewError(f"Materialized view already exists: {identifier}")

        # Normalize, dedupe (order-preserving), and validate sources.
        relative_sources: list[str] = []
        for table in source_tables:
            relative = self._qualify(table)
            if relative == identifier:
                raise MaterializedViewError(f"materialized view cannot read itself: {identifier}")
            if relative not in relative_sources:
                relative_sources.append(relative)
        if not relative_sources:
            raise MaterializedViewError(
                "a materialized view needs at least one catalog-resident source table "
                "- nothing could ever fire its refresh"
            )
        # Egress before existence: a source in an egress-locked workspace must
        # be told it was refused, not that it was not found. (Nothing outside
        # this workspace resolves as a source today, so in practice the
        # not-found arm is the one a cross-workspace source reaches - see
        # `enforce_materialized_view_egress`.)
        self.enforce_materialized_view_egress(identifier, relative_sources, "create")
        for relative in relative_sources:
            src_coll, src_name = self._local_parts(relative)
            if not self._table_record_exists(src_coll, src_name):
                raise DatasetNotFound(f"Source dataset not found: {relative}")
        self._assert_no_materialized_view_cycle(identifier, relative_sources)

        # Statement version, following the view convention exactly.
        now_ms = int(time.time() * 1000)
        current_statement_id = data.get("statement-id")
        sequence_number = 1
        if current_statement_id:
            stmt_doc = doc_ref.collection("statement").document(str(current_statement_id)).get()
            if stmt_doc.exists:
                sequence_number = (stmt_doc.to_dict() or {}).get("sequence-number", 0) + 1
        # The statement id is the millisecond it was written, so two
        # redefinitions inside one millisecond would collide on the document id
        # and the earlier statement would be overwritten - losing a version the
        # sequence number still claims is there. Step forward to the first free
        # id instead.
        statements = doc_ref.collection("statement")
        statement_id = str(now_ms)
        while statements.document(statement_id).get().exists:
            now_ms += 1
            statement_id = str(now_ms)
        statements.document(statement_id).set(
            {
                "sql": sql,
                "timestamp-ms": now_ms,
                "author": author,
                "sequence-number": sequence_number,
            }
        )

        doc_ref.update(
            {
                "dataset-type": MATERIALIZED_VIEW_TYPE,
                "statement-id": statement_id,
                "source-tables": relative_sources,
                # No `runs-as`: the view has no identity, its refresh triggers
                # do. A legacy value already on the document is left alone here
                # (`update` does not touch it) for the backfill -
                # `scripts/backfill_refresh_trigger_identity.py` - to move onto
                # the triggers and retire.
                "last-refreshed-at-ms": data.get("last-refreshed-at-ms"),
                "last-refresh-status": data.get("last-refresh-status"),
                "last-refresh-execution-id": data.get("last-refresh-execution-id"),
            }
        )

        # Reconcile triggers: one per current source, none on former sources.
        # A trigger `create_trigger` makes here is pinned to the author; one
        # that already exists keeps its own `runs-as`.
        trigger_name = self._mv_trigger_name(identifier)
        previous_sources = [self._qualify(s) for s in data.get("source-tables") or []]
        for removed in (s for s in previous_sources if s not in relative_sources):
            self.drop_trigger(removed, trigger_name, author=author, missing_ok=True)

        # TRANSITIONAL. A view registered before its identity moved onto its
        # triggers still carries `runs-as` on its own document, and its
        # triggers may carry none. A trigger this re-registration creates or
        # first pins would otherwise be pinned to the EDITOR - the silent
        # transfer the pin exists to prevent - so such a trigger inherits the
        # view's legacy value instead. Written directly rather than through
        # `set_trigger_owner`: the value is already pinned and already firing,
        # and re-judging it here would turn an edit into a refusal. Retired
        # along with the field by `scripts/backfill_refresh_trigger_identity.py`.
        legacy_owner = data.get("runs-as") if already_mv else None
        for source in relative_sources:
            src_coll, src_name = self._local_parts(source)
            trigger_ref = self._triggers_collection(src_coll, src_name).document(trigger_name)
            held = None
            if legacy_owner:
                held = (trigger_ref.get().to_dict() or {}).get("runs-as")
            self.create_trigger(
                source,
                trigger_name,
                target_view=identifier,
                statement_id=statement_id,
                author=author,
            )
            if legacy_owner and not held and legacy_owner != author:
                trigger_ref.update({"runs-as": legacy_owner})

        emit_audit(
            "update_materialized_view" if already_mv else "create_materialized_view",
            resource_type=ResourceType.MATERIALIZED_VIEW,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            statement_id=statement_id,
            source_tables=relative_sources,
        )

    def get_materialized_view(self, identifier: str) -> dict:
        """The MV's registration record: defining SQL, sources, refresh state.

        `identifier` is the qualified name, so callers stop rebuilding it from
        the decomposed parts. There is no `runs-as`: a view has no identity of
        its own, and the identity a refresh executes as is on each refresh
        trigger (`list_triggers` on a source). `last-updated-by`/
        `last-updated-at-ms` are the author and time of the current statement
        version - who last changed the definition.
        """
        identifier = self._qualify(identifier)
        collection, dataset_name = self._local_parts(identifier)
        doc_ref = self._table_record_ref(collection, dataset_name)
        doc = doc_ref.get()
        if not doc.exists:
            raise DatasetNotFound(f"Dataset not found: {identifier}")
        data = doc.to_dict() or {}
        if data.get("dataset-type") != MATERIALIZED_VIEW_TYPE:
            raise MaterializedViewError(f"Not a materialized view: {identifier}")

        statement_id = data.get("statement-id")
        sql = None
        last_updated_by = None
        last_updated_at_ms = None
        if statement_id:
            # One read, three fields - the author and timestamp were already
            # being fetched alongside the SQL and thrown away.
            statement = (
                doc_ref.collection("statement").document(str(statement_id)).get().to_dict() or {}
            )
            sql = statement.get("sql")
            last_updated_by = statement.get("author")
            last_updated_at_ms = statement.get("timestamp-ms")

        return {
            "identifier": identifier,
            "name": dataset_name,
            "collection": collection,
            "workspace": self.workspace,
            "sql": sql,
            "statement-id": statement_id,
            "source-tables": data.get("source-tables") or [],
            "suspended-at-ms": data.get("suspended-at-ms"),
            "suspended-by": data.get("suspended-by"),
            "last-updated-by": last_updated_by,
            "last-updated-at-ms": last_updated_at_ms,
            "last-refreshed-at-ms": data.get("last-refreshed-at-ms"),
            "last-refresh-status": data.get("last-refresh-status"),
            "last-refresh-execution-id": data.get("last-refresh-execution-id"),
            "last-read-at-ms": data.get("last-read-at-ms"),
            "last-refresh-skipped-at-ms": data.get("last-refresh-skipped-at-ms"),
        }

    def mark_materialized_view_read(self, identifier: str) -> None:
        """Stamp that somebody read this view - the signal read-gated refresh runs on.

        Written by jobs.opteryx when a submitted statement reads the view. The
        caller debounces: only the FIRST read after a refresh changes the
        gate's answer ("was this view read since it was last refreshed?"), so
        this is written at most once per view per refresh cycle - not per query.

        A targeted `update()`, never `set()`: the MV record carries fields this
        stamp must not destroy.
        """
        collection, dataset_name = self._local_parts(identifier)
        self._table_record_ref(collection, dataset_name).update(
            {"last-read-at-ms": int(time.time() * 1000)}
        )

    def mark_materialized_view_refresh_skipped(self, identifier: str) -> None:
        """Stamp that a refresh was declined because nobody had read the view.

        Written by jobs.opteryx when the read gate skips a refresh. The stamp is
        what lets the NEXT reader trigger a catch-up: a view whose skip stamp is
        newer than its refresh stamp is stale-by-choice, and the read path turns
        that into a refresh submission. Without it, a skipped view being read
        again would stay stale until its sources happened to commit.

        Deliberately not a status on `last-refresh-status`: nothing was
        attempted, and overwriting the last real refresh outcome with "skipped"
        would erase the answer to "did the last refresh WORK".
        """
        collection, dataset_name = self._local_parts(identifier)
        self._table_record_ref(collection, dataset_name).update(
            {"last-refresh-skipped-at-ms": int(time.time() * 1000)}
        )

    def set_materialized_view_suspended(
        self, identifier: str, suspended: bool, author: str | None = None
    ) -> None:
        """Suspend or resume a materialized view's automatic refresh.

        Suspending leaves the triggers in place and the view queryable; it simply
        stops each firing from becoming a refresh. That is the difference from
        dropping the triggers, which was previously the only way to stop a view
        refreshing: a dropped trigger is indistinguishable from one that was
        never created or that something broke, so "deliberately off" and "quietly
        broken" looked identical. A suspended view says which it is, since when,
        and by whom.

        The state lives on the VIEW, not on its triggers. A view with four
        sources has four triggers, and pausing three of them would not pause the
        view - it would refresh from a subset of its sources and produce
        silently partial data. One flag cannot be partially applied.

        `last-refresh-status` is deliberately left alone: it records the last
        real refresh outcome, which is still the truth. Suspension is a
        separate fact and readers should show both.
        """
        if not author:
            raise ValueError("author must be provided when suspending a materialized view")

        identifier = self._qualify(identifier)
        collection, dataset_name = self._local_parts(identifier)
        doc_ref = self._table_record_ref(collection, dataset_name)
        doc = doc_ref.get()
        if not doc.exists:
            raise DatasetNotFound(f"Dataset not found: {identifier}")
        data = doc.to_dict() or {}
        if data.get("dataset-type") != MATERIALIZED_VIEW_TYPE:
            raise MaterializedViewError(f"Not a materialized view: {identifier}")

        doc_ref.update(
            {
                "suspended-at-ms": int(time.time() * 1000) if suspended else None,
                "suspended-by": author if suspended else None,
            }
        )

        emit_audit(
            "suspend_materialized_view" if suspended else "resume_materialized_view",
            resource_type=ResourceType.MATERIALIZED_VIEW,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
        )

    def set_materialized_view_owner(
        self, identifier: str, new_owner: str, author: str | None = None
    ) -> None:
        """Repoint the `runs-as` of EVERY refresh trigger of a view, at once.

        A convenience over `set_trigger_owner`, which moves one trigger. A view
        with N sources has N refresh triggers, and if they ran as N identities
        the view would refresh with whichever one's source was written to last
        - whose grants and whose bill, decided by commit order. This writes all
        of them in ONE Firestore batch, so the view's triggers agree before and
        after and at no moment in between. `set_trigger_owner` on a single
        refresh trigger stays available; a deliberate per-trigger split is then
        visible in `information_schema.triggers` as exactly that.

        Deliberately narrow otherwise: no statement version is written and no
        trigger is created or dropped, because the definition has not changed -
        only whose authority refreshes it.

        The triggers are found by TARGET rather than by name, the way the
        integrity audit finds them: the generated name has changed shape
        before, and a view whose triggers predate the digest suffix is still
        one view. A view with no refresh trigger on any source has nothing to
        repoint and is refused - re-register it with CREATE OR REPLACE first.

        The caller-side permission model gates this on WORKSPACE owner rather
        than on the view. At creation a trigger's `runs-as` is necessarily an
        identity that held every grant the statement needed, because it was
        the identity that ran it; this method breaks that invariant by letting
        a view be pointed at someone else's authority, and nothing here can
        check another principal's grants. A workspace owner can already grant
        themselves anything, so requiring that tier escalates nothing.
        """
        if not author:
            raise ValueError("author must be provided when changing a materialized view owner")
        if not new_owner:
            raise ValueError("new_owner must be provided")
        # Refused here as well as in the binder, for the reason set out on
        # `set_trigger_owner` and on the same terms - this is N of those.
        _assert_can_own(
            new_owner,
            f"the refresh triggers of materialized view {identifier}",
            workspace=self.workspace,
        )

        identifier = self._qualify(identifier)
        collection, dataset_name = self._local_parts(identifier)
        doc_ref = self._table_record_ref(collection, dataset_name)
        doc = doc_ref.get()
        if not doc.exists:
            raise DatasetNotFound(f"Dataset not found: {identifier}")
        data = doc.to_dict() or {}
        if data.get("dataset-type") != MATERIALIZED_VIEW_TYPE:
            raise MaterializedViewError(f"Not a materialized view: {identifier}")

        repointed: list[dict] = []
        batch = self.firestore_client.batch()
        for source in data.get("source-tables") or []:
            source = self._qualify(source)
            if self._source_workspace(source) != self.workspace:
                # Not reachable from this handle, and not registrable either:
                # a cross-workspace source is refused at creation.
                continue
            src_coll, src_name = self._local_parts(source)
            triggers = self._triggers_collection(src_coll, src_name)
            for snapshot in triggers.stream():
                trigger = snapshot.to_dict() or {}
                target = trigger.get("target-view")
                if trigger.get("kind") != MV_REFRESH_TRIGGER_KIND or not target:
                    continue
                if self._qualify(target) != identifier:
                    continue
                batch.update(triggers.document(snapshot.id), {"runs-as": new_owner})
                repointed.append(
                    {"source": source, "name": snapshot.id, "previous": trigger.get("runs-as")}
                )
        if not repointed:
            raise MaterializedViewError(
                f"materialized view {identifier} has no refresh trigger on any of its "
                "sources, so there is nothing to repoint; re-register it with "
                "CREATE OR REPLACE MATERIALIZED VIEW first"
            )
        # TRANSITIONAL: a view registered before its identity moved onto its
        # triggers may still carry `runs-as` on its own document. Kept in step
        # rather than deleted, so anything still reading it sees the answer
        # the triggers now give; retiring the field is the backfill's job.
        if data.get("runs-as"):
            batch.update(doc_ref, {"runs-as": new_owner})
        batch.commit()

        emit_audit(
            "alter_materialized_view_owner",
            resource_type=ResourceType.MATERIALIZED_VIEW,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            previous_owners=sorted({t["previous"] for t in repointed if t["previous"]}),
            new_owner=new_owner,
            triggers=[f"{t['name']} ON {t['source']}" for t in repointed],
        )

    def list_materialized_views(self, collection: str) -> list[str]:
        """Names of the materialized views in a collection.

        Client-side filter over the datasets subcollection rather than a
        Firestore `where`: no composite index, and dataset listings are
        already full-collection streams everywhere else in this catalog.
        """
        results = []
        holder = (
            self._external_tables_collection
            if self.tables_are_external
            else self._datasets_collection
        )
        for doc in holder(collection).stream():
            if (doc.to_dict() or {}).get("dataset-type") == MATERIALIZED_VIEW_TYPE:
                results.append(doc.id)
        return results

    def drop_materialized_view(self, identifier: str, author: str | None = None) -> None:
        """Drop a materialized view: its triggers, then its backing dataset.

        Trigger removal happens first, while the MV document's source list is
        still readable; the dataset drop then handles tombstoning and
        subcollection cleanup exactly as any other dataset drop.

        An author is required. Checked here rather than left to the
        `drop_dataset` call at the end, which would otherwise raise only after
        the triggers had already been removed.
        """
        if not author:
            raise ValueError("author must be provided when dropping a materialized view")
        identifier = self._qualify(identifier)
        collection, dataset_name = self._local_parts(identifier)
        doc = self._table_record_ref(collection, dataset_name).get()
        if not doc.exists:
            return
        data = doc.to_dict() or {}
        if data.get("dataset-type") != MATERIALIZED_VIEW_TYPE:
            raise MaterializedViewError(f"Not a materialized view: {identifier} (use drop_dataset)")

        trigger_name = self._mv_trigger_name(identifier)
        for source in data.get("source-tables") or []:
            self.drop_trigger(source, trigger_name, author=author, missing_ok=True)

        emit_audit(
            "drop_materialized_view",
            resource_type=ResourceType.MATERIALIZED_VIEW,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
        )

        if self.tables_are_external:
            # The rows were the bound catalog's to drop, and the engine has had it do so.
            self.external_table_dropped(identifier, author=author)
            return

        # `drop_dataset` is part of the general dataset API and takes the
        # relative form; only the materialized-view and trigger records are
        # stored qualified.
        self.drop_dataset(f"{collection}.{dataset_name}", author=author)

    def mark_materialized_view_refreshed(
        self,
        identifier: str,
        status: str,
        execution_id: str | None = None,
        author: str | None = None,
    ) -> None:
        """Stamp refresh state on an MV.

        Called by the engine when a refresh commits, and by the worker when a
        trigger-fired refresh fails or is denied - a denial is a status, not
        silence. The engine cannot record its own failures (a refresh that
        raised never reaches the stamp), which is why both callers exist.
        """
        collection, dataset_name = self._local_parts(identifier)
        self._table_record_ref(collection, dataset_name).update(
            {
                "last-refreshed-at-ms": int(time.time() * 1000),
                "last-refresh-status": status,
                "last-refresh-execution-id": execution_id,
            }
        )

        emit_audit(
            "refresh_materialized_view",
            resource_type=ResourceType.MATERIALIZED_VIEW,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            status=status,
            execution_id=execution_id,
        )

        # Tell whoever subscribed with `LISTEN TO <view>`. THE single funnel for
        # a view's run outcomes: the engine stamps success from inside the
        # refresh, the worker stamps failures from outside it, so hooking here
        # covers both where a task needed a hook in each service.
        #
        # A MANUAL `REFRESH MATERIALIZED VIEW` reaches this too, and is notified
        # like any other. Neither caller can tell a hand-run refresh from a
        # trigger-fired one - the engine has no provenance at the stamp - and a
        # subscriber asked to hear when the view refreshes, not who asked for
        # it. Narrowing this later would mean plumbing that provenance through.
        from .task_notifications import notify_run_finished

        notify_run_finished(
            self,
            f"{self.workspace}.{collection}.{dataset_name}",
            status,
            detail=f"execution {execution_id}" if execution_id else "",
        )

    def update_view_execution_metadata(
        self,
        identifier: str | tuple,
        row_count: int | None = None,
        execution_time: float | None = None,
    ) -> None:
        if isinstance(identifier, (tuple, list)):
            collection, view_name = identifier[0], identifier[1]
        else:
            collection, view_name = identifier.split(".")

        doc_ref = self._view_doc_ref(collection, view_name)
        updates = {}
        now_ms = int(time.time() * 1000)
        if row_count is not None:
            updates["last-execution-records"] = row_count
        if execution_time is not None:
            updates["last-execution-time-ms"] = int(execution_time * 1000)
        updates["last-execution-ms"] = now_ms
        if updates:
            doc_ref.update(updates)

    def update_view_description(
        self,
        identifier: str | tuple,
        description: str,
        describer: str | None = None,
    ) -> None:
        """Update the description for a view.

        Args:
            identifier: View identifier ('collection.view' or tuple)
            description: The new description text
            describer: Optional identifier for who/what created the description
        """
        if isinstance(identifier, (tuple, list)):
            collection, view_name = identifier[0], identifier[1]
        else:
            collection, view_name = identifier.split(".")

        doc_ref = self._view_doc_ref(collection, view_name)
        updates = {
            "description": description,
        }
        if describer is not None:
            updates["describer"] = describer
        doc_ref.update(updates)

    def update_dataset_description(
        self,
        identifier: str | tuple,
        description: str,
        describer: str | None = None,
    ) -> None:
        """Update the description for a dataset.

        Args:
            identifier: Dataset identifier in format 'collection.dataset_name'
            description: The new description text
            describer: Optional identifier for who/what created the description
        """

        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        updates = {
            "description": description,
        }
        if describer is not None:
            updates["describer"] = describer
        doc_ref.update(updates)

    def update_dataset_sort_order(
        self,
        identifier: str | tuple,
        columns: list[str],
        author: str | None = None,
    ) -> None:
        """Set the clustering columns for a dataset (``ALTER TABLE ... CLUSTER BY``).

        Persists a single Iceberg-style sort-order entry naming ``columns`` in
        the given order, ascending. Replaces any previously configured sort
        order outright - CLUSTER BY re-declares the physical layout, it does
        not append to it. See ``catalog.sort_order.normalize_sort_order`` for
        how this shape is consumed (only the first field is currently used as
        the primary sort key for compaction).

        Args:
            identifier: Dataset identifier in format 'collection.dataset_name'
            columns: Column names to cluster by, in priority order. Must be
                non-empty and must all exist in the dataset's current schema.
            author: The identity making the change - None when unauthenticated,
                never substituted (see audit.emit_audit).

        Raises:
            DatasetNotFound: If the dataset does not exist.
            ValueError: If ``columns`` is empty or names a column that is not
                in the dataset's current schema.
        """
        if not columns:
            raise ValueError("columns must be a non-empty list of column names")

        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        doc = doc_ref.get()
        if not doc.exists:
            raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")

        data = doc.to_dict() or {}
        current_schema_id = data.get("current-schema-id")
        known_columns = set()
        if current_schema_id:
            schema_doc = doc_ref.collection("schemas").document(str(current_schema_id)).get()
            if schema_doc.exists:
                known_columns = {
                    c.get("name") for c in (schema_doc.to_dict() or {}).get("columns", [])
                }
        unknown = [c for c in columns if c not in known_columns]
        if unknown:
            raise ValueError(
                f"Unknown column(s) for CLUSTER BY on {collection}.{dataset_name}: {unknown}"
            )

        doc_ref.update(
            {
                "sort-orders": [
                    {
                        "order-id": 1,
                        "fields": [{"name": c, "direction": "asc"} for c in columns],
                    }
                ],
            }
        )

        emit_audit(
            "update_sort_order",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            columns=columns,
        )

    def update_dataset_maintenance_policy(
        self,
        identifier: str | tuple,
        policy: dict,
        author: str | None = None,
    ) -> dict:
        """Set keys of a dataset's ``maintenance-policy`` - the sibling of
        ``update_dataset_sort_order``.

        MERGES ``policy`` into the stored block: keys it names are replaced, every
        other key is kept. A caller setting ``retained-snapshot-age-days`` does not
        have to know, or re-send, the rest. A dataset with no stored block merges
        into the default every reader already sees for it
        (``DatasetMetadata.maintenance_policy``), so setting one key does not make
        the others disappear. A value of None is stored as None - it is a real
        setting (``retained-snapshot-age-days: None`` keeps only the current
        snapshot), not a request to remove the key.

        Only the ``maintenance-policy`` field is written, read and updated in one
        Firestore transaction - never the whole document, which would put back a
        stale snapshot pointer, schema pointer or properties over a concurrent
        commit.

        Args:
            identifier: Dataset identifier in format 'collection.dataset_name'
            policy: The keys to set, e.g. ``{"retained-snapshot-age-days": 30}``.
                Must be a non-empty dict with string keys.
            author: The identity making the change - None when unauthenticated,
                never substituted (see audit.emit_audit).

        Returns:
            The maintenance policy as stored after the update.

        Raises:
            DatasetNotFound: If the dataset does not exist.
            ValueError: If ``policy`` is empty, not a dict, or has a non-string key.
        """
        from google.cloud import firestore

        if not isinstance(policy, dict) or not policy:
            raise ValueError("policy must be a non-empty dict of maintenance-policy keys")
        if not all(isinstance(key, str) and key for key in policy):
            raise ValueError("maintenance-policy keys must be non-empty strings")

        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        default_policy = DatasetMetadata.__dataclass_fields__["maintenance_policy"].default_factory

        @firestore.transactional
        def _merge(transaction) -> dict:
            doc = doc_ref.get(transaction=transaction)
            if not doc.exists:
                raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")
            # The same fallback `load_dataset` applies: an absent or empty block
            # reads as the default.
            stored = (doc.to_dict() or {}).get("maintenance-policy") or default_policy()
            merged = {**stored, **policy}
            transaction.update(doc_ref, {"maintenance-policy": merged})
            return merged

        merged = _merge(self.firestore_client.transaction())

        emit_audit(
            "update_maintenance_policy",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            policy=policy,
        )
        return merged

    def set_dataset_property(
        self,
        identifier: str | tuple,
        name: str,
        value: str,
        author: str | None = None,
    ) -> None:
        """Set one entry of the dataset's ``properties`` map (``ALTER TABLE ... SET TBLPROPERTIES``).

        Only the named key is written; the rest of the map is left as it is. Which
        keys exist and what their values may be is decided by the engine, which
        refuses any other before reaching here.

        Raises:
            DatasetNotFound: If the dataset does not exist.
        """
        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        if not doc_ref.get().exists:
            raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")
        doc_ref.update({f"properties.{name}": value})

        emit_audit(
            "set_property",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            property=name,
            value=value,
        )

    def unset_dataset_property(
        self,
        identifier: str | tuple,
        name: str,
        author: str | None = None,
    ) -> bool:
        """Remove one entry of the dataset's ``properties`` map
        (``ALTER TABLE ... UNSET TBLPROPERTIES``) - the sibling of
        `set_dataset_property`.

        The key is DELETED (``DELETE_FIELD`` on ``properties.<name>``), not set to
        null, and only that key is written: never the whole document. A commit
        that loaded the dataset before this cannot bring the key back - commits
        carry the stored properties rather than writing their loaded copy
        (`_COMMIT_CARRIED_DATASET_KEYS`).

        Unsetting a key that is not set is a no-op that writes and audits
        nothing, and returns False; the caller decides whether that is an error
        (``UNSET TBLPROPERTIES IF EXISTS`` wants it not to be).

        ``embedding_column`` and ``embedding_identity`` are refused while the
        dataset has a vector_index column: the column would be left describing
        nothing, or with no embedder pinned, and every later write would fill it
        under an identity nobody declared. Drop the embedding column first.

        Returns:
            True if the key was set and has been removed, False if it was not set.

        Raises:
            DatasetNotFound: If the dataset does not exist.
            ValueError: If the key is one of the embedding properties and the
                dataset still has an embedding column.
        """
        from google.cloud import firestore

        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        doc_ref = self._dataset_doc_ref(collection, dataset_name)

        # Read, check and delete in ONE transaction, so a column declared
        # between the check and the delete cannot be left without its identity.
        @firestore.transactional
        def _unset(transaction) -> bool:
            doc = doc_ref.get(transaction=transaction)
            if not doc.exists:
                raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")
            data = doc.to_dict() or {}
            if name not in (data.get("properties") or {}):
                return False
            if name in _EMBEDDING_PROPERTIES:
                schema_id = data.get("current-schema-id")
                columns = []
                if schema_id:
                    schema_doc = (
                        doc_ref.collection("schemas")
                        .document(str(schema_id))
                        .get(transaction=transaction)
                    )
                    columns = (
                        (schema_doc.to_dict() or {}).get("columns", []) if schema_doc.exists else []
                    )
                for column in columns:
                    purpose = column.get("purpose") or {}
                    if purpose.get("type") == VECTOR_INDEX_PURPOSE:
                        raise ValueError(
                            f"cannot unset {name} on {collection}.{dataset_name}: its "
                            f"embedding column '{column.get('name')}' still depends on "
                            "it. drop_embedding_column removes the column and both "
                            "properties together."
                        )
            transaction.update(doc_ref, {f"properties.{name}": firestore.DELETE_FIELD})
            return True

        removed = _unset(self.firestore_client.transaction())
        if removed:
            emit_audit(
                "unset_property",
                resource_type=ResourceType.DATASET,
                workspace=self.workspace,
                collection=collection,
                resource=dataset_name,
                author=author,
                property=name,
            )
        return removed

    def alter_dataset_schema(
        self,
        identifier: str | tuple,
        add: list[dict] | None = None,
        drop: list[str] | None = None,
        rename: dict | None = None,
        retype: dict | None = None,
        author: str | None = None,
    ) -> str:
        """Evolve a dataset's schema (``ALTER TABLE ... ADD/DROP/RENAME/ALTER COLUMN``).

        Writes a NEW schema document and points ``current-schema-id`` at it;
        earlier schemas stay where they are, so a snapshot taken before this
        keeps resolving the shape it was written under.

        **Field ids are the identity, not names.** A surviving column keeps the
        id it already had - including through a rename, where the name is the
        only thing that changes - and an added column takes a fresh id from
        ``next-field-id``. Manifest statistics are keyed by field id
        (``_field_id_by_name``), so preserving ids is what keeps a column's
        min/max attached to that column rather than to whatever now sits in its
        old position.

        This does NOT touch data files. The caller rewrites them (see
        ``SimpleDataset.alter_columns``, which sequences the two) - this is the
        catalog half alone.

        Args:
            identifier: Dataset identifier in format 'collection.dataset_name'
            add: New columns, appended in order. Each is a stored-column dict
                without an ``id``: ``{"name", "type", "element-type",
                "precision", "scale"}``.
            drop: Column names to remove.
            rename: ``{old_name: new_name}``; the column keeps its field id.
            retype: ``{name: {"type", "element-type", "precision", "scale"}}``;
                the column keeps its field id.
            author: The identity making the change - None when unauthenticated,
                never substituted (see audit.emit_audit).

        Returns:
            The new schema id.

        Raises:
            DatasetNotFound: If the dataset does not exist.
            ValueError: If no operation was given, a named column is absent, a
                name would collide, or every column would be dropped.
        """
        add = list(add or [])
        drop = list(drop or [])
        rename = dict(rename or {})
        retype = dict(retype or {})
        if not (add or drop or rename or retype):
            raise ValueError("alter_dataset_schema was given no changes to make")

        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        sid, _, _ = self._evolve_schema(
            collection,
            dataset_name,
            add=add,
            drop=drop,
            rename=rename,
            retype=retype,
            author=author,
        )

        emit_audit(
            "alter_schema",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            added=[c.get("name") for c in add],
            dropped=drop,
            renamed=rename,
            retyped=sorted(retype),
        )
        return sid

    def _evolve_schema(
        self,
        collection: str,
        dataset_name: str,
        add: list[dict],
        drop: list[str],
        rename: dict,
        retype: dict,
        author: str | None,
        properties: dict | None = None,
        check=None,
        publish: bool = True,
    ) -> tuple[str, str, int]:
        """The body of `alter_dataset_schema`, shared with `declare_embedding_column`.

        Returns ``(new schema id, the schema id it evolved from, next field id)``.

        `properties`, when given, are set in the SAME document update that moves
        `current-schema-id`, so a reader never sees the new schema without them
        or them without it. `check(columns)`, when given, sees the current stored
        columns before anything is written and raises to refuse.

        `publish=False` writes the new schema document and stops there: nothing
        points at it yet, and the caller publishes it (with a snapshot).
        """
        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        doc = doc_ref.get()
        if not doc.exists:
            raise DatasetNotFound(f"Dataset not found: {collection}.{dataset_name}")

        data = doc.to_dict() or {}
        current_schema_id = data.get("current-schema-id")
        if not current_schema_id:
            raise ValueError(f"{collection}.{dataset_name} has no current schema to alter")
        schema_doc = doc_ref.collection("schemas").document(str(current_schema_id)).get()
        if not schema_doc.exists:
            raise ValueError(
                f"{collection}.{dataset_name} points at schema {current_schema_id}, "
                "which does not exist"
            )
        columns = list((schema_doc.to_dict() or {}).get("columns", []))
        by_name = {c.get("name") for c in columns}
        if check is not None:
            check(columns)

        # Every name is checked against the CURRENT schema before anything is
        # written. A partially-applied schema edit is not a state to reach: the
        # dataset would be pointing at a schema nobody asked for.
        for name in list(drop) + list(rename) + list(retype):
            if name not in by_name:
                raise ValueError(f"{collection}.{dataset_name} has no column named '{name}'")

        surviving = {c["name"] for c in columns if c.get("name") not in drop}
        for old, new in rename.items():
            surviving.discard(old)
            if new in surviving:
                raise ValueError(
                    f"renaming '{old}' to '{new}' would give "
                    f"{collection}.{dataset_name} two columns called '{new}'"
                )
            surviving.add(new)
        for column in add:
            name = column.get("name")
            if name in surviving:
                raise ValueError(
                    f"{collection}.{dataset_name} already has a column called '{name}'"
                )
            surviving.add(name)
        if not surviving:
            raise ValueError(
                f"dropping every column of {collection}.{dataset_name} would leave no relation"
            )

        next_field_id = data.get("next-field-id") or (
            max((c.get("id") or 0) for c in columns) + 1 if columns else 1
        )

        new_columns = []
        for column in columns:
            name = column.get("name")
            if name in drop:
                continue
            # Copied, not rebuilt: anything this method does not understand
            # (expectation-policies, annotations, fields added later) rides
            # through untouched rather than being silently dropped.
            evolved = dict(column)
            if name in retype:
                evolved.update(_expand_column_type(retype[name]))
            if name in rename:
                evolved["name"] = rename[name]
            new_columns.append(evolved)

        for column in add:
            evolved = {
                "type": None,
                "element-type": None,
                "scale": None,
                "precision": None,
                "expectation-policies": [],
                "annotations": [],
                **_expand_column_type(column),
                "id": next_field_id,
            }
            next_field_id += 1
            new_columns.append(evolved)

        sid = self._write_schema_columns(collection, dataset_name, new_columns, author)
        if publish:
            update = {"current-schema-id": sid, "next-field-id": next_field_id}
            # Dotted field paths: Firestore sets those map entries and leaves the
            # rest of `properties` as it is (as set_dataset_property does).
            for name, value in (properties or {}).items():
                update[f"properties.{name}"] = value
            doc_ref.update(update)
        else:
            # The counter advances NOW, published or not: a commit carries the stored
            # counter (_COMMIT_CARRIED_DATASET_KEYS) and never writes its own, so the
            # schema-only commit that publishes this schema would leave it naming an
            # id the schema has already handed out. Skipping ids is harmless.
            doc_ref.update({"next-field-id": next_field_id})
        return sid, current_schema_id, next_field_id

    def _publish_schema_only(
        self,
        collection: str,
        dataset_name: str,
        sid: str,
        base_schema_id: str,
        next_field_id: int,
        author: str | None,
        commit_message: str,
        properties: dict | None = None,
    ):
        """Publish a schema written by `_evolve_schema(publish=False)` with a snapshot
        over the head's files (`SimpleDataset.commit_schema_only`), or by pointer on a
        dataset with no snapshot yet. Returns the snapshot, or None.

        A schema-only commit carries no files, so a lost pointer race is retried on
        the new head - sound whatever landed, since this snapshot reuses that head's
        manifest. A moved SCHEMA is not retried: `sid` was evolved from
        `base_schema_id` and would silently undo the other change.
        """
        from .catalog.dataset import ADD_FILES_COMMIT_ATTEMPTS
        from .exceptions import SnapshotRaceError

        for attempt in range(1, ADD_FILES_COMMIT_ATTEMPTS + 1):
            dataset = self.load_dataset(f"{collection}.{dataset_name}")
            if dataset.metadata.current_schema_id != base_schema_id:
                raise SnapshotRaceError(
                    f"{collection}.{dataset_name}'s schema moved while it was being changed "
                    f"(from {base_schema_id} to {dataset.metadata.current_schema_id}). "
                    "Nothing was published; run the change again."
                )
            try:
                snapshot = dataset.commit_schema_only(
                    sid, author=author, properties=properties, commit_message=commit_message
                )
                break
            except SnapshotRaceError:
                if attempt == ADD_FILES_COMMIT_ATTEMPTS:
                    raise
        if snapshot is None:
            update = {"current-schema-id": sid, "next-field-id": next_field_id}
            for name, value in (properties or {}).items():
                update[f"properties.{name}"] = value
            self._dataset_doc_ref(collection, dataset_name).update(update)
        return snapshot

    def add_dataset_columns(
        self,
        identifier: str | tuple,
        add: list[dict],
        author: str | None = None,
        commit_message: str | None = None,
    ) -> str:
        """``ALTER TABLE ... ADD COLUMN`` as a SCHEMA UPDATE (architect, 2026-12-07).

        Writes a new schema with `add` appended (fresh field ids from
        ``next-field-id``) and publishes it by a snapshot over the SAME files
        (`_publish_schema_only`). No data file and no manifest is written: files
        written before this lack the columns and readers NULL-fill them. Their
        manifest rows carry no statistics for the new field ids, which read as
        unknown - never a wrong prune or a wrong answer.

        Returns the new schema id. Raises ValueError for a name already in the
        schema, SnapshotRaceError if the schema moved meanwhile (nothing published).
        """
        if not add:
            raise ValueError("add_dataset_columns was given no columns to add")
        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        sid, base_schema_id, next_field_id = self._evolve_schema(
            collection,
            dataset_name,
            add=add,
            drop=[],
            rename={},
            retype={},
            author=author,
            publish=False,
        )
        names = [c.get("name") for c in add]
        snapshot = self._publish_schema_only(
            collection,
            dataset_name,
            sid,
            base_schema_id,
            next_field_id,
            author,
            commit_message or f"add column {', '.join(names)}",
        )

        emit_audit(
            "alter_schema",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            added=names,
            dropped=[],
            renamed={},
            retyped=[],
            snapshot_id=None if snapshot is None else snapshot.snapshot_id,
        )
        return sid

    def declare_embedding_column(
        self,
        identifier: str | tuple,
        source_column: str,
        column_name: str,
        column_type: Any,
        identity: str,
        author: str | None = None,
    ) -> str:
        """Declare the embedding column of a dataset
        (``CREATE EMBEDDING INDEX <column_name> ON t (<source_column>)``).

        Appends ONE nullable column, `column_name`, of `column_type` - which must
        be a VECTOR(n), given as an Opteryx ``ColumnType`` or already in the
        stored spelling ``"VECTOR(n)"`` - with purpose
        ``{"type": "vector_index", "describes": source_column}``, and sets the
        properties ``embedding_column`` = `source_column` and
        ``embedding_identity`` = `identity`.

        Schema only: no data file and no manifest is written. The schema is
        published by a snapshot over the same manifest (operation ``schema``,
        `SimpleDataset.commit_schema_only`), whose one conditional document
        write also moves `current-schema-id` and sets the properties - readers
        resolve columns from the head snapshot's schema, so without it the
        column would not exist until the next write. A dataset with no snapshot
        yet takes the schema pointer and properties by a plain update. Files
        written before this have no such column and read it as NULL.

        Returns:
            The new schema id.

        Raises:
            DatasetNotFound: If the dataset does not exist.
            ValueError: If `column_type` is not a VECTOR(n); if `source_column`
                is not a column of the dataset; if the dataset already has a
                vector_index column, or a column called `column_name`.
            SnapshotRaceError: If the schema or the head snapshot moved while
                this was being declared; nothing was published.
        """
        if isinstance(column_type, str):
            type_name = column_type.strip()
        else:
            type_name = _core_type_to_stored(column_type)[0]
        if _vector_dimension(type_name) is None:
            raise ValueError(f"an embedding column must be a VECTOR(n); got {type_name!r}")
        if not identity:
            raise ValueError("an embedding column needs the embedder identity it is pinned to")

        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        def _refuse(columns: list) -> None:
            names = {c.get("name") for c in columns}
            if source_column not in names:
                raise ValueError(
                    f"{collection}.{dataset_name} has no column named '{source_column}' to embed"
                )
            for c in columns:
                purpose = c.get("purpose") or {}
                if purpose.get("type") == VECTOR_INDEX_PURPOSE:
                    raise ValueError(
                        f"{collection}.{dataset_name} already has an embedding column, "
                        f"'{c.get('name')}' (describing '{purpose.get('describes')}')"
                    )
            if column_name in names:
                raise ValueError(
                    f"cannot declare {column_name} on {collection}.{dataset_name}: "
                    "it already has a column of that name"
                )

        properties = {"embedding_column": source_column, "embedding_identity": identity}
        sid, base_schema_id, next_field_id = self._evolve_schema(
            collection,
            dataset_name,
            add=[
                {
                    "name": column_name,
                    "type": type_name,
                    "purpose": {"type": VECTOR_INDEX_PURPOSE, "describes": source_column},
                }
            ],
            drop=[],
            rename={},
            retype={},
            author=author,
            check=_refuse,
            publish=False,
        )

        # Readers resolve columns from the head snapshot's `schema_id`, so the
        # schema is published by a snapshot over the same files: pointer,
        # schema id and properties in ONE conditional document write.
        snapshot = self._publish_schema_only(
            collection,
            dataset_name,
            sid,
            base_schema_id,
            next_field_id,
            author,
            f"declare embedding column {column_name} on {source_column}",
            properties=properties,
        )

        emit_audit(
            "declare_embedding_column",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            column=column_name,
            source_column=source_column,
            column_type=type_name,
            identity=identity,
            snapshot_id=None if snapshot is None else snapshot.snapshot_id,
        )
        return sid

    def drop_embedding_column(
        self,
        identifier: str | tuple,
        column_name: str,
        author: str | None = None,
    ) -> str:
        """Drop the embedding column of a dataset
        (``DROP EMBEDDING INDEX <column_name> ON t``) - the inverse of
        `declare_embedding_column`.

        The column goes the way any column goes (`SimpleDataset.alter_columns`:
        every current file is rewritten without it, so a later index cannot
        read vectors made by an embedder it did not pin), and the commit that
        publishes those files also removes the properties ``embedding_column``
        and ``embedding_identity`` - in its ONE conditional document write, so
        no reader sees the column without its identity or the identity without
        its column.

        Returns:
            The new schema id.

        Raises:
            DatasetNotFound: If the dataset does not exist.
            ValueError: If `column_name` is not the dataset's vector_index column.
        """
        if isinstance(identifier, (tuple, list)):
            collection, dataset_name = identifier[0], identifier[1]
        else:
            collection, dataset_name = identifier.split(".")

        dataset = self.load_dataset(f"{collection}.{dataset_name}")
        schema = dataset.schema()
        columns = [] if schema is None else schema.columns
        if not any(
            c.name == column_name and (c.purpose or {}).get("type") == VECTOR_INDEX_PURPOSE
            for c in columns
        ):
            raise ValueError(
                f"{collection}.{dataset_name} has no embedding column named '{column_name}'"
            )

        sid = dataset.alter_columns(
            drop=[column_name],
            author=author,
            commit_message=f"drop embedding column {column_name}",
            unset_properties=_EMBEDDING_PROPERTIES,
        )

        emit_audit(
            "drop_embedding_column",
            resource_type=ResourceType.DATASET,
            workspace=self.workspace,
            collection=collection,
            resource=dataset_name,
            author=author,
            column=column_name,
        )
        return sid

    def write_parquet_manifest(
        self, snapshot_id: int, entries: list[dict], dataset_location: str
    ) -> str | None:
        """Write a Parquet manifest for the given snapshot id and entries.

        Entries should be plain dicts. The manifest will be written to
        <dataset_location>/metadata/manifest-<snapshot_id>.parquet
        """
        from .catalog.manifest import encode_parquet_manifest

        # If entries is None we skip writing; if entries is empty list, write
        # an empty Parquet manifest (represents an empty dataset for this
        # snapshot). This preserves previous manifests so older snapshots
        # remain readable.
        if entries is None:
            return None
        return self.write_manifest_bytes(
            snapshot_id, encode_parquet_manifest(entries), dataset_location
        )

    def write_manifest_bytes(self, snapshot_id: int, data: bytes, dataset_location: str) -> str:
        """Write manifest bytes already encoded - by `write_parquet_manifest`, or
        by an append onto the parent's (`append_manifest_entries`) - for the given
        snapshot id, and return the path written."""
        # manifest-<snapshot_id>-<nonce>.parquet. The nonce is what makes the
        # name unique: snapshot ids are wall-clock milliseconds bumped past the
        # highest in the WRITER'S OWN in-memory history, so two writers holding
        # the same parent compute the same id and would otherwise write the same
        # path — one silently replacing the other's manifest before either
        # reaches the commit that detects the race. With a nonce the loser only
        # leaves an orphan, which the reclamation sweeps collect.
        parquet_path = (
            f"{dataset_location}/metadata/manifest-{snapshot_id}-{secrets.token_hex(6)}.parquet"
        )

        # Use provided FileIO if it supports writing; otherwise write to GCS.
        # Nothing below is recoverable - see the note on out.close() - so this
        # runs unguarded and lets failures reach the caller.
        if self.io:
            out = self.io.new_output(parquet_path).create()
            out.write(data)
            # close() is where the upload actually happens - the GCS output
            # stream buffers into memory and flushes on close - so a failure
            # here means the manifest object does not exist. Swallowing it
            # returned this path to the caller, which committed a snapshot
            # pointing at a manifest that was never written; the next commit
            # then couldn't read its parent. Let it raise.
            out.close()

        # Seed the parsed-manifest cache with the bytes just written: the next
        # commit reads this manifest back as its parent, and the cache hit
        # saves that download + parse. Seeding also replaces any stale entry
        # at the same path (two commits allocating the same millisecond
        # snapshot id), which is the invalidation this used to do.
        from .catalog.manifest import seed_parsed_manifest

        seed_parsed_manifest(parquet_path, data)

        return parquet_path

    def save_snapshot(self, identifier: str, snapshot: Snapshot) -> None:
        """Persist a single snapshot document for a dataset."""
        namespace, dataset_name = identifier.split(".")
        snaps = self._snapshots_collection(namespace, dataset_name)
        snaps.document(str(snapshot.snapshot_id)).set(_snapshot_to_document(snapshot))

    def _set_refusing_resurrection(
        self, doc_ref, document, set_properties=None, unset_properties=()
    ) -> None:
        """Write the dataset document whole, in a transaction that first refuses a
        document that is gone (`_refuse_resurrection`)."""
        from google.cloud import firestore

        @firestore.transactional
        def _refuse_and_set(transaction) -> None:
            doc = doc_ref.get(transaction=transaction)
            _refuse_resurrection(doc, document)
            transaction.set(
                doc_ref, _carry_unowned_keys(doc, document, set_properties, unset_properties)
            )

        _refuse_and_set(self.firestore_client.transaction())

    def _set_if_pointer_unmoved(
        self,
        doc_ref,
        identifier: str,
        expected,
        document,
        set_properties=None,
        unset_properties=(),
        head_ref=None,
        head_document=None,
    ) -> None:
        """Write `document` only if the pointer still reads `expected` — atomically.

        The read, the comparison and the write are ONE Firestore transaction: the
        write is staged on the transaction, so if another writer moves the pointer
        between the read and the commit, Firestore aborts and retries this function,
        whose re-read then refuses. Firestore refuses a read that follows a write in
        the same transaction, so the read comes first - the same ordering
        `create_dataset` uses.

        (This previously checked in its own transaction and wrote AFTER it, outside
        any transaction, so two writers could both pass the check and the later
        `set()` silently replaced the earlier commit.)

        `head_ref`/`head_document`, when given, are the snapshot document the new
        pointer names. It is written in the SAME transaction, so the pointer never
        names a document that is missing, and it is CLAIMED there: a document already
        at that id is refused (SnapshotRaceError). Snapshot ids are drawn from the
        clock by each writer independently, so two writers on one head in the same
        millisecond draw the same id - and before this, the loser's snapshot document
        (written ahead of the swap) replaced the winner's, taking the winner's files
        out of the dataset (2026-12-07).
        """
        from google.cloud import firestore

        from .exceptions import SnapshotRaceError

        @firestore.transactional
        def _check_and_set(transaction) -> None:
            doc = doc_ref.get(transaction=transaction)
            # Every read before any write: Firestore refuses a read after a write.
            head_taken = head_ref is not None and head_ref.get(transaction=transaction).exists
            # Before the pointer test: a missing document reads as pointer None,
            # which a first commit to an empty dataset would otherwise "match".
            _refuse_resurrection(doc, document)
            stored = doc.to_dict().get("current-snapshot-id")
            if stored != expected:
                raise SnapshotRaceError(
                    f"{identifier} moved while this commit was being built: it was "
                    f"built against snapshot {expected} but the dataset now points "
                    f"at {stored}. Nothing has been published - the files this "
                    "commit wrote are orphans the reclamation sweeps will collect. "
                    "Re-read the dataset and rebuild the commit against its current "
                    "snapshot."
                )
            if head_taken:
                raise SnapshotRaceError(
                    f"{identifier}: snapshot id {head_ref.id} is already taken - another "
                    "commit drew the same id. Nothing has been published. Re-read the "
                    "dataset and rebuild the commit; the new id is drawn above its head."
                )
            if head_ref is not None:
                transaction.set(head_ref, head_document)
            transaction.set(
                doc_ref, _carry_unowned_keys(doc, document, set_properties, unset_properties)
            )

        _check_and_set(self.firestore_client.transaction())

    def _dataset_document(
        self, collection: str, dataset_name: str, metadata: DatasetMetadata
    ) -> dict:
        """The whole dataset document for `metadata`, as every commit writes it.

        Shared by `save_dataset_metadata` and `create_dataset_with_files`, so a
        dataset created with its first snapshot carries exactly the fields a
        later commit would write.
        """
        document = {
            "name": dataset_name,
            "collection": collection,
            "workspace": self.workspace,
            "location": metadata.location,
            # NOT `properties`, `description`, `describer`, `suspended-at-ms`,
            # `suspended-by`: their setters own them, and a commit carries the
            # stored values (_COMMIT_CARRIED_DATASET_KEYS).
            "format-version": metadata.format_version,
            "annotations": metadata.annotations,
            # The head pointer - see DatasetMetadata.current_snapshot_id.
            "current-snapshot-id": metadata.current_snapshot_id,
            "current-schema-id": metadata.current_schema_id,
            "timestamp-ms": metadata.timestamp_ms,
            "author": metadata.author,
            # NOT `maintenance-policy` or `sort-orders`: their setters own them,
            # and a commit carries the stored values (_COMMIT_CARRIED_DATASET_KEYS).
            "refresh-frequency-mins": metadata.refresh_frequency_mins,
            # Materialized-view registration. This `set()` replaces the
            # whole document, so omitting these would de-register a
            # materialized view on its very first refresh commit.
            "dataset-type": metadata.dataset_type,
            "statement-id": metadata.statement_id,
            "source-tables": metadata.source_tables,
            # The standing source list, maintained by the commit that is
            # writing this document (see DatasetMetadata.sources).
            "sources": list(metadata.sources or []),
            "sources-complete": bool(metadata.sources_complete),
            "last-refreshed-at-ms": metadata.last_refreshed_at_ms,
            "last-refresh-status": metadata.last_refresh_status,
            "last-refresh-execution-id": metadata.last_refresh_execution_id,
        }
        # TRANSITIONAL. A view registered before its identity moved onto its
        # refresh triggers carries `runs-as` on its own document. Nothing
        # writes that field any more, but a commit must not DESTROY it before
        # `scripts/backfill_refresh_trigger_identity.py` has copied it onto
        # the triggers - so a value that was read is written back, and a
        # document without one is left without one.
        if metadata.runs_as is not None:
            document["runs-as"] = metadata.runs_as
        # Written only when there is one, so a plain dataset's document carries
        # no `fork` key at all rather than a null. Same reason `runs-as` is
        # conditional: absent and null are different answers to "is this a
        # fork", and only one of them is the truth for a dataset nobody cloned.
        if metadata.fork is not None:
            document["fork"] = metadata.fork.to_dict()
        return document

    def save_dataset_metadata(
        self,
        identifier: str,
        metadata: DatasetMetadata,
        expected_current_snapshot_id=_NO_SNAPSHOT_EXPECTATION,
        set_properties: dict | None = None,
        unset_properties: tuple = (),
    ) -> None:
        """Persist dataset-level metadata and snapshots to Firestore.

        This writes the dataset document and upserts snapshot documents.

        `expected_current_snapshot_id` makes the write CONDITIONAL: the stored
        `current-snapshot-id` must still be that value or the write is refused
        with SnapshotRaceError. A commit passes the parent it built its manifest
        from; anything that does not move the pointer (an annotation, a
        description) passes nothing and writes unconditionally.

        The check and the write are ONE Firestore transaction. A read-back
        followed by a write would only narrow the race, never close it - which
        is exactly what compaction's `_dataset_moved_under_us` says about itself.

        The document is NOT written whole from `metadata`: the keys other methods
        own (`_COMMIT_CARRIED_DATASET_KEYS` - properties, description, sort
        order, maintenance policy, suspension, lock, field-id counter) are taken
        from the stored document read in the same transaction. A commit that
        sets properties on purpose names them in `set_properties`; they are
        merged onto the stored map. One that removes them names them in
        `unset_properties`; they are taken out of it.
        """
        collection, dataset_name = identifier.split(".")
        doc_ref = self._dataset_doc_ref(collection, dataset_name)
        document = self._dataset_document(collection, dataset_name, metadata)
        if expected_current_snapshot_id is _NO_SNAPSHOT_EXPECTATION:
            self._set_refusing_resurrection(doc_ref, document, set_properties, unset_properties)
        else:
            head = next(
                (s for s in metadata.snapshots if s.snapshot_id == metadata.current_snapshot_id),
                None,
            )
            head_ref = (
                self._snapshots_collection(collection, dataset_name).document(str(head.snapshot_id))
                if head is not None and head.snapshot_id != expected_current_snapshot_id
                else None
            )
            self._set_if_pointer_unmoved(
                doc_ref,
                identifier,
                expected_current_snapshot_id,
                document,
                set_properties,
                unset_properties,
                head_ref=head_ref,
                head_document=_snapshot_to_document(head) if head_ref is not None else None,
            )

        # Metadata persisted in primary `datasets` collection only.

        snaps_coll = self._snapshots_collection(collection, dataset_name)
        # Upsert snapshot documents. Do NOT delete existing snapshot documents
        # here to avoid accidental removal of historical snapshots on save.
        # Serialized via _snapshot_to_document — the SAME writer save_snapshot
        # uses. These two both `.set()` the same document, so a field missing
        # from either one is destroyed by the other (see that function).
        for snap in metadata.snapshots:
            snaps_coll.document(str(snap.snapshot_id)).set(_snapshot_to_document(snap))

        # Upsert schema documents. Do NOT delete schema documents that are not
        # in `metadata.schemas` — the same rule the snapshot upsert above
        # follows, and for the same reason.
        #
        # `metadata.schemas` is NOT the complete set. The default
        # `load_dataset(load_history=False)` — which every write path uses —
        # populates it with the CURRENT schema only, so reconciling against it
        # deleted every older schema document on any commit. Each snapshot
        # records the schema id it was written under, so deleting those makes
        # time travel resolve a schema that no longer exists: an AS OF query
        # against an older snapshot fails, from an INSERT that had nothing to
        # do with schemas. Schema documents are small and bounded by the number
        # of schema changes; keeping them costs nothing worth this.
        schemas_coll = doc_ref.collection("schemas")
        for s in metadata.schemas:
            sid = s.get("schema_id")
            if not sid:
                continue
            schemas_coll.document(sid).set(
                {
                    "columns": s.get("columns", []),
                    "timestamp-ms": s.get("timestamp-ms"),
                    "author": s.get("author"),
                    "sequence-number": s.get("sequence-number"),
                }
            )

    def _schema_to_columns(self, schema: Any, field_ids: list | None = None) -> list:
        """Convert a schema into a simple columns list for storage.

        Each column is a dict:
        ``{"id": field-id, "name", "type", "element-type", "scale",
        "precision", "expectation-policies", "annotations"}``.

        Accepts a draken ``Morsel`` (the schema of a table being written), any
        relation-schema-like object exposing a ``.columns`` list of columns with
        ``.name``/``.column_type`` (duck-typed, so a real Opteryx
        ``RelationSchema`` works without importing opteryx-core here), or
        columns already in the stored spelling - either a list of
        ``{"name", "type"}`` dicts or a mapping with a ``"columns"`` key holding
        one.

        That last form is here because a caller that already knows its types as
        strings had no way in. ``create_dataset(schema={"columns": [...]})``
        reads as the obvious call, matches exactly what this method returns, and
        is what ``_expand_column_type`` already documents as supported for
        evolution - but it arrived here as a dict, whose ``columns`` is a key and
        not an attribute, and was refused as an unsupported schema type. A
        service that holds its own type vocabulary should not have to
        manufacture a fake ColumnType, or take a dependency on the query engine,
        to say ``VARCHAR``.

        The stored ``type`` is a category/type name (``INTEGER``, ``DECIMAL``,
        ``ARRAY``, ...) that round-trips through
        ``opteryx.types.logical_type.parse_column_type`` on the query-engine
        side.

        ``field_ids``, when provided, is a stable, catalog-allocated id per
        column (same order as ``entries``) used as ``"id"`` instead of a
        freshly-recomputed position — this is what lets manifest statistics
        stay keyed correctly across schema evolution. When omitted, falls
        back to the historical ``enumerate(..., start=1)`` behavior for
        callers that haven't been updated to pass allocated ids.
        """
        # `purpose` per column, parallel to `entries` - only the two shapes that
        # can carry one (stored dicts and relation-schema columns) fill it; a
        # Morsel's schema has no such notion.
        purposes: list = []
        stored = _stored_columns_of(schema)
        if stored is not None:
            entries = [(name, quartet) for name, quartet in stored]
            source = schema.get("columns") if isinstance(schema, dict) else schema
            purposes = [column.get("purpose") for column in source or []]
        elif hasattr(schema, "columns"):
            entries = [(col.name, _core_type_to_stored(col.column_type)) for col in schema.columns]
            purposes = [getattr(col, "purpose", None) for col in schema.columns]
        elif hasattr(schema, "num_rows") and hasattr(schema, "column_names"):
            # Duck-typed as a draken Morsel. Don't check for `.schema`
            # directly — older draken releases (e.g. 0.4.2) don't expose it.
            from .catalog.manifest import morsel_schema_dict

            entries = [
                (name, _morsel_type_to_stored(dtype))
                for name, dtype in morsel_schema_dict(schema).items()
            ]
        else:
            raise ValueError(
                f"Unsupported schema type {type(schema).__name__}: expected a "
                "relation-schema-like object with a `.columns` attribute, a "
                "draken.morsels.morsel.Morsel, or columns already in the stored "
                'spelling - a list of {"name", "type"} dicts, or a mapping with a '
                '"columns" key holding one'
            )

        if field_ids is not None and len(field_ids) != len(entries):
            raise ValueError(
                f"field_ids length ({len(field_ids)}) does not match column count ({len(entries)})"
            )
        ids = field_ids if field_ids is not None else range(1, len(entries) + 1)

        purposes = purposes or [None] * len(entries)

        cols = []
        for col_id, (name, (type_name, element_type, precision, scale)), purpose in zip(
            ids, entries, purposes
        ):
            column = {
                "id": col_id,
                "name": name,
                "type": type_name,
                "element-type": element_type,
                "scale": scale,
                "precision": precision,
                "expectation-policies": [],
                "annotations": [],
            }
            # Written only when there is one: an ordinary column carries no
            # `purpose` key at all (see SchemaColumn.purpose).
            if purpose is not None:
                column["purpose"] = dict(purpose)
            cols.append(column)

        return cols

    def _write_schema(
        self,
        namespace: str,
        dataset_name: str,
        schema: Any,
        author: str,
        field_ids: list | None = None,
    ) -> str:
        """Persist a schema document in the dataset's `schemas` subcollection and
        return the new schema id.
        """
        cols = self._schema_to_columns(schema, field_ids=field_ids)
        return self._write_schema_columns(namespace, dataset_name, cols, author)

    def _write_schema_columns(
        self, namespace: str, dataset_name: str, cols: list, author: str
    ) -> str:
        """Persist an already-built column list as a new schema document.

        Split out of `_write_schema` so schema EVOLUTION (alter_dataset_schema)
        and schema CREATION share one writer. Evolution builds its columns by
        editing the current schema's stored dicts - preserving each surviving
        column's field id - rather than re-deriving them from a relation
        schema, which cannot express "this column keeps id 7".
        """
        import uuid

        doc_ref = self._dataset_doc_ref(namespace, dataset_name)
        schemas_coll = doc_ref.collection("schemas")
        sid = str(uuid.uuid4())

        # Nothing below is guarded, and each step used to be. Between them they
        # could return `sid` for a schema that has no columns, that is numbered
        # behind every schema already written, or that was never written at all
        # - and the callers stamp that id onto the dataset as
        # `current-schema-id` either way. A dataset pointing at a schema
        # document that does not exist is not a state worth reaching quietly;
        # failing here leaves the caller able to retry.
        now_ms = int(time.time() * 1000)
        if author is None:
            raise ValueError("author must be provided when writing a schema")

        # Determine next sequence number by scanning existing schema docs. An
        # absent subcollection streams empty rather than raising, so a failure
        # here means Firestore itself is unhealthy - and guessing 1 would put
        # this schema behind its own predecessors.
        max_seq = 0
        for d in schemas_coll.stream():
            sd = d.to_dict() or {}
            seq = sd.get("sequence-number") or 0
            if isinstance(seq, int) and seq > max_seq:
                max_seq = seq
        new_seq = max_seq + 1

        schemas_coll.document(sid).set(
            {
                "columns": cols,
                "timestamp-ms": now_ms,
                "author": author,
                "sequence-number": new_seq,
            }
        )
        return sid
