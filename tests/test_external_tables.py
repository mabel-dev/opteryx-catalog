"""Tasks, triggers and materialized views over tables in a bound catalog.

A workspace bound to an Iceberg catalog keeps no datasets here. What it does keep is
definitions, and the records its triggers hang off, apart from the listing that every
refresh rewrites. An Iceberg snapshot id is random, so the ids below run backwards: a
comparison of ids anywhere gives the wrong answer.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest
from test_materialized_views import _Collection
from test_materialized_views import _FirestoreClient

from opteryx_catalog import trigger_firing
from opteryx_catalog.catalog.metastore import TableVersion
from opteryx_catalog.exceptions import DatasetNotFound
from opteryx_catalog.exceptions import MaterializedViewError
from opteryx_catalog.exceptions import NameInUse
from opteryx_catalog.exceptions import TaskNotFound
from opteryx_catalog.opteryx_catalog import EXTERNAL_TABLES_SUBCOLLECTION
from opteryx_catalog.opteryx_catalog import OpteryxCatalog
from opteryx_catalog.stub_projection import sync_stub_datasets
from opteryx_catalog.trigger_firing import fire_due_schedules
from opteryx_catalog.trigger_firing import fire_trigger

TABLE = "11111111-uuid"
WINDOWED = "INSERT INTO ws.s.out SELECT * FROM ws.s.src VERSION AS OF :current_version"


def version(order: int, table: str = TABLE) -> TableVersion:
    """The later the version, the smaller its id."""
    return TableVersion(10_000 - order, order, table)


@pytest.fixture
def catalog():
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace = "ws"
    catalog.io = None
    catalog.firestore_client = _FirestoreClient()
    catalog._catalog_ref = catalog.firestore_client.collection("ws")
    catalog._catalog_ref.document("$properties").set(
        {"owner": "alice", "egress_protection": False, "catalog": {"kind": "iceberg"}}
    )
    catalog._catalog_ref.document("s").set({})
    with (
        patch.object(_Collection, "list_documents", _list_documents, create=True),
        patch("opteryx_catalog.opteryx_catalog.send_webhook"),
    ):
        yield catalog


def _list_documents(collection):
    return [
        ref
        for ref in collection._docs.values()
        if ref._exists or any(list(held.stream()) for held in ref._subcollections.values())
    ]


@pytest.fixture
def jobs():
    """The statements submitted, in order."""
    sent = []

    def post(payload):
        sent.append(payload["sql_text"])
        return {"execution_id": f"x{len(sent)}"}

    with patch.object(trigger_firing, "_post_job", side_effect=post):
        yield sent


def task(catalog, name="s.consume", sql=WINDOWED):
    catalog.create_task(name, sql=sql, author="alice", writes=["ws.s.out"])


def on_commit(catalog, source="s.src", target="s.consume"):
    catalog.create_trigger(
        source,
        "t",
        target_task=target,
        kind="task",
        author="alice",
        minimum_interval_seconds=0,
    )


def commit(catalog, order, table=TABLE, **kwargs):
    parent = version(order - 1, table) if order > 1 else None
    catalog.external_table_committed(
        "s.src", version(order, table), parent=parent, author="bob", **kwargs
    )


def succeeded(catalog, order):
    """What worker.opteryx reports: the snapshot id in the statement, and nothing else."""
    catalog.mark_task_fired("s.consume", "succeeded", window_to=version(order).snapshot_id)


def window(catalog):
    record = catalog.get_task("s.consume")
    return record["last-window-to"], record["last-window-to-order"]


def record(catalog, name):
    return catalog._external_tables_collection("s").document(name).get()


def using(parent, current):
    return f"EXECUTE ws.s.consume USING {parent} AS parent_version, {current} AS current_version"


# ── where the records are ─────────────────────────────────────────────────────


def test_a_listing_refresh_leaves_triggers_and_views_alone(catalog):
    client = catalog.firestore_client
    listing = [("s", "src"), ("s", "mv")]
    with patch("opteryx_catalog.stub_projection.time.time", return_value=1):
        sync_stub_datasets(client, "ws", listing)
        catalog.create_materialized_view("s.mv", "SELECT 1 FROM ws.s.src", ["ws.s.src"], "alice")
        # listed with more detail, then not listed at all
        sync_stub_datasets(client, "ws", [("s", "src", {"statistics": {"rows": 2}}), ("s", "mv")])
        sync_stub_datasets(client, "ws", [])

    assert catalog.get_materialized_view("s.mv")["source-tables"] == ["ws.s.src"]
    assert [t["target-view"] for t in catalog.list_triggers("s.src")] == ["ws.s.mv"]
    assert list(catalog._datasets_collection("s").stream()) == []


def test_a_workspace_that_is_not_bound_keeps_its_records_on_its_datasets(catalog):
    catalog._catalog_ref.document("$properties").update({"catalog": None})
    catalog.get_workspace_properties()
    task(catalog)
    with pytest.raises(DatasetNotFound):
        on_commit(catalog)
    catalog._dataset_doc_ref("s", "src").set({"name": "src"})
    on_commit(catalog)
    assert not record(catalog, "src").exists
    assert catalog.list_trigger_holders("s") == ["src"]


def test_a_long_lived_handle_follows_a_change_of_binding(catalog):
    assert catalog.tables_are_external
    catalog._catalog_ref.document("$properties").update({"catalog": None})
    catalog.get_workspace_properties()
    assert not catalog.tables_are_external


# ── materialized views ────────────────────────────────────────────────────────


def test_a_commit_refreshes_the_views_that_read_the_table(catalog, jobs):
    catalog.create_materialized_view("s.mv", "SELECT 1 FROM ws.s.src", ["ws.s.src"], "alice")
    assert catalog.list_materialized_views("s") == ["mv"]
    trigger = catalog.list_triggers("s.src")[0]["name"]
    catalog.set_trigger_minimum_interval("s.src", trigger, 0, author="alice")
    commit(catalog, 1)
    assert jobs == ["REFRESH MATERIALIZED VIEW ws.s.mv"]
    commit(catalog, 2, user_created=False)
    assert len(jobs) == 1, "housekeeping refreshes nothing"
    catalog.mark_materialized_view_refreshed("s.mv", "succeeded")
    assert catalog.get_materialized_view("s.mv")["last-refresh-status"] == "succeeded"


def test_redefining_a_view_moves_its_triggers(catalog):
    catalog.create_materialized_view("s.mv", "SELECT 1", ["ws.s.src", "ws.s.old"], "alice")
    catalog.create_materialized_view(
        "s.mv", "SELECT 2", ["ws.s.src", "ws.s.new"], "alice", update_if_exists=True
    )
    assert catalog.get_materialized_view("s.mv")["sql"] == "SELECT 2"
    assert [len(catalog.list_triggers(f"s.{n}")) for n in ("src", "old", "new")] == [1, 0, 1]


def test_a_view_can_be_listened_to_suspended_and_given_an_owner(catalog):
    catalog.create_materialized_view("s.mv", "SELECT 1", ["ws.s.src"], "alice")
    catalog.add_listener("s.mv", "carol")
    assert [row["user"] for row in catalog.list_listeners("s.mv")] == ["carol"]
    catalog.set_materialized_view_suspended("s.mv", True, author="alice")
    assert catalog.get_materialized_view("s.mv")["suspended-by"] == "alice"
    catalog.set_materialized_view_owner("s.mv", "dave", author="alice")
    assert catalog.list_triggers("s.src")[0]["runs-as"] == "dave"


def test_a_table_a_view_reads_cannot_be_dropped(catalog):
    catalog.create_materialized_view("s.mv", "SELECT 1", ["ws.s.src"], "alice")
    with pytest.raises(MaterializedViewError):
        catalog.refuse_drop_of_external_table("s.src")
    catalog.drop_materialized_view("s.mv", author="alice")
    catalog.refuse_drop_of_external_table("s.src")
    assert not record(catalog, "mv").exists
    assert catalog.list_triggers("s.src") == []


def test_a_table_is_renamed_only_when_nothing_names_it(catalog):
    task(catalog)
    on_commit(catalog)
    with pytest.raises(MaterializedViewError, match="triggers"):
        catalog.refuse_rename_of_external_table("s.src", "s.new")
    catalog.create_materialized_view("s.mv", "SELECT 1", ["ws.s.other"], "alice")
    with pytest.raises(MaterializedViewError, match="materialized view"):
        catalog.refuse_rename_of_external_table("s.mv", "s.new")
    with pytest.raises(NameInUse, match="task"):
        catalog.refuse_rename_of_external_table("s.plain", "s.consume")
    catalog.refuse_rename_of_external_table("s.plain", "s.new")


def test_a_renamed_table_leaves_no_record_under_its_old_name(catalog):
    task(catalog)
    on_commit(catalog)
    (trigger,) = catalog.list_triggers("s.src")
    catalog.drop_trigger("s.src", trigger["name"], author="alice")
    assert record(catalog, "src").exists
    catalog.refuse_rename_of_external_table("s.src", "s.new")
    catalog.external_table_renamed("s.src")
    assert not record(catalog, "src").exists


def test_a_dropped_table_leaves_nothing_for_the_next_one_of_its_name(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    catalog.external_table_dropped("s.src", author="alice")
    commit(catalog, 1)
    assert jobs == []
    assert catalog.get_task("s.consume")["trigger"] is None, "the task can be fired again"
    on_commit(catalog, source="s.other")


# ── task windows ──────────────────────────────────────────────────────────────


def test_a_window_is_the_commit_and_the_one_before(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 1)
    commit(catalog, 2)
    assert jobs == [using(1, 9_999), using(9_999, 9_998)]


def test_a_later_version_is_not_taken_for_one_already_consumed(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 1)
    succeeded(catalog, 1)
    commit(catalog, 2)
    assert jobs[-1] == using(9_999, 9_998)
    assert window(catalog) == (9_999, 1)


def test_a_window_reaches_back_over_a_run_that_failed(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 1)
    succeeded(catalog, 1)
    commit(catalog, 2)
    catalog.mark_task_fired("s.consume", "failed")
    commit(catalog, 3)
    assert jobs[-1] == using(9_999, 9_997), "from the last success, not from commit 2"


def test_a_commit_already_consumed_is_not_run_again(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 1)
    commit(catalog, 2)
    succeeded(catalog, 2)
    commit(catalog, 1)  # reported late
    assert len(jobs) == 2
    assert catalog.get_task("s.consume")["last-fired-status"] == "superseded"


def test_runs_that_finish_out_of_order_do_not_move_the_window_back(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    for order in (1, 2, 3):
        commit(catalog, order)
    succeeded(catalog, 2)
    succeeded(catalog, 1)
    assert window(catalog) == (9_998, 2)
    succeeded(catalog, 3)
    assert window(catalog) == (9_997, 3)


def test_an_older_window_noted_late_does_not_move_it_back(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 2)
    succeeded(catalog, 2)
    catalog.note_task_window("s.consume", version(1))
    succeeded(catalog, 1)
    assert window(catalog) == (9_998, 2)


def test_a_version_whose_order_was_not_kept_does_not_move_the_window(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 1)
    succeeded(catalog, 1)
    catalog.mark_task_fired("s.consume", "succeeded", window_to=4)
    assert window(catalog) == (9_999, 1)


def test_the_window_starts_again_when_the_table_is_another_one(catalog, jobs):
    """Sequence numbers count from one in every table, so a table made again under the name
    of one at version 50 would have its first 50 commits taken for consumed."""
    task(catalog)
    on_commit(catalog)
    commit(catalog, 50)
    succeeded(catalog, 50)
    catalog.external_table_committed("s.src", version(1, "other"), author="bob")
    assert jobs[-1] == using(1, 9_999)
    assert catalog.head_version("s.src") == version(1, "other")
    succeeded(catalog, 1)
    assert window(catalog) == (9_999, 1)


def test_redefining_a_task_keeps_its_window(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 1)
    succeeded(catalog, 1)
    commit(catalog, 2)
    catalog.alter_task_statement("s.consume", WINDOWED + " LIMIT 1", author="alice")
    assert window(catalog) == (9_999, 1)
    succeeded(catalog, 2)
    assert window(catalog) == (9_998, 2)


def test_the_order_is_noted_before_the_run_is_submitted(catalog):
    task(catalog)
    on_commit(catalog)

    def finished_already(payload):
        succeeded(catalog, 1)
        return {"execution_id": "x"}

    with patch.object(trigger_firing, "_post_job", side_effect=finished_already):
        commit(catalog, 1)
    assert window(catalog) == (9_999, 1)


# ── schedules, signals and runs by hand ───────────────────────────────────────


def test_a_schedule_is_windowed_up_to_the_last_commit(catalog, jobs):
    task(catalog)
    catalog.note_external_head("s.src", version(4))
    with patch("opteryx_catalog.opteryx_catalog.time.time", return_value=0):
        catalog.create_trigger(
            "s.consume",
            "hourly",
            target_task="s.consume",
            kind="task",
            author="alice",
            holder_kind="task",
            event_kind="schedule",
            schedule="0 * * * *",
            window_source="s.src",
            minimum_interval_seconds=0,
        )
    due = [("ws", "s", "consume", "hourly", catalog.list_triggers("s.consume", "task")[0])]

    def tick(hour):
        due[0][4]["next-due-at-ms"] = hour * 3_600_000
        with patch.object(trigger_firing, "_due_schedule_triggers", return_value=due):
            fire_due_schedules(
                catalog.firestore_client, hour * 3_600_000, catalog_factory=lambda _: catalog
            )

    tick(1)
    assert jobs == [using(1, 9_996)]
    succeeded(catalog, 4)
    tick(2)
    assert len(jobs) == 1, "nothing new"
    commit(catalog, 5)
    commit(catalog, 6)
    tick(3)
    assert jobs[1:] == [using(9_996, 9_994)]


def test_a_run_by_hand_takes_everything_since_the_last_success(catalog, jobs):
    task(catalog)
    on_commit(catalog)
    commit(catalog, 1)
    succeeded(catalog, 1)
    commit(catalog, 2)
    commit(catalog, 3)
    assert fire_trigger(catalog, "s.src", "t", "alice")["status"] == "enqueued"
    assert jobs[-1] == using(9_999, 9_997)


def test_the_head_does_not_move_back(catalog):
    catalog.note_external_head("s.src", version(3))
    commit(catalog, 2)
    assert catalog.head_version("s.src") == version(3)


# ── what must not reach the commit ────────────────────────────────────────────


def test_a_failure_to_fire_never_reaches_the_commit(catalog):
    task(catalog)
    on_commit(catalog)
    with (
        patch.object(OpteryxCatalog, "_note_external_head", side_effect=RuntimeError("down")),
        patch("opteryx_catalog.opteryx_catalog._alert") as alert,
    ):
        commit(catalog, 1)
    assert alert.call_count == 1


def test_a_table_with_no_record_is_left_without_one(catalog, jobs):
    commit(catalog, 1)
    assert not record(catalog, "src").exists
    assert jobs == []


# ── the namespace and the workspace ───────────────────────────────────────────


def test_a_collection_holding_a_definition_says_so(catalog):
    assert not catalog.collection_holds_definitions("s")
    task(catalog)
    assert catalog.collection_holds_definitions("s")


def test_unlinking_leaves_no_task_view_or_trigger_behind(catalog):
    task(catalog)
    on_commit(catalog)
    catalog.create_view("s.v", "SELECT 1", author="alice")
    catalog.create_materialized_view("s.mv", "SELECT 1", ["ws.s.src"], "alice")
    collection = catalog._collection_ref("s")
    catalog._unlink_bound_workspace(author="alice")

    left = {
        name: [doc.id for doc in collection.collection(name).stream()]
        for name in ("tasks", "views", EXTERNAL_TABLES_SUBCOLLECTION)
    }
    assert left == {"tasks": [], "views": [], EXTERNAL_TABLES_SUBCOLLECTION: []}
    held = collection.collection(EXTERNAL_TABLES_SUBCOLLECTION).document("src")
    assert list(held.collection("triggers").stream()) == []
    with pytest.raises(TaskNotFound):
        catalog.get_task("s.consume")


def test_the_integrity_check_reads_the_records(catalog):
    from opteryx_catalog.integrity import audit_workspace

    task(catalog)
    on_commit(catalog)
    catalog.create_materialized_view("s.mv", "SELECT 1", ["ws.s.src"], "alice")
    assert audit_workspace(catalog.firestore_client, "ws") == []
    catalog.drop_task("s.consume", author="alice")
    trigger = catalog._mv_trigger_name("ws.s.mv")
    catalog.drop_trigger("s.src", trigger, author="alice")
    kinds = {f["kind"] for f in audit_workspace(catalog.firestore_client, "ws")}
    assert kinds == {"dangling-trigger", "missing-source-trigger"}


# ── the listing, kept as Opteryx writes ───────────────────────────────────────


def external(rows="3", at=1_000, columns=("id",), snapshot=True, description=None, **summary):
    """A table as its commit left it, with the metadata document's own attributes."""
    fields = [SimpleNamespace(source_id=1, direction="asc", transform="identity")]
    return SimpleNamespace(
        schema=lambda: SimpleNamespace(
            columns=[
                SimpleNamespace(id=i, name=name, type="BIGINT", nullable=False)
                for i, name in enumerate(columns, start=1)
            ]
        ),
        metadata=SimpleNamespace(
            current_snapshot=lambda: (
                SimpleNamespace(summary={"total-records": rows, "total-data-files": "2", **summary})
                if snapshot
                else None
            ),
            last_updated_ms=at,
            sort_orders=[SimpleNamespace(order_id=7, fields=fields)],
            default_sort_order_id=7,
            partition_specs=[SimpleNamespace(spec_id=0, fields=[SimpleNamespace(name="day")])],
            default_spec_id=0,
            description=description,
        ),
    )


def listed(catalog, name="src"):
    found = catalog._dataset_doc_ref("s", name).get()
    return found.to_dict() if found.exists else None


def bind(catalog, count):
    """Bound, with a listing last counted at `count`."""
    binding = {"kind": "iceberg", "listing-count": count}
    catalog._catalog_ref.document("$properties").set({"owner": "alice", "catalog": binding})


def recounted(catalog):
    """The count written since, or None. The stand-in keeps a field path as one key."""
    properties = catalog._catalog_ref.document("$properties").get().to_dict()
    return properties.get("catalog.`listing-count`")


def test_a_write_lists_the_table_as_it_left_it(catalog):
    bind(catalog, 1)
    catalog.external_table_changed("s.src", external(description="Events"))
    assert listed(catalog) == {
        "workspace": "ws",
        "collection": "s",
        "name": "src",
        "external-catalog": True,
        "schema": [{"id": 1, "name": "id", "type": "BIGINT", "nullable": False}],
        "statistics": {"row-count": 3, "data-file-count": 2},
        "timestamp-ms": 1_000,
        "sort-orders": [
            {
                "order-id": 7,
                "fields": [
                    {"source-id": 1, "direction": "asc", "name": "id", "transform": "identity"}
                ],
            }
        ],
        "partition-columns": ["day"],
        "description": "Events",
    }
    assert recounted(catalog) == 2

    catalog.external_table_changed("s.src", external(rows="9", at=2_000, columns=("id", "v")))
    assert listed(catalog)["statistics"]["row-count"] == 9
    assert [column["name"] for column in listed(catalog)["schema"]] == ["id", "v"]


def test_a_table_already_listed_is_not_counted_again(catalog):
    catalog.external_table_changed("s.src", external())
    bind(catalog, 1)
    catalog.external_table_changed("s.src", external(rows="9", at=2_000))
    assert recounted(catalog) is None


def test_rows_removed_by_delete_files_are_not_counted(catalog):
    catalog.external_table_changed("s.src", external(rows="9", **{"total-position-deletes": "2"}))
    assert listed(catalog)["statistics"]["row-count"] == 7


def test_an_older_version_reported_late_does_not_replace_a_newer_one(catalog):
    catalog.external_table_changed("s.src", external(rows="9", at=2_000))
    catalog.external_table_changed("s.src", external(rows="3", at=1_000))
    assert listed(catalog)["statistics"]["row-count"] == 9


def test_a_table_with_no_rows_yet_is_listed(catalog):
    catalog.external_table_changed("s.src", external(snapshot=False))
    assert "statistics" not in listed(catalog)
    assert listed(catalog)["schema"]


def test_dropping_a_table_unlists_it(catalog):
    sync_stub_datasets(catalog.firestore_client, "ws", [("s", "src"), ("s", "other")])
    bind(catalog, 2)
    # It has no record: nothing but the listing says it was ever there.
    catalog.external_table_dropped("s.src", author="alice")
    assert listed(catalog) is None
    assert listed(catalog, "other")
    assert recounted(catalog) == 1


def test_renaming_a_table_moves_its_listing(catalog):
    catalog.external_table_changed("s.src", external(description="Events"))
    before = listed(catalog)
    catalog.external_table_renamed("s.src", "s.dst", author="alice")
    assert listed(catalog) is None
    assert listed(catalog, "dst") == {**before, "name": "dst"}


def test_a_listing_that_cannot_be_written_does_not_fail_the_write(catalog):
    with patch("opteryx_catalog.opteryx_catalog.list_table", side_effect=RuntimeError("down")):
        catalog.external_table_changed("s.src", external())
    assert listed(catalog) is None


def test_a_workspace_bound_to_nothing_gains_no_listing(catalog):
    catalog._catalog_ref.document("$properties").set({"owner": "alice"})
    catalog.external_table_changed("s.src", external())
    assert listed(catalog) is None


def test_a_dataset_of_our_own_is_never_overwritten_or_removed(catalog):
    own = {"name": "src", "location": "gs://ours"}
    catalog._dataset_doc_ref("s", "src").set(own)
    catalog.external_table_changed("s.src", external())
    catalog._unlist_external_table("s", "src")
    assert listed(catalog) == own
