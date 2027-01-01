"""scripts/swap_workspace.py, over an in-memory Firestore the real catalog writes to."""

import datetime
import re
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from opteryx_catalog import OpteryxCatalog
from opteryx_catalog.catalog.metastore import TableVersion

sys.path.insert(0, str(Path(__file__).parent.parent / "scripts"))

import swap_workspace as swap


class Reference:
    def __init__(self, store, path):
        self.store, self.path = store, path
        self.id = path.rsplit("/", 1)[-1]

    def collection(self, name):
        return Group(self.store, f"{self.path}/{name}")

    def get(self, *_, **__):
        return Snapshot(self, self.store.documents.get(self.path))

    def set(self, data, merge=False):
        held = self.store.documents.get(self.path) or {}
        self.store.documents[self.path] = {**held, **data} if merge else dict(data)

    def update(self, data):
        self.store.documents[self.path].update(data)

    def delete(self):
        self.store.documents.pop(self.path, None)


class Snapshot:
    def __init__(self, reference, data):
        self.reference, self.id = reference, reference.id
        self.data, self.exists = data, data is not None

    def to_dict(self):
        return None if self.data is None else swap._unpack(swap._pack(self.data))


class Group:
    """A collection: its own documents, or with `deep` everything below it."""

    def __init__(self, store, path, deep=False):
        self.store, self.path, self.deep, self.id = store, path, deep, path

    def document(self, name):
        return Reference(self.store, f"{self.path}/{name}")

    def recursive(self):
        return Group(self.store, self.path, deep=True)

    def stream(self, **_):
        for path in sorted(self.store.documents):
            rest = path.removeprefix(f"{self.path}/")
            if rest != path and (self.deep or "/" not in rest):
                yield Reference(self.store, path).get()

    def list_documents(self):
        deep = {p[len(self.path) + 1 :].split("/")[0] for p in self.store.documents
                if p.startswith(f"{self.path}/")}  # fmt: skip
        return [self.document(name) for name in sorted(deep)]


class Named:
    def __init__(self, found):
        self.found = found

    def where(self, filter):
        wanted = (filter.field_path.strip("`"), filter.value)
        return Named([d for d in self.found if (d.data or {}).get(wanted[0]) == wanted[1]])

    def stream(self):
        return self.found


class Writes:
    _read_only, _max_attempts, _id = False, 1, b"t"

    def __init__(self, store):
        self.store, self.writes = store, []

    def set(self, reference, data, merge=False):
        self.writes.append(lambda: reference.set(data, merge))

    def update(self, reference, data):
        self.writes.append(lambda: reference.update(data))

    def delete(self, reference):
        self.writes.append(reference.delete)

    def commit(self):
        self.store.commits += 1
        if self.store.dies_at == self.store.commits:
            raise ConnectionError("cut off before the commit")
        for write in self.writes:
            write()
        self.writes = []
        if self.store.dies_after == self.store.commits:
            raise ConnectionError("cut off after the commit")

    _commit = commit

    def _begin(self, **_):
        pass

    def _clean_up(self):
        self.writes = []

    _rollback = _clean_up


class Store:
    def __init__(self):
        self.documents, self.commits, self.dies_at, self.dies_after = {}, 0, None, None

    def collection(self, name):
        return Group(self, name)

    def collections(self):
        return [Group(self, name) for name in sorted({p.split("/")[0] for p in self.documents})]

    def document(self, path):
        return Reference(self, path)

    def collection_group(self, name):
        paths = [p for p in sorted(self.documents) if p.split("/")[-2] == name]
        return Named([Reference(self, path).get() for path in paths])

    def get_all(self, references):
        return [reference.get() for reference in references]

    def batch(self):
        return Writes(self)

    transaction = batch

    def of(self, workspace):
        return {p: d for p, d in self.documents.items() if p.startswith(f"{workspace}/")}


OPEN = {"principal": "anonymous", "role": "reader", "pattern": "public.*"}


def handle(store, workspace):
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace, catalog.io, catalog.firestore_client = workspace, None, store
    catalog._catalog_ref = store.collection(workspace)
    return catalog


def table(store, workspace, name, **data):
    collection, leaf = name.split(".")
    store.document(f"{workspace}/{collection}").set({"name": collection}, merge=True)
    store.document(f"{workspace}/{collection}/datasets/{leaf}").set(
        {"name": leaf, "collection": collection, "workspace": workspace, **data}
    )


def fill(catalog, author):
    """What both workspaces hold: a view, a materialized view and a scheduled task."""
    ws = catalog.workspace
    catalog.create_view("sec.recent", f"SELECT * FROM {ws}.sec.nvd", author=author)
    if not catalog.tables_are_external:
        table(catalog.firestore_client, ws, "sec.counts")
    catalog.create_materialized_view(
        "sec.counts", f"SELECT COUNT(*) FROM {ws}.sec.nvd", [f"{ws}.sec.nvd"], author=author
    )
    catalog.create_task(
        "sec.merge",
        f'MERGE INTO "{ws}".sec.nvd USING {ws}.sec.staged ON 1 = 1',
        author=author,
        writes=[f"{ws}.sec.nvd"],
    )
    catalog.create_trigger(
        "sec.staged", "on_staged", kind="task", target_task=f"{ws}.sec.merge", author=author
    )


@pytest.fixture
def store():
    store = Store()
    with (
        patch("opteryx_catalog.opteryx_catalog.send_webhook"),
        patch("opteryx_catalog.opteryx_catalog.emit_audit"),
    ):
        for workspace in ("public", "public_iceberg", "elsewhere"):
            settings = {"owner": "house", "egress_protection": False, "billing-account-id": "b1"}
            if workspace == "public_iceberg":
                settings |= {"owner": "justin", "writes": True}
                settings["google-service-account"] = "ws-1@p.iam.gserviceaccount.com"
                settings["catalog"] = {"kind": "iceberg", "warehouse": "public_iceberg"}
            store.document(f"{workspace}/$properties").set(settings)
        store.document("public/$policies/access/1").set(OPEN)
        store.document("public/$billing/billing-account/current").set({"workspace": "public"})
        store.document("public/$secrets/items/s").set({"nonce": b"\x00\xff"})
        for workspace in ("public", "public_iceberg"):
            for name in ("sec.nvd", "sec.staged"):
                table(store, workspace, name, schema=[{"name": "public", "type": "BOOLEAN"}])
            fill(handle(store, workspace), "xb500" if workspace == "public" else "justin")
        store.document("public/sec/datasets/nvd/snapshots/1").set(
            {"at": datetime.datetime(2026, 12, 31, tzinfo=datetime.UTC)}
        )
        table(store, "elsewhere", "mart.cves")
        handle(store, "public").add_listener("sec.merge", "ann@example.com")
        store.commits = 0
        yield store


def run(store, *arguments):
    with patch.object(swap, "connect", lambda *_: store):
        return swap.main([str(argument) for argument in arguments])


def plan(store, folder, *more):
    where = ("--project", "p", "--database", "d", "--from", "public_iceberg", "--to", "public")
    return run(store, "plan", *where, "--dir", folder, *more)


def apply(store, folder):
    return run(store, "apply", "--dir", folder, "--confirm", "public")


def undo(store, folder, *more):
    return run(store, "undo", "--dir", folder, "--confirm", "public", *more)


def copy_of(store):
    return swap._unpack(swap._pack(store.documents))


def test_a_plan_changes_nothing(store, tmp_path, capsys):
    before = copy_of(store)
    assert plan(store, tmp_path / "p") == 0, capsys.readouterr().out
    assert store.documents == before and store.commits == 0
    said = capsys.readouterr().out
    assert "SELECT * FROM public.sec.nvd" in said and "STOPS" not in said
    assert (tmp_path / "p" / "plan.json.gz").stat().st_mode & 0o077 == 0


def test_the_swap(store, tmp_path):
    kept = {p: d for p, d in copy_of(store).items() if p.startswith("public/$")}
    others = store.of("elsewhere")
    assert plan(store, tmp_path / "p") == 0
    assert apply(store, tmp_path / "p") == 0

    assert store.of("public_iceberg") == {} and store.of("elsewhere") == others
    properties = store.documents["public/$properties"]
    assert properties["owner"] == "house" and properties["writes"] is True
    assert properties["google-service-account"] == "ws-1@p.iam.gserviceaccount.com"
    # The connection is not this workspace's name, whatever it happens to be called.
    assert properties["catalog"] == {"kind": "iceberg", "warehouse": "public_iceberg"}
    for path in kept.keys() - {"public/$properties"}:
        assert store.documents[path] == kept[path]
    documents = {p: d for p, d in store.of("public").items() if p != "public/$properties"}
    assert "public_iceberg" not in repr(documents)
    assert not any("/snapshots/" in path for path in documents)

    public = handle(store, "public")
    assert public.tables_are_external
    assert public.get_task("sec.merge")["sql"].startswith(
        'MERGE INTO "public".sec.nvd USING public.'
    )
    view = public._mv_trigger_name("public.sec.counts")
    triggers = {t["name"]: t for t in public.list_triggers("sec.nvd")}
    assert triggers.keys() == {view}
    assert triggers[view]["target-view"] == "public.sec.counts"
    assert triggers[view]["runs-as"] == "xb500"
    assert [x["user"] for x in public.list_listeners("sec.merge")] == ["ann@example.com"]


def test_a_commit_afterwards_starts_what_it_did_before(store, tmp_path):
    plan(store, tmp_path / "p")
    apply(store, tmp_path / "p")
    jobs = []
    with (
        patch("opteryx_catalog.trigger_firing.firing_enabled", lambda: True),
        patch(
            "opteryx_catalog.trigger_firing._post_job",
            side_effect=lambda payload: jobs.append(payload["sql_text"]) or {"execution_id": "1"},
        ),
    ):
        public = handle(store, "public")
        public.external_table_committed("sec.staged", TableVersion(9, 2, "t"), author="pi")
        public.external_table_committed("sec.nvd", TableVersion(8, 2, "t"), author="pi")
    assert any(job.startswith("EXECUTE public.sec.merge") for job in jobs)
    assert "REFRESH MATERIALIZED VIEW public.sec.counts" in jobs


def test_undo_puts_every_document_back(store, tmp_path):
    before = copy_of(store)
    plan(store, tmp_path / "p")
    apply(store, tmp_path / "p")
    store.document("public/$policies/access/2").set({"principal": "new"})
    assert undo(store, tmp_path / "p") == 0
    # A grant made since is not the swap's to take away.
    assert store.documents == before | {"public/$policies/access/2": {"principal": "new"}}
    assert apply(store, tmp_path / "p") == 1


def test_finishing_leaves_alone_what_was_already_written(store, tmp_path, monkeypatch):
    monkeypatch.setattr(swap, "MAX_BATCH_WRITES", 1)
    plan(store, tmp_path / "p")
    path = "public/sec/external-tables/staged/triggers/on_staged"
    commit = Writes.commit

    def cut_off_once_there(self):
        commit(self)
        if path in store.documents and "last-seen" not in store.documents[path]:
            store.dies_at = store.commits + 1

    monkeypatch.setattr(Writes, "commit", cut_off_once_there)
    with pytest.raises(ConnectionError):
        apply(store, tmp_path / "p")
    store.dies_at = None
    store.documents[path]["last-seen"] = 1  # live again, so it may have fired
    assert apply(store, tmp_path / "p") == 0
    assert store.documents[path]["last-seen"] == 1


@pytest.mark.parametrize("when", ["dies_at", "dies_after"])
def test_cut_off_anywhere_it_can_be_finished_or_undone(store, tmp_path, monkeypatch, when):
    monkeypatch.setattr(swap, "MAX_BATCH_WRITES", 3)
    before = copy_of(store)
    plan(store, tmp_path / "whole")
    apply(store, tmp_path / "whole")
    after, batches = copy_of(store), store.commits
    assert batches > 8
    for batch in range(1, batches + 1):
        for finish in (True, False):
            store.documents, store.commits = swap._unpack(swap._pack(before)), 0
            folder = tmp_path / f"{batch}{finish}"
            setattr(store, when, None)
            assert plan(store, folder) == 0
            setattr(store, when, batch)
            with pytest.raises(ConnectionError):
                apply(store, folder)
            setattr(store, when, None)
            assert (apply if finish else undo)(store, folder) == 0
            assert store.documents == (after if finish else before)


def test_no_trigger_is_ever_in_both_workspaces(store, tmp_path, monkeypatch):
    monkeypatch.setattr(swap, "MAX_BATCH_WRITES", 1)
    plan(store, tmp_path / "p")
    commit = Writes.commit

    def watched(self):
        commit(self)
        new = [p for p in store.of("public") if "/external-tables/" in p and "/triggers/" in p]
        assert not new or not any("/triggers/" in p for p in store.of("public_iceberg"))

    monkeypatch.setattr(Writes, "commit", watched)
    assert apply(store, tmp_path / "p") == 0


def test_a_change_since_the_plan_stops_it(store, tmp_path, capsys):
    plan(store, tmp_path / "p")
    store.document("public/sec/datasets/nvd/snapshots/2").set({"n": 1})
    before = copy_of(store)
    assert apply(store, tmp_path / "p") == 1
    assert store.documents == before and "still writing" in capsys.readouterr().err


def test_the_wrong_name_confirms_nothing(store, tmp_path):
    plan(store, tmp_path / "p")
    before = copy_of(store)
    assert run(store, "apply", "--dir", tmp_path / "p", "--confirm", "public_iceberg") == 1
    assert store.documents == before


def missing(store):
    table(store, "public", "sec.kev")
    return "missing:sec.kev"


def forked(store):
    store.document("public/sec/datasets/nvd/forks/f").set({"fork": "elsewhere.mart.nvd"})
    return "fork:elsewhere.mart.nvd"


def named_elsewhere(store):
    path = "elsewhere/mart/views/v"
    store.document(path).set({"statement-id": "2"})
    store.document(f"{path}/statement/1").set({"sql": "SELECT * FROM public_iceberg.old.t"})
    store.document(f"{path}/statement/2").set({"sql": "SELECT * FROM public_iceberg.sec.nvd"})
    return f"foreign:{path}/statement/2"


def reads_the_old_one(store):
    path = "public_iceberg/sec/tasks/load/statement/1"
    store.document(path).set(
        {"sql": "INSERT INTO public_iceberg.sec.nvd SELECT * FROM public.sec.nvd"}
    )
    store.document("public_iceberg/sec/tasks/load").set({"statement-id": "1"})
    return f"names-public:{path}"


def said_another_way(store):
    path = "public_iceberg/sec/views/recent/statement/9"
    store.document(path).set({"sql": "SELECT 'from public_iceberg'"})
    return f"left:{path}"


def lost_trigger(store):
    store.document("public/sec/datasets/nvd/triggers/t").set(
        {"name": "t", "target-task": "public.sec.gone"}
    )
    return "trigger:sec.nvd/t"


def secret(store):
    store.document("public_iceberg/$secrets/items/s").set({"nonce": b"1"})
    return "secrets"


def unread(store):
    store.document("public/$policies/access/1").delete()
    return "policies"


@pytest.mark.parametrize(
    "spoil",
    [
        missing,
        forked,
        named_elsewhere,
        reads_the_old_one,
        said_another_way,
        lost_trigger,
        secret,
        unread,
    ],
)
def test_what_stops_it(store, tmp_path, capsys, spoil):
    name = spoil(store)
    before = copy_of(store)
    assert plan(store, tmp_path / "p") == 1
    names = re.findall(r"^ +--accept '(.+)'$", capsys.readouterr().out, re.MULTILINE)
    assert names == [name]
    assert apply(store, tmp_path / "p") == 1 and store.documents == before
    accepted = [word for n in names for word in ("--accept", n)]
    assert plan(store, tmp_path / "p", *accepted) == 0


def test_undo_is_refused_once_the_old_files_may_be_gone(store, tmp_path, monkeypatch):
    before = copy_of(store)
    plan(store, tmp_path / "p")
    apply(store, tmp_path / "p")
    (tmp_path / "p" / "started").write_text(str(time.time() - 21 * 3600))
    assert undo(store, tmp_path / "p") == 1
    assert undo(store, tmp_path / "p", "--files-kept") == 0 and store.documents == before


def test_a_collection_keeps_its_description(store, tmp_path):
    store.document("public/sec").update({"description": "Security"})
    plan(store, tmp_path / "p")
    apply(store, tmp_path / "p")
    assert store.documents["public/sec"]["description"] == "Security"


@pytest.mark.parametrize(
    ("was", "is_now", "becomes"),
    [
        ("one_to_one", "many_to_one", "one_to_one"),
        ("many_to_one", "many_to_one", "many_to_one"),
        ("many_to_one", "one_to_one", "one_to_one"),
    ],
)
@pytest.mark.parametrize("name", ["fk", "typed_afresh"])
def test_a_foreign_key_keeps_its_cardinality(store, tmp_path, capsys, name, was, is_now, becomes):
    def link(path, workspace, name, column, cardinality):
        row = {
            "name": name, "workspace": workspace, "collection": "sec", "dataset": "nvd",
            "column": column, "references-workspace": workspace, "references-collection": "sec",
            "references-dataset": "other", "references-column": "id", "cardinality": cardinality,
        }  # fmt: skip
        store.document(f"{workspace}/sec/{path}/nvd/relationships/{name}").set(row)

    link("datasets", "public", "fk", "cve", was)
    link("external-tables", "public_iceberg", name, "cve", is_now)
    link("external-tables", "public_iceberg", "another", "cwe", "many_to_one")
    assert plan(store, tmp_path / "p") == 0
    said = capsys.readouterr().out
    assert "LOST: 1 relationships" not in said
    assert (f"sec.nvd / {name} is one_to_one" in said) == (was == "one_to_one")
    apply(store, tmp_path / "p")
    at = "public/sec/external-tables/nvd/relationships"
    found = store.documents[f"{at}/{name}"]
    assert (found["cardinality"], found["references-workspace"]) == (becomes, "public")
    assert store.documents[f"{at}/another"]["cardinality"] == "many_to_one"


def test_unique_keys_are_carried_from_both(store, tmp_path, capsys):
    def key(workspace, path, table, name, column):
        row = {"name": name, "workspace": workspace, "collection": "sec", "dataset": table}
        place = f"{workspace}/sec/{path}/{table}/unique-keys/{name}"
        store.document(place).set({**row, "column": column})

    def link(name, column):
        store.document(f"public_iceberg/sec/external-tables/nvd/relationships/{name}").set(
            {
                "name": name,
                "workspace": "public_iceberg",
                "collection": "sec",
                "dataset": "nvd",
                "column": column,
                "references-workspace": "public_iceberg",
                "references-collection": "sec",
                "references-dataset": "other",
                "references-column": "id",
                "cardinality": "many_to_one",
                "origin": "asserted",
            }
        )

    key("public_iceberg", "external-tables", "nvd", "theirs", "cwe")
    key("public", "datasets", "nvd", "same_column", "cwe")
    key("public", "datasets", "nvd", "ours", "cve")
    key("public", "datasets", "nvd", "theirs_too", "score")
    link("theirs_too", "cwe")
    link("fk", "cve")
    assert plan(store, tmp_path / "p") == 0
    said = capsys.readouterr().out
    assert "unique key sec.nvd / ours is kept" in said
    assert "LOST: 1 unique keys, on sec.nvd" in said, "its name is a foreign key's"
    apply(store, tmp_path / "p")
    at = "public/sec/external-tables/nvd"
    held = {p.rsplit("/", 1)[1]: d for p, d in store.documents.items() if f"{at}/unique-keys/" in p}
    assert {name: d["column"] for name, d in held.items()} == {"theirs": "cwe", "ours": "cve"}
    assert {d["workspace"] for d in held.values()} == {"public"}
    links = {name: store.documents[f"{at}/relationships/{name}"] for name in ("fk", "theirs_too")}
    assert (links["fk"]["cardinality"], links["fk"]["cardinality-without-key"]) == (
        "one_to_one",
        "many_to_one",
    )
    assert links["theirs_too"]["cardinality"] == "many_to_one"


def test_losses_are_named(store, tmp_path, capsys):
    store.document("public/sec/datasets/nvd/relationships/r").set({"name": "r"})
    store.document("public/sec/datasets/nvd").update({"description": "CVEs"})
    plan(store, tmp_path / "p")
    said = capsys.readouterr().out
    assert "LOST: 1 relationships, on sec.nvd" in said
    assert "LOST: 1 table descriptions, on sec.nvd" in said


def test_names_are_changed_only_where_they_are_the_workspace():
    sql = 'SELECT a.public_iceberg.x, my_public_iceberg.y FROM PUBLIC_ICEBERG.s.t, "public_iceberg".s.u'
    assert swap.renamed(sql, "public_iceberg", "public") == (
        'SELECT a.public_iceberg.x, my_public_iceberg.y FROM public.s.t, "public".s.u'
    )
