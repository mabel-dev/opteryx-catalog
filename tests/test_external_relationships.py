"""Relationships and descriptions of tables in the catalog a workspace is bound to.

The relationships are kept here, on the table's `external-tables` record, which a refresh of
the listing leaves alone. The description is the bound catalog's own; the listing repeats it.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from test_declared_relationships import _catalog
from test_declared_relationships import _Collection
from test_declared_relationships import _DocRef

from opteryx_catalog.exceptions import ConstraintNotFound
from opteryx_catalog.stub_projection import RETAIN_DETAIL
from opteryx_catalog.stub_projection import sync_stub_datasets


def _update(reference, data):
    if not reference._exists:
        raise KeyError(reference.id)
    for path, value in data.items():
        if "`" not in path:  # the listing's stamp on `$properties` is not under test
            reference._data[path] = value


@pytest.fixture
def catalog():
    catalog = _catalog()
    catalog._catalog_ref.document("$properties").set({"catalog": {"kind": "iceberg"}})
    for collection in ("helpdesk", "crm"):
        catalog._catalog_ref.document(collection).set({})
    with (
        patch.object(_DocRef, "update", _update, create=True),
        patch.object(
            _Collection,
            "list_documents",
            lambda held: [ref for ref in held._docs.values() if ref._exists],
            create=True,
        ),
    ):
        yield catalog


def declare(catalog, near="helpdesk.tickets", far="crm.customers", name="fk", column="customer"):
    catalog.declare_relationship(near, name, column, far, "id", "many-to-one", author="alice")


def record(catalog, identifier):
    collection, name = identifier.split(".")
    return catalog._external_tables_collection(collection).document(name)


def listed(catalog, identifier):
    collection, name = identifier.split(".")
    return catalog._dataset_doc_ref(collection, name).get().to_dict()


def list_tables(catalog, *tables):
    sync_stub_datasets(catalog.firestore_client, "ws", [(*t.split("."), d) for t, d in tables])


def test_it_is_kept_apart_from_the_listing(catalog):
    declare(catalog)
    list_tables(catalog, ("helpdesk.tickets", {}))
    list_tables(catalog)
    (found,) = catalog.list_relationships("helpdesk.tickets")
    assert (found["name"], found["references-dataset"]) == ("fk", "customers")
    assert found == catalog.find_relationships_to("crm.customers")[0]
    assert catalog.list_workspace_relationships() == [found]
    assert not record(catalog, "crm.customers").get().exists, "only the near end needs one"


def test_a_name_is_used_once_and_can_be_dropped(catalog):
    declare(catalog)
    with pytest.raises(ValueError, match="already exists"):
        declare(catalog)
    assert catalog.drop_relationship("helpdesk.tickets", "fk", author="alice")
    assert catalog.list_relationships("helpdesk.tickets") == []
    with pytest.raises(ConstraintNotFound):
        catalog.drop_relationship("helpdesk.tickets", "fk", author="alice")


def test_a_dropped_table_breaks_what_pointed_at_it_and_takes_its_own(catalog):
    declare(catalog)
    declare(catalog, near="crm.customers", far="crm.regions", name="region", column="region")
    catalog.external_table_dropped("crm.regions", author="bob")  # it has no record
    assert catalog.list_relationships("crm.customers")[0]["status"] == "broken"
    catalog.external_table_dropped("crm.customers", author="bob")
    assert catalog.list_relationships("crm.customers") == []
    assert catalog.list_relationships("helpdesk.tickets")[0]["broken-reason"] == "dataset-dropped"


def test_a_dropped_column_breaks_both_directions(catalog):
    declare(catalog)
    through = catalog.relationships_through_column("crm.customers", "id")
    assert [row["inbound"] for row in through] == [True]
    catalog.break_relationships_through_column("crm.customers", "id", author="bob")
    assert catalog.list_relationships("helpdesk.tickets")[0]["status"] == "broken"


def test_a_renamed_table_keeps_them_in_both_directions(catalog):
    declare(catalog)
    declare(catalog, near="crm.customers", far="crm.regions", name="region", column="region")
    declare(catalog, near="crm.customers", far="crm.customers", name="parent", column="parent")
    catalog.external_table_renamed("crm.customers", "helpdesk.clients", author="bob")

    assert catalog.list_relationships("crm.customers") == []
    assert not record(catalog, "crm.customers").get().exists
    mine = {row["name"]: row for row in catalog.list_relationships("helpdesk.clients")}
    assert set(mine) == {"region", "parent"}
    assert all((r["collection"], r["dataset"]) == ("helpdesk", "clients") for r in mine.values())
    pointing = {row["name"] for row in catalog.find_relationships_to("helpdesk.clients")}
    assert pointing == {"fk", "parent"}
    assert catalog.find_relationships_to("crm.customers") == []


def test_a_renamed_table_with_none_gets_no_record(catalog):
    catalog.external_table_renamed("crm.customers", "crm.clients", author="bob")
    catalog.external_table_renamed("crm.customers")  # as an older engine calls it
    assert list(catalog._external_tables_collection("crm").stream()) == []


def test_a_failure_to_follow_is_not_the_statements(catalog):
    declare(catalog)
    with patch.object(catalog, "find_relationships_to", side_effect=RuntimeError("no index")):
        catalog.external_table_renamed("helpdesk.tickets", "helpdesk.cases", author="bob")
        catalog.external_table_dropped("crm.customers", author="bob")
    assert [r["name"] for r in catalog.list_relationships("helpdesk.cases")] == ["fk"]


def test_unlinking_takes_them(catalog):
    declare(catalog)
    held = record(catalog, "helpdesk.tickets")
    catalog._delete_external_record(held)
    assert catalog.list_workspace_relationships() == []


def test_a_workspace_that_is_not_bound_keeps_them_on_its_datasets(catalog):
    catalog._catalog_ref.document("$properties").set({"owner": "alice"})
    for name in ("tickets", "customers"):
        catalog._dataset_doc_ref("helpdesk", name).set({"name": name})
    declare(catalog, far="helpdesk.customers")
    held = catalog._dataset_doc_ref("helpdesk", "tickets").collection("relationships")
    assert [doc.id for doc in held.stream()] == ["fk"]
    assert list(catalog._external_tables_collection("helpdesk").stream()) == []


def test_the_listing_carries_a_description(catalog):
    list_tables(catalog, ("crm.customers", {"description": "People"}))
    assert listed(catalog, "crm.customers")["description"] == "People"
    list_tables(catalog, ("crm.customers", {RETAIN_DETAIL: True}))
    assert listed(catalog, "crm.customers")["description"] == "People"

    catalog.external_table_described("crm.customers", "Everyone we sell to")
    assert listed(catalog, "crm.customers")["description"] == "Everyone we sell to"
    catalog.external_table_described("crm.customers", "")
    assert listed(catalog, "crm.customers")["description"] is None
    list_tables(catalog, ("crm.customers", {}))
    assert "description" not in listed(catalog, "crm.customers")


def test_describing_a_table_the_listing_lacks_lists_nothing(catalog):
    catalog.external_table_described("crm.customers", "People")
    assert not catalog._dataset_doc_ref("crm", "customers").get().exists
