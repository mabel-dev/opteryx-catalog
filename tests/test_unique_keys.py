"""Unique keys declared on a table's column, and what they make of its foreign keys.

`ALTER TABLE ... ADD CONSTRAINT ... UNIQUE (column) NOT ENFORCED`. Nothing checks one. A
foreign key on a column that has one is one-to-one.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from test_declared_relationships import _add_dataset
from test_declared_relationships import _catalog
from test_declared_relationships import _declare

from opteryx_catalog.exceptions import ConstraintNotFound
from opteryx_catalog.exceptions import DatasetNotFound

TICKETS = "helpdesk.tickets"


@pytest.fixture(params=["native", "external"])
def catalog(request):
    catalog = _catalog()
    for identifier in (TICKETS, "crm.customers"):
        if request.param == "native":
            _add_dataset(catalog, identifier)
        else:
            catalog._catalog_ref.document(identifier.split(".")[0]).set({})
    if request.param == "external":
        catalog._catalog_ref.document("$properties").set({"catalog": {"kind": "iceberg"}})
    return catalog


def key(catalog, name="uk", column="customer_ref", on=TICKETS):
    catalog.declare_unique_key(on, name, column, author="olive")


def drop(catalog, name="uk", **kwargs):
    return catalog.drop_relationship(TICKETS, name, author="olive", **kwargs)


def cardinality(catalog, on=TICKETS):
    (row,) = catalog.list_relationships(on)
    return row["cardinality"]


def test_a_key_is_listed_with_who_declared_it(catalog):
    key(catalog)
    (found,) = catalog.list_unique_keys(TICKETS)
    assert (found["name"], found["column"], found["asserted-by"]) == ("uk", "customer_ref", "olive")
    assert catalog.list_workspace_unique_keys() == [found]
    assert catalog.list_relationships(TICKETS) == [], "a key is not a relationship"


def test_a_key_needs_an_author_and_a_table(catalog):
    with pytest.raises(ValueError, match="author"):
        catalog.declare_unique_key(TICKETS, "uk", "id")
    if not catalog.tables_are_external:  # the engine asks the bound catalog about its own
        with pytest.raises(DatasetNotFound):
            key(catalog, on="helpdesk.nothing")


def test_a_foreign_key_is_one_to_one_whichever_came_first(catalog):
    _declare(catalog)
    assert cardinality(catalog) == "many_to_one"
    key(catalog)
    assert cardinality(catalog) == "one_to_one"
    assert drop(catalog, "tickets_customer_fk")
    _declare(catalog)
    assert cardinality(catalog) == "one_to_one"
    assert drop(catalog)
    assert cardinality(catalog) == "many_to_one"


def test_only_the_keys_own_column_changes(catalog):
    _declare(catalog)
    key(catalog, column="id")
    assert cardinality(catalog) == "many_to_one"
    key(catalog, name="far", column="id", on="crm.customers")
    assert cardinality(catalog) == "many_to_one", "the far end was already taken to be a key"


def test_the_last_key_on_a_column_is_the_one_that_counts(catalog):
    _declare(catalog)
    key(catalog)
    key(catalog, name="again")
    drop(catalog)
    assert cardinality(catalog) == "one_to_one"
    drop(catalog, "again")
    assert cardinality(catalog) == "many_to_one"


def test_a_row_stored_as_one_to_one_without_a_key_keeps_it(catalog):
    _declare(catalog, cardinality="one_to_one")
    row = catalog._relationships_collection("helpdesk", "tickets").document("tickets_customer_fk")
    del row._data["cardinality-without-key"]  # as every row written before keys existed
    key(catalog)
    drop(catalog)
    assert cardinality(catalog) == "one_to_one"


def propose(catalog, said):
    return catalog.propose_relationship(
        TICKETS, "customer_ref", "crm.customers", "id", said, 0.9, {}, proposer="job"
    )


@pytest.mark.parametrize("said", ["one_to_one", "many_to_one"])
@pytest.mark.parametrize("own_name", [True, False])
def test_confirming_a_proposal_keeps_its_cardinality(catalog, said, own_name):
    name = propose(catalog, said)
    _declare(catalog, constraint_name="mine" if own_name else name)  # which says many_to_one
    (row,) = catalog.list_relationships(TICKETS)
    assert (row["cardinality"], row["origin"]) == (said, "asserted")
    key(catalog)
    drop(catalog)
    assert cardinality(catalog) == said


def test_a_proposal_is_left_as_measured_until_confirmed(catalog):
    name = propose(catalog, "many_to_one")
    key(catalog)
    assert cardinality(catalog) == "many_to_one"
    _declare(catalog, constraint_name=name)
    assert cardinality(catalog) == "one_to_one"


def test_keys_and_foreign_keys_share_one_set_of_names(catalog):
    _declare(catalog, constraint_name="both")
    with pytest.raises(ValueError, match="already exists"):
        key(catalog, name="both")
    key(catalog)
    with pytest.raises(ValueError, match="already exists"):
        key(catalog)
    with pytest.raises(ValueError, match="already exists"):
        _declare(catalog, constraint_name="uk")


def test_dropping_what_is_not_there(catalog):
    key(catalog)
    assert drop(catalog)
    assert drop(catalog, missing_ok=True) is False
    with pytest.raises(ConstraintNotFound):
        drop(catalog)


def test_a_dropped_column_takes_its_key(catalog):
    key(catalog)
    key(catalog, name="other", column="id")
    catalog.break_relationships_through_column(TICKETS, "customer_ref", author="olive")
    assert [found["name"] for found in catalog.list_unique_keys(TICKETS)] == ["other"]


def test_a_renamed_column_is_followed_at_both_ends(catalog):
    _declare(catalog)
    _declare(
        catalog,
        constraint_name="self",
        references_dataset=TICKETS,
        references_column="customer_ref",
    )
    key(catalog)
    catalog.constrained_column_renamed(TICKETS, "customer_ref", "customer", author="olive")
    catalog.constrained_column_renamed("crm.customers", "id", "number", author="olive")

    assert [found["column"] for found in catalog.list_unique_keys(TICKETS)] == ["customer"]
    rows = {row["name"]: row for row in catalog.list_relationships(TICKETS)}
    ends = {name: (row["column"], row["references-column"]) for name, row in rows.items()}
    assert ends == {"tickets_customer_fk": ("customer", "number"), "self": ("customer", "customer")}
    drop(catalog)
    assert {row["cardinality"] for row in catalog.list_relationships(TICKETS)} == {"many_to_one"}
    # The pair is known by its new names: inference does not propose it again.
    assert (
        catalog.propose_relationship(
            TICKETS, "customer", "crm.customers", "number", "many_to_one", 0.9, {}, proposer="job"
        )
        is None
    )


def test_a_renamed_or_dropped_external_table():
    catalog = _catalog()
    catalog._catalog_ref.document("$properties").set({"catalog": {"kind": "iceberg"}})
    catalog._catalog_ref.document("helpdesk").set({})
    _declare(catalog)
    key(catalog)
    catalog.external_table_renamed(TICKETS, "helpdesk.cases", author="bob")
    assert catalog.list_unique_keys(TICKETS) == []
    (found,) = catalog.list_unique_keys("helpdesk.cases")
    assert (found["dataset"], catalog.list_workspace_unique_keys()) == ("cases", [found])
    assert cardinality(catalog, "helpdesk.cases") == "one_to_one"
    catalog.external_table_dropped("helpdesk.cases", author="bob")
    assert catalog.list_workspace_unique_keys() == []


def test_a_row_from_another_workspace_is_a_failure(catalog):
    key(catalog)
    with (
        patch("google.cloud.firestore_v1.FieldFilter", lambda *_: None),
        patch.object(
            type(catalog.firestore_client.collection_group("unique-keys")),
            "where",
            lambda query, filter: query,
        ),
    ):
        catalog.workspace = "other"
        with pytest.raises(ValueError, match="from workspace"):
            catalog.list_workspace_unique_keys()
