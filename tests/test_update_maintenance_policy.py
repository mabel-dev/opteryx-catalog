"""`update_dataset_maintenance_policy` - set keys of the policy block, and nothing else.

The setter exists so a caller never has to load the dataset, change
`metadata.maintenance_policy` and `save_dataset_metadata` it back: that whole-
document replace, from a stale copy, puts back an old snapshot pointer, schema
pointer and properties over any commit that landed in between. So the property
under test is that the ONLY field written is `maintenance-policy`, and that
setting one key keeps the others.
"""

from __future__ import annotations

import json
import types

import pytest

from opteryx_catalog.exceptions import DatasetNotFound
from opteryx_catalog.opteryx_catalog import OpteryxCatalog


class _Doc:
    def __init__(self, data=None, exists=True):
        self.exists = exists
        self._data = data or {}

    def to_dict(self):
        return self._data


class _DocRef:
    def __init__(self, data=None, exists=True):
        self._doc = _Doc(data, exists)
        self.updates = []
        self.sets = []

    def get(self, transaction=None):
        return self._doc

    def set(self, data):
        self.sets.append(data)

    def update(self, data):
        self.updates.append(data)
        self._doc._data = {**self._doc._data, **data}


class _Transaction:
    """Enough of a Firestore transaction for `@firestore.transactional`: reads
    live, applies staged updates at commit, and never offers `set`."""

    _read_only = False
    _max_attempts = 1
    _id = b"fake-txn"

    def __init__(self):
        self.writes = []

    def _clean_up(self):
        self.writes = []

    def _begin(self, retry_id=None):
        return None

    def _rollback(self):
        self.writes = []

    def update(self, ref, data):
        self.writes.append((ref, data))

    def _commit(self):
        for ref, data in self.writes:
            ref.update(data)
        return []


def _catalog(document=None, exists=True):
    dataset_ref = _DocRef(data=document, exists=exists)
    catalog = object.__new__(OpteryxCatalog)
    catalog.workspace = "ws"
    catalog._dataset_doc_ref = lambda c, n: dataset_ref
    catalog.firestore_client = types.SimpleNamespace(transaction=_Transaction)
    return catalog, dataset_ref


def test_sets_one_key_and_keeps_the_others(capsys):
    catalog, dataset_ref = _catalog(
        {
            "current-snapshot-id": 7,
            "maintenance-policy": {
                "retained-snapshot-age-days": 7,
                "compaction-policy": "storage",
            },
        }
    )

    stored = catalog.update_dataset_maintenance_policy(
        "coll.tbl", {"retained-snapshot-age-days": 30}, author="alice"
    )

    expected = {"retained-snapshot-age-days": 30, "compaction-policy": "storage"}
    assert stored == expected
    # One field-level update naming ONLY maintenance-policy; no whole-document set.
    assert dataset_ref.updates == [{"maintenance-policy": expected}]
    assert dataset_ref.sets == []
    assert dataset_ref.get().to_dict()["current-snapshot-id"] == 7


def test_a_dataset_with_no_stored_policy_merges_into_the_default_readers_see():
    """`load_dataset` presents an absent block as the DatasetMetadata default;
    setting one key must not make the default's other keys disappear."""
    catalog, dataset_ref = _catalog({"name": "tbl"})

    stored = catalog.update_dataset_maintenance_policy(
        "coll.tbl", {"retained-snapshot-age-days": 30}, author="alice"
    )

    assert stored == {"retained-snapshot-age-days": 30, "compaction-policy": "performance"}
    assert dataset_ref.updates == [{"maintenance-policy": stored}]


def test_none_is_stored_as_a_setting_not_a_removal():
    catalog, _ = _catalog({"maintenance-policy": {"retained-snapshot-age-days": 7}})

    stored = catalog.update_dataset_maintenance_policy(
        "coll.tbl", {"retained-snapshot-age-days": None}
    )

    assert stored == {"retained-snapshot-age-days": None}


def test_emits_audit_record(capsys):
    catalog, _ = _catalog({"name": "tbl"})

    catalog.update_dataset_maintenance_policy(
        ("coll", "tbl"), {"retained-snapshot-age-days": 30}, author="alice"
    )

    record = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert record["action"] == "update_maintenance_policy"
    assert record["collection"] == "coll"
    assert record["resource"] == "tbl"
    assert record["author"] == "alice"
    assert record["detail"] == {"policy": {"retained-snapshot-age-days": 30}}


def test_missing_dataset_is_refused(capsys):
    catalog, dataset_ref = _catalog(exists=False)

    with pytest.raises(DatasetNotFound):
        catalog.update_dataset_maintenance_policy("coll.tbl", {"retained-snapshot-age-days": 30})
    assert dataset_ref.updates == []
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("policy", [{}, None, [("retained-snapshot-age-days", 3)], {1: 3}])
def test_refuses_a_malformed_policy(policy):
    catalog, dataset_ref = _catalog({"name": "tbl"})

    with pytest.raises(ValueError):
        catalog.update_dataset_maintenance_policy("coll.tbl", policy)
    assert dataset_ref.updates == []


def test_sort_order_setter_is_also_a_field_level_update(capsys):
    """The sibling this mirrors: CLUSTER BY writes only `sort-orders`, in the
    Iceberg-style name-based shape."""
    catalog, dataset_ref = _catalog({"name": "tbl", "current-schema-id": "sc1"})
    schema_doc = _Doc({"columns": [{"name": "region"}, {"name": "day"}]})
    dataset_ref.collection = lambda name: types.SimpleNamespace(
        document=lambda sid: types.SimpleNamespace(get=lambda: schema_doc)
    )

    catalog.update_dataset_sort_order("coll.tbl", ["region", "day"], author="alice")

    assert dataset_ref.sets == []
    assert dataset_ref.updates == [
        {
            "sort-orders": [
                {
                    "order-id": 1,
                    "fields": [
                        {"name": "region", "direction": "asc"},
                        {"name": "day", "direction": "asc"},
                    ],
                }
            ]
        }
    ]
