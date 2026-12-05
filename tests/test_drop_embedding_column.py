"""`drop_embedding_column` - the inverse of `declare_embedding_column`
(opteryx-core's ``DROP EMBEDDING INDEX <name> ON t``).

The column is dropped the way any column is (`alter_columns`, covered in
test_alter_columns.py); what is under test here is that the commit which publishes
the rewritten files also removes ``embedding_column`` and ``embedding_identity``,
in its one document write, from the STORED properties.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from opteryx_catalog.catalog.dataset import SimpleDataset
from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.opteryx_catalog import OpteryxCatalog
from opteryx_catalog.opteryx_catalog import _carry_unowned_keys

_PURPOSE = {"type": "vector_index", "describes": "body"}


class _Stored:
    exists = True

    def __init__(self, data):
        self._data = data

    def to_dict(self):
        return self._data


def test_carry_removes_unset_properties_from_the_stored_map():
    stored = _Stored({"properties": {"embedding_column": "body", "embedding_identity": "x", "other": "kept"}})
    carried = _carry_unowned_keys(
        stored,
        {"properties": {"embedding_column": "stale-loaded-copy"}},
        unset_properties=("embedding_column", "embedding_identity"),
    )
    assert carried["properties"] == {"other": "kept"}


def test_carry_without_unset_is_unchanged():
    stored = _Stored({"properties": {"a": "1"}})
    assert _carry_unowned_keys(stored, {})["properties"] == {"a": "1"}


def test_persist_passes_unset_properties_to_the_catalog():
    seen = {}

    class _Catalog:
        def save_dataset_metadata(self, identifier, metadata, **kwargs):
            seen.update(kwargs)

    meta = DatasetMetadata(dataset_identifier="coll.tbl", location="mem://x", schema=None, properties={})
    ds = SimpleDataset(identifier="coll.tbl", _metadata=meta)
    ds.catalog = _Catalog()
    ds._persist_metadata(unset_properties=("embedding_column",))
    assert seen["unset_properties"] == ("embedding_column",)
    seen.clear()
    ds._persist_metadata()
    assert "unset_properties" not in seen


def _catalog_over(columns, calls):
    catalog = OpteryxCatalog.__new__(OpteryxCatalog)
    catalog.workspace = "ws"

    def _alter_columns(**kwargs):
        calls.append(kwargs)
        return "schema-3"

    dataset = SimpleNamespace(
        schema=lambda: SimpleNamespace(columns=columns), alter_columns=_alter_columns
    )
    catalog.load_dataset = lambda identifier: dataset
    return catalog


def _col(name, purpose=None):
    return SimpleNamespace(name=name, purpose=purpose)


def test_drop_drops_the_column_and_unsets_both_properties_in_one_commit():
    calls = []
    catalog = _catalog_over([_col("id"), _col("body"), _col("body_vec", _PURPOSE)], calls)

    assert catalog.drop_embedding_column("coll.tbl", "body_vec", author="alice") == "schema-3"

    [call] = calls
    assert call["drop"] == ["body_vec"]
    assert call["author"] == "alice"
    assert set(call["unset_properties"]) == {"embedding_column", "embedding_identity"}


@pytest.mark.parametrize("name", ["body", "missing"])
def test_drop_refuses_a_column_that_is_not_the_embedding_column(name):
    calls = []
    catalog = _catalog_over([_col("id"), _col("body"), _col("body_vec", _PURPOSE)], calls)
    with pytest.raises(ValueError, match="no embedding column"):
        catalog.drop_embedding_column(("coll", "tbl"), name, author="alice")
    assert calls == []
