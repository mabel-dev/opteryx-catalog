"""The samples staging script uploads into the dataset's own location, past no check."""

import importlib.util
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

from test_add_files_summary import _FakeCatalog
from test_add_files_summary import _make_parquet_file
from test_add_files_summary import _MemIO

from opteryx_catalog.catalog.dataset import SimpleDataset
from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.catalog.ownership import is_own_path
from opteryx_catalog.exceptions import DatasetNotFound

LOCATION = "gs://opteryx_data/samples/tpch_sf001/region"

_spec = importlib.util.spec_from_file_location(
    "stage_sample_workspace",
    os.path.join(os.path.dirname(__file__), "../scripts/stage_sample_workspace.py"),
)
script = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(script)


class _Catalog(_FakeCatalog):
    dataset = None

    def load_dataset(self, identifier):
        if self.dataset is None:
            raise DatasetNotFound(identifier)
        return self.dataset

    def create_dataset(self, identifier, schema, author=None):
        self.dataset = SimpleDataset(
            identifier=identifier,
            _metadata=DatasetMetadata(
                dataset_identifier=identifier, location=LOCATION, schema=schema, properties={}
            ),
        )
        self.dataset.io, self.dataset.catalog = self.io, self
        return self.dataset


def _bundle(tmp_path):
    table = tmp_path / "sf001" / "region"
    table.mkdir(parents=True)
    for part, rows in enumerate(([(1, 10), (2, 20)], [(3, 30)])):
        (table / f"part-{part:05d}.parquet").write_bytes(_make_parquet_file({}, "", rows))


def test_files_are_uploaded_and_registered_under_the_datasets_location(tmp_path, monkeypatch):
    monkeypatch.setattr(script, "_schema_from", lambda data, table: None)
    _bundle(tmp_path)
    storage = {}
    catalog = _Catalog(_MemIO(storage))

    outcome = script.stage_table(catalog, tmp_path, "001", "region", dry_run=False)
    assert outcome == "registered(2)"

    files = list(catalog.dataset.scan())
    assert sum(f.record_count for f in files) == 3
    for file in files:
        assert is_own_path(LOCATION, file.file_path)
        assert len(storage[file.file_path]) == file.file_size_in_bytes

    assert script.stage_table(catalog, tmp_path, "001", "region", dry_run=False) == "exists"


def test_a_dataset_left_empty_by_an_interrupted_run_is_completed(tmp_path):
    _bundle(tmp_path)
    catalog = _Catalog(_MemIO({}))
    catalog.create_dataset("tpch_sf001.region", None)

    outcome = script.stage_table(catalog, tmp_path, "001", "region", dry_run=False)
    assert outcome == "registered(2)"
    assert catalog.dataset.snapshot().summary["total-records"] == 3
