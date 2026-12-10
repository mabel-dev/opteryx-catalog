"""A dataset asks for a compaction when it has gathered `n` small files since its last.

See `opteryx_catalog/auto_compaction.py`. The rule (`decide`) is tested pure; the request
path with a stand-in catalog and jobs; the wiring through real commits with the racing
catalog the rebase tests use.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

import pytest
from test_add_files_rebase import _dataset_with_one_file
from test_add_files_summary import _make_parquet_file

from opteryx_catalog import auto_compaction
from opteryx_catalog import trigger_firing
from opteryx_catalog.auto_compaction import MINIMUM_INTERVAL_SECONDS
from opteryx_catalog.auto_compaction import SMALL_FILE_BYTES
from opteryx_catalog.auto_compaction import compaction_from_history
from opteryx_catalog.auto_compaction import decide
from opteryx_catalog.auto_compaction import needs_history
from opteryx_catalog.auto_compaction import request_compaction
from opteryx_catalog.auto_compaction import small_file_count
from opteryx_catalog.auto_compaction import threshold_for
from opteryx_catalog.catalog.metadata import Snapshot

NOW = 1_800_000_000_000
INTERVAL_MS = MINIMUM_INTERVAL_SECONDS * 1000


# --- the rule ------------------------------------------------------------------------


def test_a_dataset_never_asked_or_compacted_asks_at_n():
    assert not decide(None, 49, 50, NOW).granted
    assert decide(None, 50, 50, NOW).granted


def test_after_a_compaction_it_counts_from_what_the_compaction_left():
    state = {"compacted-at-ms": NOW - 1, "small-files-after-compaction": 3}
    assert not decide(state, 52, 50, NOW).granted
    assert decide(state, 53, 50, NOW).granted


def test_a_request_that_compacted_nothing_raises_the_bar_by_another_n():
    # Asked at 60, and no compaction since: the next request needs 110.
    state = {
        "claimed-at-ms": NOW - 2 * INTERVAL_MS,
        "small-files-at-claim": 60,
        "compacted-at-ms": NOW - 3 * INTERVAL_MS,
        "small-files-after-compaction": 1,
    }
    decision = decide(state, 109, 50, NOW)
    assert not decision.granted and decision.reference == 60
    assert decide(state, 110, 50, NOW).granted


def test_a_compaction_after_the_request_resets_the_reference():
    state = {
        "claimed-at-ms": NOW - 2 * INTERVAL_MS,
        "small-files-at-claim": 60,
        "compacted-at-ms": NOW - INTERVAL_MS,
        "small-files-after-compaction": 1,
    }
    decision = decide(state, 51, 50, NOW)
    assert decision.granted and decision.reference == 1


def test_at_most_one_request_per_interval():
    state = {
        "claimed-at-ms": NOW - INTERVAL_MS + 1000,
        "small-files-at-claim": 0,
        "compacted-at-ms": NOW - INTERVAL_MS + 2000,
        "small-files-after-compaction": 0,
    }
    decision = decide(state, 500, 50, NOW)
    assert not decision.granted and decision.reason == "within-interval"
    assert decide(state, 500, 50, NOW + 1000).granted


def test_a_threshold_of_zero_is_off():
    assert decide(None, 10_000, 0, NOW).reason == "off"


# --- a compaction found in the snapshot history ---------------------------------------


def _history_doc(ts, op, small=None):
    summary = {}
    if small is not None:
        summary["small-data-files"] = small
    return {"timestamp-ms": ts, "operation-type": op, "summary": summary}


def test_history_is_read_only_when_the_record_ends_in_a_request():
    assert needs_history({}) is None  # never asked: counts from zero either way
    assert needs_history({"claimed-at-ms": NOW}) == NOW
    assert needs_history({"claimed-at-ms": NOW, "compacted-at-ms": NOW - 1}) == NOW
    assert needs_history({"claimed-at-ms": NOW, "compacted-at-ms": NOW + 1}) is None


def test_a_compaction_with_a_small_file_total_is_taken_as_recorded():
    found = compaction_from_history([_history_doc(NOW + 2, "compact", small=1)], NOW)
    assert found == {"compacted-at-ms": NOW + 2, "small-files-after-compaction": 1}


def test_a_compaction_from_before_the_total_counts_from_zero():
    found = compaction_from_history([_history_doc(NOW + 3, "compact")], NOW)
    assert found == {"compacted-at-ms": NOW + 3, "small-files-after-compaction": 0}


def test_the_newest_compaction_after_the_request_wins_and_older_ones_are_ignored():
    history = [
        _history_doc(NOW + 3, "compact", small=2),
        _history_doc(NOW - 5, "compact", small=0),  # before the request
        _history_doc(NOW + 1, "compact", small=4),
    ]
    assert compaction_from_history(history, NOW)["compacted-at-ms"] == NOW + 3
    assert compaction_from_history([_history_doc(NOW - 5, "compact", small=0)], NOW) is None
    assert compaction_from_history([], NOW) is None


def test_fleet_metrics_2026_12_10_is_asked_again_after_50_not_203():
    """Asked at 153 small files; a 0.4.214 worker compacted 153 -> 1 and left no record.
    From the record alone the next request waited for 203. With the history it is due
    once 50 have gathered since the compaction."""
    claimed = NOW
    state = {"claimed-at-ms": claimed, "small-files-at-claim": 153}
    now = claimed + 3_000 + 75_000 * 51
    small_now = 51

    assert decide(state, small_now, 50, now).reason == "below-threshold"
    found = compaction_from_history([_history_doc(claimed + 3_000, "compact")], needs_history(state))
    decision = decide({**state, **found}, small_now, 50, now)
    assert decision.granted and decision.reference == 0


def test_small_files_are_sub_floor_by_uncompressed_size():
    entries = [
        {"uncompressed_size_in_bytes": SMALL_FILE_BYTES - 1},
        {"uncompressed_size_in_bytes": SMALL_FILE_BYTES},
        {"uncompressed_size_in_bytes": 10},
        {},  # no size recorded: old and unmerged, counted as small
    ]
    assert small_file_count(entries) == 3


def test_the_dataset_policy_sets_n():
    assert threshold_for(None) == 50
    assert threshold_for({"auto-compaction-files": 200}) == 200
    assert threshold_for({"auto-compaction-files": 0}) == 0
    assert threshold_for({"auto-compaction-files": "nonsense"}) == 50


# --- the request ---------------------------------------------------------------------


class _Catalog:
    """Stand-in: the claim applies `decide` to a dict, policies are a list."""

    workspace = "opteryx"

    def __init__(self, policies=()):
        self.state = {}
        self.claims = 0
        self.policies = list(policies)

    def _local_parts(self, identifier):
        return tuple(identifier.split("."))

    def claim_auto_compaction(self, identifier, small, threshold):
        self.claims += 1
        decision = decide(self.state, small, threshold, NOW)
        if decision.granted:
            self.state.update({"claimed-at-ms": NOW, "small-files-at-claim": small})
        return decision


MAINTAINED = [{"role": "writer", "pattern": "opteryx.*", "policy": "p1"}]


@pytest.fixture
def jobs(monkeypatch):
    posted = []
    monkeypatch.setattr(
        trigger_firing,
        "_post_job",
        lambda payload: posted.append(payload) or {"execution_id": "x1"},
    )
    monkeypatch.setattr(
        trigger_firing,
        "policies_for",
        lambda catalog, principal, workspaces=None, include_wildcard=False: (
            catalog.policies if principal == "federator" else None
        ),
    )
    monkeypatch.delenv("OPTERYX_TRIGGER_FIRING", raising=False)
    monkeypatch.delenv("OPTERYX_AUTO_COMPACTION", raising=False)
    return posted


def _snap(small):
    return Snapshot(
        snapshot_id=1,
        timestamp_ms=1,
        author="upload",
        sequence_number=1,
        summary={"small-data-files": small},
    )


def test_a_maintained_dataset_past_n_submits_optimize_as_the_scheduled_pass_does(jobs):
    catalog = _Catalog(MAINTAINED)

    assert request_compaction(catalog, "fleet.metrics", _snap(50), None) == "submitted"
    assert jobs == [{"sql_text": "OPTIMIZE TABLE opteryx.fleet.metrics"}]

    # The next commit inside the interval does not ask again.
    assert request_compaction(catalog, "fleet.metrics", _snap(51), None) == "below-threshold"
    assert len(jobs) == 1


def test_a_burst_of_commits_past_n_asks_once(jobs):
    catalog = _Catalog(MAINTAINED)
    outcomes = [request_compaction(catalog, "fleet.metrics", _snap(n), None) for n in range(50, 60)]
    assert outcomes.count("submitted") == 1
    assert len(jobs) == 1


def test_below_n_never_touches_the_claim(jobs):
    catalog = _Catalog(MAINTAINED)
    assert request_compaction(catalog, "fleet.metrics", _snap(49), None) == "below-threshold"
    assert catalog.claims == 0 and jobs == []


@pytest.mark.parametrize(
    "policies",
    [
        [],
        [{"role": "reader", "pattern": "opteryx.*", "policy": "p"}],
        [{"role": "writer", "pattern": "opteryx.other.*", "policy": "p"}],
    ],
)
def test_a_dataset_without_maintenance_is_never_compacted_by_this(jobs, policies):
    catalog = _Catalog(policies)
    assert request_compaction(catalog, "fleet.metrics", _snap(80), None) == "not-maintained"
    assert jobs == []
    # The claim is kept, so it is not asked again on the next commit.
    assert catalog.state["small-files-at-claim"] == 80


@pytest.mark.parametrize(
    "pattern", ["opteryx.*", "opteryx.fleet.*", "opteryx.fleet.metrics"]
)
def test_maintenance_held_at_any_covering_level_counts(jobs, pattern):
    catalog = _Catalog([{"role": "owner", "pattern": pattern, "policy": "p"}])
    assert request_compaction(catalog, "fleet.metrics", _snap(50), None) == "submitted"


def test_the_dataset_policy_and_the_kill_switches_turn_it_off(jobs, monkeypatch):
    catalog = _Catalog(MAINTAINED)
    off = {"auto-compaction-files": 0}
    assert request_compaction(catalog, "fleet.metrics", _snap(500), off) == "off"

    monkeypatch.setenv("OPTERYX_AUTO_COMPACTION", "0")
    assert request_compaction(catalog, "fleet.metrics", _snap(500), None) == "off"
    monkeypatch.delenv("OPTERYX_AUTO_COMPACTION")

    monkeypatch.setenv("OPTERYX_TRIGGER_FIRING", "0")
    assert request_compaction(catalog, "fleet.metrics", _snap(500), None) == "off"
    assert jobs == [] and catalog.claims == 0


def test_a_failure_is_reported_never_raised(jobs, monkeypatch):
    def refuse(payload):
        raise RuntimeError("jobs is down")

    monkeypatch.setattr(trigger_firing, "_post_job", refuse)
    reported = []
    monkeypatch.setattr(auto_compaction, "_alert", lambda exc, **kw: reported.append(exc))

    assert request_compaction(_Catalog(MAINTAINED), "fleet.metrics", _snap(50), None) == "error"
    assert len(reported) == 1


def test_a_commit_with_no_small_file_total_is_left_alone(jobs):
    catalog = _Catalog(MAINTAINED)
    snap = Snapshot(snapshot_id=1, timestamp_ms=1, author="u", sequence_number=1, summary={})
    assert request_compaction(catalog, "fleet.metrics", snap, None) == "unknown"
    assert catalog.claims == 0


# --- wired through real commits ------------------------------------------------------


def test_every_commit_records_its_small_files_and_asks_after_commit(monkeypatch):
    ds, catalog, mapping = _dataset_with_one_file()
    asked = []
    monkeypatch.setattr(
        auto_compaction,
        "request_compaction",
        lambda catalog, identifier, snapshot, policy: asked.append(
            snapshot.summary["small-data-files"]
        ),
    )
    _make_parquet_file(mapping, "mem://data/f3.parquet", [(6, 60)])
    fresh = catalog.load_dataset(ds.identifier)
    fresh.add_files(["mem://data/f2.parquet", "mem://data/f3.parquet"], author="upload")

    assert catalog.snapshots[catalog.stored.current_snapshot_id].summary["small-data-files"] == 3
    assert asked == [3]


def test_a_compaction_records_what_it_left_and_does_not_ask(monkeypatch):
    ds, catalog, mapping = _dataset_with_one_file()
    recorded, asked = [], []
    catalog.record_compaction = lambda identifier, small: recorded.append((identifier, small))
    monkeypatch.setattr(
        auto_compaction, "request_compaction", lambda *a, **k: asked.append(a)
    )
    _make_parquet_file(mapping, "mem://data/out.parquet", [(1, 10), (2, 20)])

    catalog.load_dataset(ds.identifier).compaction_commit(
        files=["mem://data/out.parquet"],
        retired_files=["mem://data/f1.parquet"],
        author="federator",
    )

    assert recorded == [(ds.identifier, 1)]
    assert asked == []  # compaction is not user-created: it never asks for another
