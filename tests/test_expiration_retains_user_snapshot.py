"""
Snapshot expiration must not delete the last thing a USER did.

Maintenance writes snapshots of its own — compaction, statistics refresh,
expiration — so the newest snapshot is routinely not one anybody made by
hand. Retention previously kept `snapshots[-1]` plus anything inside the age
window and had no notion of who committed what, so a dataset written rarely
but maintained often lost the user's last commit, leaving the UI showing only
commits the user never made.

The protection is bounded to the last USER_SNAPSHOT_LOOKBACK snapshots on
purpose (see the constant): a write-once/maintain-forever dataset must not
pin its first snapshot, and every file it references, in storage permanently.
"""

import os
import sys
import time

sys.path.insert(0, os.path.join(sys.path[0], ".."))

import pytest

from opteryx_catalog.catalog.expiration import USER_SNAPSHOT_LOOKBACK
from opteryx_catalog.catalog.expiration import SnapshotExpiration
from opteryx_catalog.catalog.metadata import DatasetMetadata
from opteryx_catalog.catalog.metadata import Snapshot

_DAY_MS = 24 * 60 * 60 * 1000


def _snap(sid, seq, user_created, age_days):
    ts = int(time.time() * 1000) - int(age_days * _DAY_MS)
    return Snapshot(
        snapshot_id=sid,
        timestamp_ms=ts,
        sequence_number=seq,
        user_created=user_created,
        manifest_list=f"manifest-{sid}.parquet",
    )


class _FakeDataset:
    def __init__(self, snapshots, head=None):
        self.metadata = DatasetMetadata(
            dataset_identifier="ops.test", location="mem://", schema=None, properties={}
        )
        self.metadata.snapshots = list(snapshots)
        self.metadata.current_snapshot_id = head if head is not None else snapshots[-1].snapshot_id
        self.metadata.maintenance_policy = {"retained-snapshot-age-days": 7}


class _FakeCatalog:
    def __init__(self, dataset):
        self._dataset = dataset

    def load_dataset(self, identifier, load_history=False):
        return self._dataset

    def list_tags(self, identifier):
        # Untagged: expiration reads this on every dataset, and an
        # unreadable tag list must never be answered as "no tags".
        return []


def _run(snapshots, head=None):
    """Return (kept_ids, deleted_ids) for a dry-run expiration."""
    captured = {}

    expirer = SnapshotExpiration(_FakeCatalog(_FakeDataset(snapshots, head=head)))

    def _capture(identifier, dataset, snapshots_to_delete, snapshots_to_keep, **kwargs):
        captured["keep"] = {s.snapshot_id for s in snapshots_to_keep}
        captured["delete"] = {s.snapshot_id for s in snapshots_to_delete}
        return {}

    expirer._execute_expiration = _capture
    expirer.expire_dataset("ops.test", dry_run=False)
    return captured.get("keep", set()), captured.get("delete", set())


def test_last_user_snapshot_is_retained_when_it_falls_outside_the_window():
    # One real write 30 days ago, then daily maintenance ever since.
    snapshots = [_snap(1, 1, True, age_days=10)] + [
        _snap(i, i, False, age_days=10 - i * 0.1) for i in range(2, 6)
    ]
    keep, delete = _run(snapshots)

    assert 1 in keep, "the user's only commit was deleted"
    assert 1 not in delete


def test_current_snapshot_is_still_retained():
    snapshots = [_snap(1, 1, True, age_days=10)] + [
        _snap(i, i, False, age_days=10 - i * 0.1) for i in range(2, 6)
    ]
    keep, _delete = _run(snapshots)

    assert snapshots[-1].snapshot_id in keep


def test_user_snapshot_beyond_the_lookback_is_not_protected():
    # A user commit buried under more than USER_SNAPSHOT_LOOKBACK maintenance
    # commits is allowed to expire — the deliberate compromise.
    depth = USER_SNAPSHOT_LOOKBACK + 3
    snapshots = [_snap(1, 1, True, age_days=90)] + [
        _snap(i, i, False, age_days=90 - i) for i in range(2, 2 + depth)
    ]
    keep, delete = _run(snapshots)

    assert 1 not in keep
    assert 1 in delete
    # ...and the current snapshot is still kept, so the UI always has something.
    assert snapshots[-1].snapshot_id in keep


def test_recent_user_snapshot_inside_the_age_window_is_untouched():
    # Already kept by the age window; the new logic must not double-add or
    # otherwise disturb it.
    snapshots = [
        _snap(1, 1, True, age_days=30),
        _snap(2, 2, True, age_days=1),
        _snap(3, 3, False, age_days=0),
    ]
    keep, _delete = _run(snapshots)

    assert 2 in keep
    assert len(keep) == len({*keep}), "duplicate entries in keep set"


def test_dataset_with_no_user_snapshots_at_all():
    snapshots = [_snap(i, i, False, age_days=30 - i) for i in range(1, 5)]
    keep, _delete = _run(snapshots)

    # Nothing to protect; the current snapshot is still retained.
    assert snapshots[-1].snapshot_id in keep


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])


# --- after a rollback -----------------------------------------------------


def test_the_head_is_retained_even_when_it_is_not_the_newest_snapshot():
    """A rollback moves the head backwards. Expiring it would delete the data
    every reader of the dataset currently sees."""
    snapshots = [_snap(i, i, True, age_days=30 - i) for i in range(1, 6)]
    keep, delete = _run(snapshots, head=2)

    assert 2 in keep
    assert 2 not in delete


def test_the_protected_user_commit_is_the_one_the_head_rests_on():
    """Not the newest user commit in the list - after a rollback that one is
    the version the owner has just retired, and protecting it would pin the
    wrong data while leaving the live version unprotected."""
    snapshots = [
        _snap(1, 1, True, age_days=30),
        _snap(2, 2, False, age_days=29),
        _snap(3, 3, True, age_days=28),
    ]
    keep, _delete = _run(snapshots, head=2)

    assert 1 in keep, "the user commit behind the head was not protected"


# --- the pin must let go ---------------------------------------------------


def _expire_once(snapshots, retention_days=0):
    """One real expiration over `snapshots`; returns the ids that survive."""
    ds = _FakeDataset(snapshots)
    ds.metadata.maintenance_policy = {"retained-snapshot-age-days": retention_days}
    captured = {}
    expirer = SnapshotExpiration(_FakeCatalog(ds))

    def _capture(identifier, dataset, to_delete, to_keep, **kwargs):
        captured["keep"] = {s.snapshot_id for s in to_keep}
        return {}

    expirer._execute_expiration = _capture
    expirer.expire_dataset("ops.test", dry_run=False)
    return captured.get("keep", {s.snapshot_id for s in snapshots})


def _chained(user_age_days, n_maintenance=4):
    """A user commit followed by an unbroken chain of maintenance commits.

    The live count stays at n_maintenance + 1, far under the lookback, which is
    exactly what expiration leaves behind on opteryx.test.pypi_large.
    """
    snaps = [_snap(1, 1, True, age_days=user_age_days)]
    for i in range(2, 2 + n_maintenance):
        snap = _snap(i, i, False, age_days=1)
        snap.parent_snapshot_id = i - 1
        snaps.append(snap)
    return snaps


def test_the_lookback_alone_never_released_a_user_commit_under_a_small_live_count():
    # Regression for the pin: a write-once dataset kept its user commit (and
    # every file it names) for ever, because the lookback counts LIVE snapshots
    # and expiration keeps those few.
    assert 1 not in _expire_once(_chained(user_age_days=90))
    assert 1 not in _expire_once(_chained(user_age_days=35))


def test_chained_user_commit_inside_the_age_cap_is_still_protected():
    assert 1 in _expire_once(_chained(user_age_days=25))


def test_user_commit_inside_the_age_cap_is_still_protected_with_a_small_live_count():
    snapshots = [_snap(1, 1, True, age_days=25)] + [
        _snap(i, i, False, age_days=1) for i in range(2, 5)
    ]
    assert 1 in _expire_once(snapshots)


def test_user_commit_past_the_age_cap_is_released_with_a_small_live_count():
    snapshots = [_snap(1, 1, True, age_days=35)] + [
        _snap(i, i, False, age_days=1) for i in range(2, 5)
    ]
    keep = _expire_once(snapshots)
    assert 1 not in keep
    assert 4 in keep
