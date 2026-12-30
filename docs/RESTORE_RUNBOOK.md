# Restoring a dropped or damaged table or workspace

What this relies on (daily check: xb500 `/audit/backups`):

| Setting | Value |
|---|---|
| Firestore `catalogs`, `clients`, `config`, `opteryx-platform`: point-in-time recovery | 7 days, to the minute |
| The same databases: daily backups | kept 28 days |
| `gs://opteryx_data`: hold on deleted files | 35 days |

The hold must stay longer than the backups. Raising it covers only files deleted afterwards: it went from 7 to
35 days on 2026-12-30, so the full 28 days are covered from 2027-01-27. There are also Sunday backups kept
98 days; one older than 35 days can name files that are gone.
It does not protect against someone with administrator access, or against losing the region or project.

## 1. Sign in and stop the clean-up

```bash
gcloud auth login
```
```bash
gcloud auth application-default login
```

If `GOOGLE_APPLICATION_CREDENTIALS` is set it overrides that login, so clear it in the terminal you will use:

```bash
unset GOOGLE_APPLICATION_CREDENTIALS
```

From the opteryx-catalog repository. `--env` names the file holding `GCP_PROJECT_ID`, `GCS_BUCKET` and
`FIRESTORE_DATABASE` (default `../opteryx-core/.env`; no key file is used).

```bash
python scripts/restore_snapshot.py pause-maintenance --reason "restoring <workspace>"
```

Customers are unaffected. A run that had already started still finishes, so check xb500's logs for
`trigger_expiration`, `trigger_compaction` and `reclaim_orphaned_storage` before going on.

## 2. Table still exists, contents wrong

Use `inventory`, `inspect` and `restore`. They write to a new table and leave the damaged one alone. Go to step 5.

## 3. Table or workspace dropped: recover the catalog as it was

Pick a moment just before the drop. The audit log has the drop's time (`drop_dataset`, `drop_workspace`).
Both commands make a **new** database; neither changes the live one.

Within 7 days, any minute (UTC, whole minutes):

```bash
gcloud firestore databases clone --project=mabeldev --source-database=projects/mabeldev/databases/catalogs --snapshot-time=2027-01-05T09:00:00Z --destination-database=catalogs-restore
```

Older, from a daily backup. List them, then restore one; its `snapshotTime` is the `--at` in step 4.

```bash
gcloud firestore backups list --project=mabeldev --format="table(name,database,snapshotTime,state)"
```
```bash
gcloud firestore databases restore --project=mabeldev --source-backup=<name> --destination-database=catalogs-restore
```

## 4. Put it back

Without `--execute` this only prints the plan. Leave out the table to restore the whole workspace.

```bash
python scripts/restore_snapshot.py restore-dropped <workspace> <collection.table> --from-database catalogs-restore --at 2027-01-05T09:00:00
```

Read the plan, then add `--execute`. Files come back first, every retained version is checked, and the
catalog is written last. If it stops part-way, run it again.

It refuses when the name is in use again, when the files now belong to a renamed table, when a file was
rewritten since, and when the current data is incomplete. `--allow-partial` accepts missing **older** versions, and
leaves out forks of another workspace's tables; it never accepts missing current data.

Not put back:

- relationships other tables declared to a restored **table** stay marked broken;
- permissions: a whole workspace returns with its grants **as they were**, so re-apply any removal made since.

## 5. Check, then finish

Compare row counts with what the owner expects. Then:

```bash
python scripts/restore_snapshot.py resume-maintenance
```
```bash
gcloud firestore databases delete --project=mabeldev --database=catalogs-restore
```

If the clone has delete protection on, turn that off **on `catalogs-restore` only** first.

## The drill: every three months

Use a workspace we own, made for this. Never a customer's.

1. Make two tables (one with deleted rows), a view and a task. Record `COUNT(*)` and a checksum of each table.
2. Drop one table and restore it from point-in-time recovery (steps 1, 3, 4, 5).
3. Drop the workspace and restore it from a daily backup taken after step 1.
4. Compare the counts and checksums. Any difference is a failed drill.
5. Add a row here. Publish no recovery time that is not in this table.

| Date | What | Source | Time taken | Matched |
|---|---|---|---|---|
| none yet | | | | |
