# Cross-workspace materialized views: refresh subscriptions held by the view

Status: **PARKED, 2026-12-16.** Nothing is built. Optyk no longer needs it: its
ratings became plain views over a materialized `reach` (see
`optyk/template/v1/04_ratings.sql`), and reading the public feeds is free. If
this is picked up again, the review concluded that pushing a refresh on every
commit to a shared feed scales with views that exist rather than views that are
read: 10k subscribers to an hourly NVD is 240k fire evaluations a day for
mostly unread views. Foreign sources should instead be checked on read, by
comparing the source versions on the view's last refresh receipt with the
current heads, and the reverse index below would then be unnecessary.

Companion to: `docs/design/MATERIALIZED_VIEWS_TRIGGERS_PLAN.md` (the trigger
substrate), `docs/design/SCHEDULE_SIGNAL_TRIGGERS_DESIGN.md` (holders,
dispatch.opteryx, and the rule that a trigger is an event plus a `runs-as`),
`docs/design/WORKSPACE_CATALOG_RESOLUTION.md`.

## 0. The problem in one paragraph

Optyk's template wants views like `{ns}.path_ratings` and `{ns}.fix_first`
(`optyk/template/v1/04_ratings.sql`) that join a customer's own tables to
`public.security.nvd_vulnerabilities` and `public.security.epss`, and refresh
when either side commits. Creating one was refused on 2026-12-16 by
`opteryx-core/opteryx/connectors/opteryx_connector.py:3141-3149`
(`register_materialized_view`: "refresh triggers only exist within the MV's own
workspace"). That refusal is not a permission rule. Permission is already
handled by egress control (`enforce_materialized_view_egress`, at creation and
at every fire) and by the engine re-running read authorization against whoever
creates or edits a view. The refusal exists because of **where a refresh
trigger lives**: today it is a document in the *source* dataset's `triggers`
subcollection (`opteryx_catalog.py` `create_materialized_view`, ~8516-8545).
For a cross-workspace source that means:

- a customer writing documents into another workspace's catalog (`public`);
- `SHOW TRIGGERS FOR public.security.nvd_vulnerabilities` listing every
  customer's trigger name, and so their workspace and view names;
- the source owner being unable to drop or rename its own table, because
  `drop_dataset` (~2383) and `rename_dataset` (~2677) refuse while any
  refresh trigger hangs off it, and the drop refusal message *names the
  views*;
- every commit to a popular table fanning out, serially and inline in the
  committing process, over one ever-growing subcollection.

The fix this document proposes: **a refresh trigger lives on the view it
refreshes**, as schedule and signal triggers already live on the task they
fire. A platform-owned reverse index maps each source to the views that
subscribe to it. The source workspace is never written to and never learns who
subscribes.

---

## 1. Data model

### 1.1 The subscription is a view-held trigger

A new holder kind joins `DATASET_HOLDER` and `TASK_HOLDER` in
`_trigger_holder` (`opteryx_catalog.py:4876`): **`VIEW_HOLDER`**. A
materialized view's refresh triggers move into the view's own `triggers`
subcollection, one document per source leg:

```
{view-ws}/…/datasets/{view}/triggers/{leg-id}
  name                      refresh__<coll>__<view>__<8hex>   (unchanged: derived from the view)
  kind                      materialized_view_refresh
  event-kind                commit
  holder-kind               view
  source                    public.security.nvd_vulnerabilities   (fully qualified, any workspace)
  target-view               personal.ginny.path_ratings           (= the holder; kept for readers)
  runs-as                   <principal>       pinned exactly as today
  minimum-interval-seconds  120 by default (see §5)
  suspended-at-ms / -by     per leg, as today (per-leg suspend stays supported)
  last-fired-at-ms / -status / last-claimed-at-ms   as today
  statement-id, created-by, created-at-ms
```

`leg-id` is the first 16 hex of `sha256(source)`. The document id has to
differ per leg, because all legs of one view share one `name`
(`_mv_trigger_name` hashes the target only, which is deliberate and stays;
see the `mv-refresh-trigger-names-shared` fact). Identity on the new holder is
**(view, source)**. The old identity was (source, name). The name stays
unique per view, so the two addressing forms map one-to-one (§6.3).

Why on the view and not a new top-level "subscriptions" collection:

- It is what the view already owns. `set_materialized_view_owner` becomes one
  batch over the view's own subcollection, and it now works for foreign legs
  too. Today it skips them (`opteryx_catalog.py:8756`).
- jobs' read-catch-up path (`_resolve_refresh_identity`,
  `jobs.opteryx/app/routes/v1/interface.py:558`) stops walking every source's
  triggers looking for the ones that target this view. It reads one
  subcollection.
- Dropping the view deletes its legs with it, so they cannot be orphaned on a
  source the view's owner cannot see.
- It is the same move the schedule/signal design made for tasks: the trigger
  lives with the thing it fires, and the holder kind says how it is reached.

### 1.2 The reverse index

One platform-owned root collection in the `catalogs` Firestore database. It
sits beside the workspaces, as `$policies` sits inside them. The `$` prefix
keeps it from ever being a legal workspace name:

```
$subscriptions/{source-key}                     source-key = sha256(qualified source)[:32]
  source            public.security.nvd_vulnerabilities
  subscriber-count  N        (maintained transactionally; for fan-out planning and ops only)

$subscriptions/{source-key}/subscribers/{subscriber-key}     subscriber-key = sha256(view + "|" + source)[:32]
  view              personal.ginny.path_ratings
  view-workspace    personal
  trigger-name      refresh__ginny__path_ratings__1a2b3c4d
  leg-id            <the view-held trigger's doc id>
  created-at-ms
```

The index is a **pointer only**. The authoritative record is the view-held
trigger: who it runs as, whether it is suspended, its floor and its last
status. Nothing in the index is trusted for identity or billing. A stale
entry costs one wasted read and is healed by integrity (§8). It cannot cause
a refresh to run as anyone.

**Consistency.** Every workspace and `$subscriptions` live in the same
Firestore database, so `create_materialized_view` writes each view-held
trigger and its index entry in **one batch**. `drop_materialized_view` and the
reconcile on `CREATE OR REPLACE` (a dropped leg) delete both the same way. No
two-phase protocol is needed.

**Who can read it.** Only platform service identities, which already hold the
catalog database: the catalog library running in worker, jobs, dispatch,
upload and the feed loaders. There is no customer path to Firestore. No API,
`information_schema` table or `SHOW` statement lists `$subscriptions`. The one
customer-reachable use is resolving `ALTER TRIGGER <name> ON <source>` (§6.3),
and that answers only for a view the caller holds AUTOMATE on. For anything
else it says "not found", never "forbidden", so the answer does not reveal
that a trigger exists.

### 1.3 What is NOT written

Nothing goes into the source workspace: no trigger document, no back-pointer,
no counter. `public`'s catalog is byte-for-byte unaffected by a customer
creating a view over it.

---

## 2. From commit to queued refresh

### 2.1 Today (for reference)

There is **no separate trigger service for commit triggers.** Firing runs
in-process, inside whatever process made the commit (worker.opteryx for
engine writes, upload.opteryx, any library caller such as a feed loader):

1. `Dataset._after_commit` — `opteryx_catalog/catalog/dataset.py:1918`. Only
   `user_created` snapshots fire.
2. `trigger_firing.fire_triggers` — `opteryx_catalog/trigger_firing.py:1081`
   lists the committed dataset's `triggers` subcollection.
3. For each trigger, `_dispatch` (`trigger_firing.py:934`): suspension, then
   the floor claim (`claim_trigger_fire`, `opteryx_catalog.py:6754`, a
   Firestore transaction), then the fire.
4. `_fire_refresh` (`trigger_firing.py:518`): view suspended? egress re-check
   (`enforce_materialized_view_egress`), required `runs-as`.
5. `_submit_refresh_job` (`trigger_firing.py:457`): POST
   `REFRESH MATERIALIZED VIEW <v>` to `jobs.opteryx /api/v1/jobs` as
   `federator`, with provenance `{source_dataset, trigger_name, …}`. **Serial,
   with a 30 s timeout per POST.**
6. jobs (`interface.py:~380-555`): refuses provenance from anyone but the
   platform, resolves `runs-as` from the trigger record the provenance names,
   applies the **read gate** (skips a view nobody read since its last refresh),
   dedups per view in 60 s buckets (`_REFRESH_DEDUP_WINDOW_SECONDS`), reads
   `policies_for(...)` and the billing account, and enqueues the job.
7. worker.opteryx runs the refresh. The engine stamps success. The worker
   stamps failure (`worker.py:641`). The view's own commit fires its own
   triggers, which is how chains work.

dispatch.opteryx (`dispatch.opteryx/app/tick.py`, `triggers.py`) is the
trigger *service* only for clock and signal triggers and for a manual "run
now" (`POST /{ws}/{coll}/{dataset}/{trigger}/fire`). Commit triggers never
pass through it.

### 2.2 Proposed

```
commit on S
  └─ _after_commit → fire_triggers(S)
       ├─ dataset-held triggers on S (tasks; legacy refresh triggers during migration)   — as today
       └─ subscribers of S:
            read $subscriptions/{key(S)}/subscribers  LIMIT K+1     (one query; usually empty)
            ├─ 0           → done (cost: one empty query, the same cost as listing an empty subcollection)
            ├─ 1..K        → fire inline: for each, _dispatch on the VIEW-held leg
            └─ > K         → POST dispatch.opteryx /api/v1/source-committed {S, snapshot, author}
                              (one call; dispatch fans out asynchronously)

dispatch: /source-committed   (federator-only, like /tick)
  page subscribers 500 at a time → one Cloud Task per page
  per subscriber → the SAME _dispatch/_fire_refresh code, imported from opteryx_catalog,
                   holder = view, holder_kind = view:
       suspended?           → stamp "suspended"
       floor claim (txn on the view-held leg) → "throttled"
       pre-read-gate (view unread since last refresh and feeds nothing) → stamp "skipped-unread",
                     mark_materialized_view_refresh_skipped, no HTTP call to jobs
       source egress check  → "egress-blocked"
       runs-as present      → else "owner-missing"
       POST jobs REFRESH, provenance {holder: view, holder_kind: "view", source_dataset: S, trigger_name}
```

`K` is a small constant (proposed 8). Below it, inline firing keeps today's
latency and adds no dependency on dispatch for ordinary same-workspace views.
Above it, the committing process makes one call whatever N is. A feed loader
committing NVD hourly must not make N serial 30-second POSTs inside its
commit.

The firing logic stays in one place (`trigger_firing`). dispatch already
imports and runs it for clock and signal triggers (`fire_due_schedules`), so
the inline and dispatched paths cannot disagree.

The **read pre-check in dispatch** is an optimisation of jobs' read gate, not
a replacement. jobs still applies its gate authoritatively. Doing the check
first in dispatch means an unread free-tier view costs two Firestore reads and
one write per source commit, instead of an HTTP round trip to jobs.

---

## 3. Identity and billing

- **Who a refresh runs as** is unchanged: the `runs-as` pinned on the trigger
  that fired it, now read from the view-held leg. jobs resolves it from the
  record the provenance names (`holder` + `holder_kind: view` +
  `trigger_name`, plus `source_dataset` to pick the leg). It never resolves
  it from anything the submission asserts. Provenance is still refused from
  anyone but the platform (`interface.py:433`).
- **Billing** goes to `_billing_account_for_principal(runs_as)`, as today.
- **Policies must cover the source workspaces.** Today jobs reads
  `policies_for(catalog, runs_as)` for the view's workspace only. Its own
  comment (`interface.py:515-521`) says this must change "the day" a view can
  read another workspace. The change: `workspaces = [view-ws] + {workspace of
  each source-table}`, the way the task path already uses
  `_task_statement_workspaces`. Without it, every cross-workspace refresh is
  denied in the binder.
- **`public` and `job` reads are free.** `opteryx_shared_services.billing.unbilled`
  (`UNBILLED_WORKSPACES = {public, job}`) goes to the engine session as
  `unbilled_workspaces`. A refresh of `path_ratings` therefore bills the scans
  of the customer's own tables plus whatever the engine charges that is not a
  scan. NVD and EPSS cost nothing to read. The fan-out machinery (index reads,
  dispatch Cloud Tasks) is platform cost and is not billed.
- **Wildcard grants.** Unattended refreshes already pass
  `include_wildcard=True` (`interface.py:526`), so a `*` reader grant in
  `public` reaches a refresh exactly as it reaches the owner's own token.
  **To verify** (§9): `public` holds such a grant, and the refresh owner is a
  real account (wildcards deliberately do not reach client_credentials
  principals).

---

## 4. Revocation

The principle: **nothing about a foreign source may block the source's owner,
and nothing about it may be revealed to them.** Failures surface on the
*subscriber's* side: on the view-held leg's `last-fired-status`, in
`SHOW TRIGGERS FOR <view>`, through `notify_fire_failed` to `LISTEN TO <view>`
subscribers, and in alerts fingerprinted by (view, leg).

| Event | What the next fire does | Cleanup |
|---|---|---|
| Source workspace turns its egress lock on | Fire stamps `egress-blocked`. No job is written. The view keeps its last contents. | **Kept.** The lock may be lifted. Proposed: auto-suspend the leg after 30 days continuously blocked, stamped `suspended-by: platform:egress-blocked`. |
| Owner (`runs-as`) loses read on the source | Fire succeeds and jobs enqueues. The binder denies in the worker, and `last-refresh-status` records the denial (exactly as same-workspace today). | Kept. Same auto-suspend rule after repeated denials. Not deleted, because the owner may be re-granted. |
| Owner principal deleted | jobs finds no policies, so the run is denied as above. | Repoint with `ALTER MATERIALIZED VIEW … OWNER TO`. |
| Source **dropped** | Not refused because of a foreign subscriber. Leg fires find no source and stamp `source-missing`. No job. | Index entry **kept**, keyed on the name, so a table re-created under the same name re-attaches. That matches SQL, since the view's SQL names the table, not a UUID. Optional: drop marks the legs `source-missing` eagerly through dispatch. |
| Source **renamed** | Allowed even with foreign subscribers. The view's SQL still names the old name, so its legs go `source-missing` and its refresh fails to bind. | The subscriber fixes it with CREATE OR REPLACE. Nothing carries over: carrying would mean the rename writing into other workspaces' views. |

**Same-workspace subscribers keep today's refusals.** A drop or rename of a
dataset that views *in its own workspace* read stays refused. The owner can
see those views, so the message names nothing they could not already see.
`_materialized_views_reading` (`opteryx_catalog.py:4953`) becomes "index entries whose
`view-workspace` equals this workspace". Foreign entries are not counted, so
the refusal never reveals that foreign subscribers exist.

**An existing gap, worth knowing:** a revoked owner's view keeps its last
contents, which is data they can no longer read. That is already true for
same-workspace views today. See §9.

---

## 5. Fan-out and throttling

**Does a source with N subscribers queue N jobs?** Yes, at most N, and that
is irreducible. Each view is a different statement, in a different workspace,
billed to a different identity. Nothing can be shared between them except the
free read of the source. What the design reduces is the *overhead per
subscriber* and the number of N that run at all:

1. **Read gate first.** In practice most of N will be free-tier workspaces
   whose views nobody opened since the last NVD commit. They cost two reads and
   one stamp each in dispatch, and the next reader triggers the catch-up
   refresh (the existing `last-refresh-skipped-at-ms` mechanism). This is the
   large lever: refresh cost scales with views *read*, not views that exist.
2. **The floor.** `minimum_interval_seconds` stays per leg, default 120
   (`DEFAULT_MINIMUM_INTERVAL_SECONDS`, `opteryx_catalog.py:468`). An hourly
   NVD commit is never inside a 120 s floor, so **the default does nothing for
   feeds.** It damps bursts, not cadence.
3. **Coarser schedules: yes, subscribers want them, and the floor is already
   the mechanism.** A customer's own scan legs want "refresh soon after my scan
   lands". A feed leg wants "at most every few hours": NVD's hourly deltas
   rarely move a rating. The template can write
   `ALTER TRIGGER … ON public.security.nvd_vulnerabilities SET MINIMUM INTERVAL 21600`
   per leg, which is per-leg config that already exists. Proposed additionally:
   a **platform minimum floor for foreign legs** (e.g. 900 s), applied at
   creation and refused below. That bounds what any one subscriber can make the
   fan-out do, whatever the source's commit rate.
4. **Spread.** N refreshes queued in the same second after an NVD commit is a
   worker burst. dispatch gives each Cloud Task a `schedule_time` jittered
   uniformly over a window (proposed: `min(leg floor, 300 s)`). Latency goes up
   by at most the window. The burst becomes a ramp.
5. **Coalescing across a view's legs** is unchanged: jobs' 60 s dedup per
   view means a customer scan and an NVD commit landing together give one
   refresh, not two. A refresh reads all sources at their current state
   (CoRTAS), so a coalesced refresh is never partial.

Index cost on the hot path: a commit to a table *nobody* subscribes to pays
one empty Firestore query, the same as listing an empty `triggers`
subcollection today.

---

## 6. What `SHOW TRIGGERS` shows

### 6.1 On the source

`SHOW TRIGGERS FOR public.security.nvd_vulnerabilities` desugars to
`public.information_schema.triggers WHERE trigger_holder = 'security.nvd_vulnerabilities'`
(`logical_planner.py:4365`). It shows:

- the dataset-held triggers on it (task commit triggers, and any legacy refresh
  triggers not yet migrated);
- **refresh legs of views in the same workspace** (`public`'s own views), read
  through the index filtered to `view-workspace = public`. This keeps today's
  experience that a source lists the views it feeds, for views the reader can
  see anyway (AUTOMATE-gated as now);
- **never a foreign subscriber**, and no count of them.

### 6.2 On the view

`SHOW TRIGGERS FOR personal.ginny.path_ratings` lists the view-held legs, one
row per source:

| trigger_name | trigger_holder | event_object_table | runs_as | minimum_interval | last_fired_status |
|---|---|---|---|---|---|
| refresh__ginny__path_ratings__1a2b… | ginny.path_ratings | ginny.findings | ginny@… | 120 | enqueued |
| refresh__ginny__path_ratings__1a2b… | ginny.path_ratings | **public.security.nvd_vulnerabilities** | ginny@… | 21600 | skipped-unread |
| refresh__ginny__path_ratings__1a2b… | ginny.path_ratings | public.security.epss | ginny@… | 21600 | egress-blocked |

`event_object_table` is the source and may name another workspace. That is
fine, because the view's own SQL already names it. Gated by AUTOMATE on the
view, the holder.

### 6.3 Addressing a leg

`ALTER TRIGGER <name> ON <source> SUSPEND | OWNER TO | SET MINIMUM INTERVAL` and
`DROP TRIGGER <name> ON <source>` keep working, so names people have scripted
survive. The engine resolves `<name> ON <source>` by:

1. dataset-held trigger `<name>` on `<source>` (tasks, legacy), else
2. index lookup `(source, trigger-name = <name>)`, which gives one view (the
   name embeds the view's digest), and the leg on that view.

Authorization is AUTOMATE on the **view**. A caller without it gets "trigger
not found", identical to a name that does not exist. A view-relative form,
`ALTER TRIGGER <name> ON <view> FOR SOURCE <source>`, is not needed and is not
proposed.

---

## 7. Migration

**Recommendation: one model in the end. Every refresh trigger becomes
view-held, same-workspace included.** Two models side by side would mean every
reader (firing, jobs identity, information_schema, integrity, Studio
run-history, drop/rename refusals) has to handle both forever. The view-held
model is no worse for the same-workspace case: one index query replaces one
subcollection listing, and `set_materialized_view_owner` gets simpler.

They do **coexist during the transition**, deliberately:

1. **Dual read.** `fire_triggers` fires dataset-held refresh triggers *and*
   index subscribers. `seen_targets` already stops two triggers firing one view
   in one commit, and jobs' 60 s dedup covers anything that slips through.
   jobs resolves identity for both `holder_kind`s. information_schema lists
   both.
2. **New writes go view-held** (behind a flag, `OPTERYX_MV_VIEW_HELD_TRIGGERS`,
   default off until steps 1 and 3 are deployed).
3. **Backfill**, `scripts/migrate_refresh_triggers_to_views.py`: for each
   materialized view, in **one batch**, create a view-held leg per source,
   copying `runs-as`, `minimum-interval-seconds`, `suspended-*` and `last-fired-*`
   verbatim (no re-judging of owners; this follows the precedent of
   `backfill_refresh_trigger_identity.py`); write the index entry; delete the
   dataset-held trigger. Idempotent and resumable. Dry-run by default.
   Excludes `clickbench.hits_rugo` and anything else on the existing
   never-touch lists.
4. **Retire the dataset-held refresh path** once integrity reports zero
   dataset-held `materialized_view_refresh` triggers. Task commit triggers stay
   dataset-held. Cross-workspace task triggers are out of scope here (§9).

Studio's run-history keys steps on (holder, name) (`web.opteryx
run-history.js`, `runsForStep`). After migration the holder is the view and
the per-leg key is (view, source). The step panel needs that change in the
same release as step 2.

---

## 8. Change list, in shipping order

Each step deploys on its own and is safe if the next one never ships.

**1. opteryx-catalog (release A): read and fire both models; write the old one.**
- `VIEW_HOLDER` in `_trigger_holder`, `list_triggers(view, holder_kind="view")`,
  `claim_trigger_fire`/`release_trigger_fire`/`mark_trigger_fired` for the new
  holder.
- New module `subscriptions.py`: `add_subscriber`, `remove_subscriber`,
  `list_subscribers(source, limit, cursor)`, `subscribers_in_workspace`.
- `trigger_firing.fire_triggers`: index lookup with the K threshold;
  `_fire_refresh` for a view-held leg (status `source-missing`); dispatch
  handoff `notify_source_committed`; pre-read-gate helper shared with dispatch.
- `_materialized_views_reading` reads both models, counting same-workspace
  index entries only.
- `integrity.py`: index ↔ leg consistency (dangling entries, legs without
  entries, `subscriber-count` drift), with repair.
- `migrate_refresh_triggers_to_views.py` (not run yet).

**2. jobs.opteryx**
- `_resolve_refresh_identity`: `holder_kind == "view"` reads the leg on the
  view. The catch-up path reads the view's own legs.
- `policies_for(..., workspaces=[view-ws] + source workspaces)` for refresh
  (`interface.py:526`).
- Read gate's `feeds_another`: also ask the index whether the view is itself
  a subscribed source.
- Deploy **before** any catalog emits `holder_kind: view` provenance.

**3. dispatch.opteryx**
- `POST /api/v1/source-committed` (federator-only), paging into Cloud Tasks
  with jittered `schedule_time`, each running the catalog's firing code for its
  page.
- Manual "run now" for a view-held leg (`triggers.py`).

**4. opteryx-catalog (release B): write the new model.**
- `create_materialized_view` / `drop_materialized_view` / reconcile write and
  delete view-held legs and index entries in one batch; accept sources in any
  workspace (existence checked through the sibling root collection); minimum
  floor for foreign legs.
- `_assert_no_materialized_view_cycle` walks MV docs across workspaces (same
  database, already readable), instead of stopping at a foreign source
  (`opteryx_catalog.py:8355`).
- `set_materialized_view_owner` over the view's own legs.
- `drop_dataset` / `rename_dataset`: foreign subscribers do not block.
- Flag on in staging, then run the backfill there, then in production.

**5. opteryx-core**
- information_schema.triggers: rows for view-held legs; same-workspace legs on
  the source (§6.1); `trigger_holder` = view for them.
- `ALTER/DROP TRIGGER <name> ON <source>` resolution through the index, with
  not-found for unauthorized callers (§6.3).
- Fix `pre_parse.py:377`'s stale per-leg comment while there.
- Prerequisite, being done in another session: source detection must see
  tables read inside CTEs. Otherwise a leg is missing, and so is the egress
  check for that source.

**6. opteryx-core: lift the refusal** in `register_materialized_view`
(`opteryx_connector.py:3141-3149`). The binder's creation authorization and
the catalog's egress gate are then the only gates, as intended. Ship after
step 4 is live, because an older catalog would put a foreign leg on the
source.

**7. worker.opteryx**: the failure stamp (`worker.py:641`) already targets the
view's workspace and needs no change. Verify only.

**8. web.opteryx**: run-history (view, source) keys; the view page lists legs
with the foreign source names.

**9. optyk**: the template's feed legs set their floor; `03_reach.sql`'s manual
REFRESH note revisited.

Retire the dataset-held refresh path (§7 step 4) after the backfill has run
everywhere.

---

## 9. Open questions for you

1. **Default floor for foreign legs.** Keep 120 s and let the template set
   feed legs coarser, or enforce a platform minimum (proposed 900 s) for any
   leg whose source is in another workspace?
2. **Inline threshold K = 8**, or always hand off to dispatch, so commit
   paths never POST more than once?
3. **Auto-suspend** a leg after 30 days of continuous `egress-blocked` or
   denial, or leave it firing (and failing) until someone acts?
4. **Revoked owner's copy.** A view whose owner lost read on a source keeps
   rows they can no longer read. This is already true for same-workspace
   views. Purge or truncate on denial, or accept it?
5. **Drop and rename of `public` tables with subscribers.** This design
   allows both, and subscribers see `source-missing`. Should platform operators
   at least get an internal tool (`$subscriptions` count) before dropping a
   feed table?
6. **Which sources are allowed.** Any workspace, gated only by egress (whose
   default-on lock refuses until the source owner opts out), or an allowlist
   that starts with `public` only?
7. **Verify on live**: `public`'s egress flag is off, `public` grants `*`
   reader, and the Optyk tenants' `runs-as` principals are real accounts, so
   wildcards reach them.
8. **Who commits `public.security.*`**, and does that process hold federator
   credentials? It needs them for inline firing or the dispatch handoff, as
   every committing process already does today.
9. **One model (recommended) vs keeping dataset-held refresh triggers for
   same-workspace views.**
10. **Cross-workspace task commit triggers** (a task in `personal` fired by a
    `public` commit) would reuse the same index. In scope now or later?
