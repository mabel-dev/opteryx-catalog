#!/usr/bin/env python3
"""Put one workspace in another's place: `public_iceberg` becomes `public`.

    python scripts/swap_workspace.py plan  --project P --database D --from public_iceberg --to public --dir DIR
    python scripts/swap_workspace.py apply --dir DIR --confirm public
    python scripts/swap_workspace.py undo  --dir DIR --confirm public

`plan` only reads. It saves every catalog document of both workspaces in DIR, prints what a
swap would change, and lists what stops it. `apply` makes that plan's changes and no others.
`undo` puts the saved documents back.

It works on the catalog's Firestore documents with whatever Google credentials it is run
under, past every check the SQL surface makes. It never touches a data file, and never calls
the Iceberg catalog: a connected workspace only points at one.

WHAT THE NEW `--to` IS MADE OF

- Collections, tables, views, tasks, triggers, materialized views and graphs: `--from`'s, with
  its name changed to `--to`'s wherever a record or a SQL statement holds it. A refresh
  trigger's own name is a digest of its view's full name, so it is worked out again.
- Settings: `--to`'s, with only the connection and the settings about it from `--from`.
- Access rules, favourites, fieldnotes, secrets and the billing record: `--to`'s, untouched.
- For a trigger or task both have: `--to`'s `runs-as`, signal URL keys and subscribers.
- For a foreign key both have: `--to`'s cardinality, which `ADD CONSTRAINT` cannot state.
- Unique keys: both's. One only `--to` has is added, unless its table or its name is taken.

BEFORE APPLYING, stop everything that writes to either workspace. `apply` refuses if a
document has changed since the plan, because the change would be lost.

IF IT IS CUT OFF, run the same `apply` again. Finished batches are recorded in DIR.

UNDO HAS A DEADLINE. Once `--to`'s old records are gone nothing claims its old data files, and
xb500's `reclaim_orphaned_storage` may delete them from 20 hours later. Pause that job to keep
the way back open for longer.
"""

import argparse
import base64
import datetime
import gzip
import json
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from opteryx_catalog.binding import EXPIRE_SNAPSHOTS_PROPERTY
from opteryx_catalog.binding import GOOGLE_SERVICE_ACCOUNT_PROPERTY
from opteryx_catalog.binding import WRITES_PROPERTY
from opteryx_catalog.opteryx_catalog import EXTERNAL_TABLES_SUBCOLLECTION
from opteryx_catalog.opteryx_catalog import MATERIALIZED_VIEW_TYPE
from opteryx_catalog.opteryx_catalog import UNIQUE_KEYS_SUBCOLLECTION
from opteryx_catalog.opteryx_catalog import OpteryxCatalog

PROPERTIES = "$properties"
# The settings that describe the connection, so go with it.
CONNECTION_SETTINGS = (
    "catalog",
    "catalog-version-floor",
    WRITES_PROPERTY,
    "maintenance",
    EXPIRE_SNAPSHOTS_PROPERTY,
    GOOGLE_SERVICE_ACCOUNT_PROPERTY,
)
# Carried from a trigger being replaced: whose authority it runs with, and the keys that
# URLs already handed out were signed with.
KEPT_TRIGGER_FIELDS = (
    "runs-as",
    "signal-salt",
    "signal-salt-rotated-at-ms",
    "signal-salt-rotated-by",
    "signal-token",
    "signal-token-rotated-at-ms",
)
TABLES = ("datasets", EXTERNAL_TABLES_SUBCOLLECTION)
# Everywhere another workspace's record can name a table, view or task of these two.
FOREIGN_GROUPS = ("triggers", "tasks", "statement", "property_graphs")
RECLAIM_AFTER_HOURS = 20
MAX_BATCH_WRITES = 200
MAX_BATCH_BYTES = 4_000_000


class Refused(Exception):
    """Nothing was written."""


# --- Reading and saving documents ---------------------------------------------------------


def read_workspace(client, workspace: str) -> dict:
    """Every document in `workspace`, by path."""
    found = {}
    for snapshot in client.collection(workspace).recursive().stream():
        path = snapshot.reference.path
        if path.split("/", 1)[0] == workspace:
            found[path] = snapshot.to_dict()
    return found


def _pack(value):
    if isinstance(value, dict):
        return {"map": {key: _pack(item) for key, item in value.items()}}
    if isinstance(value, (list, tuple)):
        return [_pack(item) for item in value]
    if isinstance(value, bytes):
        return {"bytes": base64.b64encode(value).decode()}
    if isinstance(value, datetime.datetime):
        # Firestore's own subclass keeps nanoseconds, which isoformat() would drop.
        exact = getattr(value, "rfc3339", None)
        return {"time": exact() if exact else value.isoformat()}
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    # Better to stop than to save a copy that cannot be put back.
    raise Refused(f"cannot save a {type(value).__name__}: {value!r}")


def _unpack(value):
    if isinstance(value, list):
        return [_unpack(item) for item in value]
    if not isinstance(value, dict):
        return value
    ((kind, held),) = value.items()
    if kind == "map":
        return {key: _unpack(item) for key, item in held.items()}
    if kind == "bytes":
        return base64.b64decode(held)
    if held.endswith("Z"):
        from google.api_core.datetime_helpers import DatetimeWithNanoseconds

        return DatetimeWithNanoseconds.from_rfc3339(held)
    return datetime.datetime.fromisoformat(held)


def _private(path: Path, mode: str):
    """Open for writing, readable by nobody else: the saved documents hold sealed secrets."""
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), mode)


def save(directory: Path, plan: dict) -> None:
    packed = {**plan, **{part: _pack(plan[part]) for part in ("before", "after")}}
    body = gzip.compress(json.dumps(packed).encode())
    held = json.loads(gzip.decompress(body))
    for part in ("before", "after"):
        if _unpack(held[part]) != plan[part]:
            raise Refused(f"the saved copy of '{part}' does not read back as it was")
    with _private(directory / "plan.json.gz", "wb") as file:
        file.write(body)


def load(directory: Path) -> dict:
    plan = json.loads(gzip.decompress((directory / "plan.json.gz").read_bytes()))
    return {**plan, **{part: _unpack(plan[part]) for part in ("before", "after")}}


# --- Names --------------------------------------------------------------------------------


def _mention(workspace: str) -> re.Pattern:
    """`workspace` as the first part of a dotted name, quoted or not."""
    return re.compile(
        rf"(?<![\w.$\-\"`])([\"`]?){re.escape(workspace)}\1(?=\s*\.\s*[\w\"`])", re.IGNORECASE
    )


def _strings(value):
    if isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _strings(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _strings(item)
    elif isinstance(value, str):
        yield value


def mentions(value, workspace: str) -> bool:
    pattern = _mention(workspace)
    return any(text == workspace or pattern.search(text) for text in _strings(value))


def renamed(value, source: str, target: str):
    """`value` with every name in `source` made one in `target`, keys included."""
    pattern = _mention(source)

    def walk(item):
        if isinstance(item, dict):
            return {walk(key): walk(held) for key, held in item.items()}
        if isinstance(item, (list, tuple)):
            return [walk(held) for held in item]
        if isinstance(item, str):
            if item == source:
                return target
            return pattern.sub(rf"\g<1>{target}\g<1>", item)
        return item

    return walk(value)


def _workspace_of(name: str | None) -> str | None:
    return name.split(".", 1)[0] if name and name.count(".") >= 2 else None


# --- The plan -----------------------------------------------------------------------------


def _objects(tree: dict) -> dict:
    """`collection.name` -> what it is, for everything in a workspace that has a name."""
    found = {}
    for path, data in tree.items():
        parts = path.split("/")
        if len(parts) != 4 or parts[1].startswith("$"):
            continue
        kind = {"views": "view", "tasks": "task", "property_graphs": "graph"}.get(parts[2])
        if parts[2] in TABLES:
            kind = "table"
            if data.get("dataset-type") == MATERIALIZED_VIEW_TYPE:
                kind = "materialized view"
        name = f"{parts[1]}.{parts[3]}"
        # A connected workspace has two records of a materialized view; one says it is one.
        if kind and found.get(name) != "materialized view":
            found[name] = kind
    return found


def _listed_tables(tree: dict) -> set:
    return {
        f"{parts[1]}.{parts[3]}"
        for parts in (path.split("/") for path in tree)
        if len(parts) == 4 and parts[2] == "datasets"
    }


def _by_holder(tree: dict, subcollection: str) -> dict:
    """Documents of `subcollection`, by (collection, 'table' or 'tasks', holder, id): a table's
    are under `datasets` in one kind of workspace and `external-tables` in the other."""
    found = {}
    for path in tree:
        parts = path.split("/")
        if len(parts) == 6 and parts[4] == subcollection and not parts[1].startswith("$"):
            holder = "table" if parts[2] in TABLES else parts[2]
            found[(parts[1], holder, parts[3], parts[5])] = path
    return found


def _relationships(tree: dict) -> dict:
    """Foreign keys, by (collection, 'table', name) and the columns they join, which tell one
    from another whatever it is called."""
    fields = ("column", "references-collection", "references-dataset", "references-column")
    return {
        (*key[:3], *(tree[path].get(field) for field in fields)): tree[path]
        for key, path in _by_holder(tree, "relationships").items()
    }


def _unique_keys(tree: dict) -> dict:
    """Unique keys, by (collection, 'table', name) and the column each is on."""
    return {
        (*key[:3], tree[path].get("column")): tree[path]
        for key, path in _by_holder(tree, UNIQUE_KEYS_SUBCOLLECTION).items()
    }


class Plan:
    def __init__(self, source: str, target: str, before: dict):
        self.source, self.target = source, target
        self.old = {p: d for p, d in before.items() if p.startswith(f"{target}/")}
        self.new = {p: d for p, d in before.items() if p.startswith(f"{source}/")}
        self.made: dict = {}
        self.notes: list[str] = []
        self.blockers: dict[str, str] = {}

    def block(self, key: str, why: str) -> None:
        self.blockers[key] = why

    def build(self, foreign: dict) -> None:
        self._settings()
        self._definitions()
        self._kept_documents()
        self._carried()
        self._differences()
        self._foreign(foreign)

    def _settings(self) -> None:
        old = self.old.get(f"{self.target}/{PROPERTIES}")
        new = self.new.get(f"{self.source}/{PROPERTIES}")
        for name, properties in ((self.target, old), (self.source, new)):
            if properties is None:
                raise Refused(f"there is no workspace {name}")
            if properties.get("locked-by") is not None:
                self.block(f"locked:{name}", f"{name} is locked by {properties['locked-by']}")
        if not new.get("catalog"):
            raise Refused(f"{self.source} is not connected to a catalog")
        if old.get("catalog"):
            raise Refused(f"{self.target} is already connected to a catalog")
        made = {k: v for k, v in old.items() if k not in CONNECTION_SETTINGS}
        made |= {k: new[k] for k in CONNECTION_SETTINGS if k in new}
        self.made[f"{self.target}/{PROPERTIES}"] = made
        for key in sorted(old.keys() | new.keys()):
            if key in ("catalog", "timestamp-ms", "created-at-ms", "author"):
                continue
            if old.get(key) != new.get(key):
                self.notes.append(
                    f"setting {key}: {made.get(key)!r} "
                    f"({self.target} had {old.get(key)!r}, {self.source} {new.get(key)!r})"
                )

    def _definitions(self) -> None:
        for path, data in self.new.items():
            parts = path.split("/")
            if parts[1].startswith("$"):
                continue
            # A name with a dot after it: `public` alone is a column of one of its tables.
            if any(_mention(self.target).search(text) for text in _strings(data)):
                self.block(
                    f"names-{self.target}:{path}",
                    f"{path} already names {self.target}, which will come to mean the new one",
                )
            made = renamed(data, self.source, self.target)
            parts[0] = self.target
            view = data.get("target-view") if _is_trigger(path) else None
            if view and parts[5] == OpteryxCatalog._mv_trigger_name(view):
                parts[5] = made["name"] = OpteryxCatalog._mv_trigger_name(made["target-view"])
            left = [t for t in _strings(made) if self.source.lower() in t.lower()]
            if left:
                self.block(
                    f"left:{path}", f"{path} would still say {self.source}: {left[0][:160]!r}"
                )
            self.made["/".join(parts)] = made

    def _kept_documents(self) -> None:
        for path, data in self.old.items():
            place = path.split("/")[1]
            if place.startswith("$") and path != f"{self.target}/{PROPERTIES}":
                self.made[path] = data
        left = {}
        for path in self.new:
            place = path.split("/")[1]
            if place.startswith("$") and path != f"{self.source}/{PROPERTIES}":
                left.setdefault(place, []).append(path)
        for place, paths in sorted(left.items()):
            why = f"{len(paths)} document(s) in {self.source}'s {place} are not brought across"
            if place == "$secrets":
                # Sealed to the workspace's name: they would not open under another.
                self.block("secrets", f"{why}; create those secrets in {self.target}")
            else:
                self.notes.append(why)
        if not any("/$policies/access/" in path for path in self.old):
            self.block("policies", f"{self.target} has no access rules; nobody could read it")

    def _carried(self) -> None:
        made = _by_holder(self.made, "triggers")
        for key, path in _by_holder(self.old, "triggers").items():
            ours = made.get(key)
            if ours is None:
                continue
            old, new = self.old[path], self.made[ours]
            name = f"{key[0]}.{key[2]} / {key[3]}"
            for field in KEPT_TRIGGER_FIELDS:
                if old.get(field) and old[field] != new.get(field):
                    if field == "runs-as":
                        self.notes.append(
                            f"trigger {name} runs as {old[field]}, not {new.get(field)}"
                        )
                    new[field] = old[field]
            for field in ("suspended-at-ms", "minimum-interval-seconds", "schedule"):
                if old.get(field) != new.get(field):
                    self.notes.append(
                        f"trigger {name}: {field} becomes {new.get(field)!r}, "
                        f"was {old.get(field)!r}"
                    )
        self._carried_unique_keys()
        # ADD CONSTRAINT records many_to_one whatever the relationship is.
        made = _relationships(self.made)
        for key, old in _relationships(self.old).items():
            new, kept = made.get(key), old.get("cardinality")
            if new and kept not in (None, "many_to_one") and new["cardinality"] == "many_to_one":
                self.notes.append(
                    f"foreign key {key[0]}.{key[2]} / {new['name']} is {kept}, not many_to_one"
                )
                new["cardinality"] = kept
        made = _by_holder(self.made, "listeners")
        for key, path in _by_holder(self.old, "listeners").items():
            collection, holder, name, user = key
            place = EXTERNAL_TABLES_SUBCOLLECTION if holder == "table" else holder
            record = f"{self.target}/{collection}/{place}/{name}"
            if key not in made and record in self.made:
                self.made[f"{record}/listeners/{user}"] = self.old[path]
        for path, data in self.old.items():
            here = self.made.get(path, {}) if path.count("/") == 1 else {}
            if here and "$" not in path and data.get("description"):
                here["description"] = here.get("description") or data["description"]

    def _carried_unique_keys(self) -> None:
        made, tables = _unique_keys(self.made), _listed_tables(self.made)
        taken = {
            key
            for held in ("relationships", UNIQUE_KEYS_SUBCOLLECTION)
            for key in _by_holder(self.made, held)
        }
        for key, data in _unique_keys(self.old).items():
            collection, _, table, _ = key
            if key in made or f"{collection}.{table}" not in tables:
                continue
            if (*key[:3], data["name"]) in taken:  # named among the losses
                continue
            record = f"{self.target}/{collection}/{EXTERNAL_TABLES_SUBCOLLECTION}/{table}"
            self.made.setdefault(
                record, {"workspace": self.target, "collection": collection, "name": table}
            )
            self.made[f"{record}/{UNIQUE_KEYS_SUBCOLLECTION}/{data['name']}"] = data
            self.notes.append(f"unique key {collection}.{table} / {data['name']} is kept")
            # As `declare_unique_key` does to the foreign keys already on the column.
            for link, row in _relationships(self.made).items():
                declared = link[:4] == key and row.get("origin") != "inferred"
                if declared and row.get("cardinality") == "many_to_one":
                    row["cardinality"] = "one_to_one"
                    row["cardinality-without-key"] = "many_to_one"

    def _differences(self) -> None:
        old, new = _objects(self.old), _objects(self.new)
        tables = _listed_tables(self.new)
        for name, kind in sorted(old.items()):
            if name not in new or (kind == "table" and name not in tables):
                self.block(f"missing:{name}", f"the {kind} {name} is not in {self.source}")
            elif new[name] != kind:
                self.block(f"kind:{name}", f"{name} was a {kind} and becomes a {new[name]}")
        for name, kind in sorted(new.items()):
            if name not in old:
                self.notes.append(f"new {kind}: {name}")
        ours, theirs = _by_holder(self.made, "triggers"), _by_holder(self.old, "triggers")
        for key, path in sorted(theirs.items()):
            if key not in ours and f"{key[0]}.{key[2]}" in new:
                data = self.old[path]
                wanted = data.get("target-view") or data.get("target-task")
                self.block(
                    f"trigger:{key[0]}.{key[2]}/{key[3]}",
                    f"trigger {key[3]} on {key[0]}.{key[2]} (runs {wanted}) has no counterpart",
                )
        lost = {}
        for what, found in (
            ("relationships", _relationships),
            ("unique keys", _unique_keys),
            ("tags", lambda tree: _by_holder(tree, "tags")),
        ):
            kept = found(self.made)
            for key in found(self.old):
                if key not in kept:
                    lost.setdefault(what, []).append(f"{key[0]}.{key[2]}")
        for path, data in self.old.items():
            parts = path.split("/")
            if len(parts) == 4 and parts[2] == "datasets" and data.get("description"):
                now = self.made.get(path, {}).get("description")
                if not now:
                    lost.setdefault("table descriptions", []).append(f"{parts[1]}.{parts[3]}")
        for what, where in sorted(lost.items()):
            self.notes.append(f"LOST: {len(where)} {what}, on {', '.join(sorted(set(where)))}")

    def _foreign(self, foreign: dict) -> None:
        """Records in other workspaces that the swap would leave pointing at nothing."""
        there = _objects({p: d for p, d in self.made.items() if p.startswith(f"{self.target}/")})
        for path, data in foreign.items():
            if mentions(data, self.source):
                self.block(f"foreign:{path}", f"{path} names {self.source}, which goes away")
            for wanted in (data.get("target-view"), data.get("target-task")):
                if _workspace_of(wanted) == self.target and wanted.split(".", 1)[1] not in there:
                    self.block(f"foreign:{path}", f"{path} runs {wanted}, which goes away")
        for path, data in self.old.items():
            if path.split("/")[-2] == "forks":
                fork = data.get("fork") or path
                if _workspace_of(fork) not in (self.target, self.source):
                    self.block(
                        f"fork:{fork}",
                        f"{fork} is a fork that reads {'.'.join(path.split('/')[1:4:2])}'s files, "
                        "which nothing would keep",
                    )


def read_foreign(client, workspaces: tuple) -> dict:
    """Other workspaces' records that can name an object in these, by path."""
    found = {}
    for root in client.collections():
        if root.id not in workspaces:
            snapshot = root.document(PROPERTIES).get()
            if snapshot.exists:
                found[snapshot.reference.path] = snapshot.to_dict()
    for group in FOREIGN_GROUPS:
        for snapshot in client.collection_group(group).stream():
            path = snapshot.reference.path
            if path.split("/", 1)[0] in workspaces:
                continue
            data = snapshot.to_dict()
            if group == "statement":
                if not any(mentions(data, workspace) for workspace in workspaces):
                    continue
                # Earlier versions of a definition are history, and run nowhere.
                holder, _, statement = path.rsplit("/", 2)
                current = client.document(holder).get().to_dict() or {}
                if str(current.get("statement-id")) != statement:
                    continue
            found[path] = data
    return found


def make_plan(client, source: str, target: str) -> tuple[Plan, dict]:
    before = read_workspace(client, source) | read_workspace(client, target)
    plan = Plan(source, target, before)
    plan.build(read_foreign(client, (source, target)))
    return plan, before


def _changed_lines(plan: Plan) -> list[str]:
    """The SQL that is changed by the new name, as it will read."""
    shown = []
    for path, data in sorted(plan.new.items()):
        for field in ("sql", "statement"):
            text = data.get(field) if isinstance(data, dict) else None
            if isinstance(text, str) and mentions(text, plan.source):
                shown.append(f"  {path}")
                for line in renamed(text, plan.source, plan.target).splitlines():
                    if _mention(plan.target).search(line):
                        shown.append(f"      {line.strip()[:200]}")
    return shown


def describe(plan: Plan, accepted: set) -> str:
    kinds = {}
    for kind in _objects(plan.new).values():
        kinds[kind] = kinds.get(kind, 0) + 1
    lines = [
        f"{plan.source} becomes {plan.target}",
        "  " + ", ".join(f"{count} {kind}(s)" for kind, count in sorted(kinds.items())),
        f"  {len(plan.old)} documents of {plan.target} and {len(plan.new)} of {plan.source} saved",
        "",
        "Statements that change:",
        *(_changed_lines(plan) or ["  none"]),
        "",
        "Worth knowing:",
        *([f"  - {note}" for note in plan.notes] or ["  nothing"]),
    ]
    if accepted & plan.blockers.keys():
        lines += ["", "Accepted:"]
        lines += [f"  - {plan.blockers[key]}" for key in sorted(accepted & plan.blockers.keys())]
    left = [key for key in sorted(plan.blockers) if key not in accepted]
    if left:
        lines += ["", "STOPS THE SWAP (put right, or repeat plan with --accept and the name):"]
        for key in left:
            lines += [f"  - {plan.blockers[key]}", f"      --accept '{key}'"]
    return "\n".join(lines)


# --- Making the changes -------------------------------------------------------------------


def _is_trigger(path: str) -> bool:
    return path.count("/") == 5 and path.split("/")[4] == "triggers"


def operations(plan: dict) -> list[tuple[str, dict | None]]:
    """Every write of a plan in order; None deletes. Triggers go first and come back last, so
    none is ever live in both workspaces, and the connection switches tables over at once."""
    source, target = plan["source"], plan["target"]
    before, made = plan["before"], plan["after"]
    settings, last = f"{target}/{PROPERTIES}", f"{source}/{PROPERTIES}"

    ours = sorted(path for path in before if path.startswith(f"{source}/"))
    gone = sorted(p for p in before if p.startswith(f"{target}/") and p not in made)
    changed = sorted(p for p in made if p != settings and before.get(p) != made[p])
    return [
        *((path, None) for path in ours if _is_trigger(path)),
        *((path, None) for path in gone if _is_trigger(path)),
        (settings, made[settings]),
        *((path, None) for path in gone if not _is_trigger(path)),
        *((path, made[path]) for path in changed if not _is_trigger(path)),
        *((path, made[path]) for path in changed if _is_trigger(path)),
        *((path, None) for path in ours if not _is_trigger(path) and path != last),
        (last, None),
    ]


def _batches(writes: list):
    batch, size = [], 0
    for path, data in writes:
        weight = 100 if data is None else len(json.dumps(_pack(data)))
        if batch and (len(batch) >= MAX_BATCH_WRITES or size + weight > MAX_BATCH_BYTES):
            yield batch
            batch, size = [], 0
        batch.append((path, data))
        size += weight
    if batch:
        yield batch


def write_all(client, writes: list, done=lambda batch: None) -> None:
    for batch in _batches(writes):
        request = client.batch()
        for path, data in batch:
            if data is None:
                request.delete(client.document(path))
            else:
                request.set(client.document(path), data)
        request.commit()
        done(batch)


def _finished(directory: Path) -> set:
    journal = directory / "applied.jsonl"
    if not journal.exists():
        return set()
    # A line cut short by a crash is a batch to look at again, not a finished one.
    lines = journal.read_text().split("\n")[:-1]
    return {path for line in lines for path in json.loads(line)}


def apply(client, directory: Path, say=print) -> None:
    plan = load(directory)
    if plan["blockers"]:
        raise Refused("the plan has something that stops it; see summary.txt")
    if (directory / "undone").exists():
        raise Refused("this plan was undone; make a new one")
    source, target = plan["source"], plan["target"]
    before, made = plan["before"], plan["after"]
    finished = _finished(directory)
    writes = [(path, data) for path, data in operations(plan) if path not in finished]
    now = read_workspace(client, source) | read_workspace(client, target)

    # Each document is as the plan found it, or as a batch cut off after its commit left it.
    waiting = {path for path, _ in writes}
    moved = [
        path for path, data in writes if now.get(path) != before.get(path) and now.get(path) != data
    ]
    known = before.keys() | made.keys()
    moved += [path for path in now if path not in known]
    if not finished:
        moved += [p for p in before if p not in waiting and now.get(p) != before[p]]
    if moved:
        raise Refused(
            f"{len(moved)} document(s) changed since the plan, so something is still writing: "
            f"{', '.join(sorted(set(moved))[:8])}. "
            + (
                "The swap is part done: `undo` puts everything back."
                if finished
                else "Stop it and plan again."
            )
        )

    if not finished:
        with _private(directory / "started", "w") as file:
            file.write(str(time.time()))
    with open(directory / "applied.jsonl", "a", opener=_append_private) as journal:

        def done(batch):
            journal.write(json.dumps([path for path, _ in batch]) + "\n")
            journal.flush()
            os.fsync(journal.fileno())
            say(f"  {len(batch)} documents, to {batch[-1][0]}")

        if finished and not (directory / "applied.jsonl").read_bytes().endswith(b"\n"):
            journal.write("\n")
        write_all(client, writes, done)

    now = read_workspace(client, source) | read_workspace(client, target)
    absent = sorted(path for path in made if path not in now)
    extra = sorted(path for path in now if path not in made)
    if absent or extra:
        raise RuntimeError(
            f"written, but {len(absent)} document(s) are missing and {len(extra)} should have "
            f"gone: {', '.join((absent + extra)[:8])}"
        )
    say(f"{source} is now {target}: {len(made)} documents")


def _append_private(path, flags):
    return os.open(path, flags, 0o600)


def undo(client, directory: Path, files_kept: bool = False, say=print) -> None:
    plan = load(directory)
    source, target, before = plan["source"], plan["target"], plan["before"]
    started = directory / "started"
    if not started.exists():
        raise Refused("this plan was never applied")
    hours = (time.time() - float(started.read_text())) / 3600
    if hours >= RECLAIM_AFTER_HOURS and not files_kept:
        raise Refused(
            f"it was applied {hours:.0f} hours ago, so {target}'s old data files may have been "
            "deleted. Check they are there, then repeat with --files-kept"
        )
    now = read_workspace(client, source) | read_workspace(client, target)
    settings = f"{target}/{PROPERTIES}"

    def ours(path):
        # The swap leaves the target's other `$` documents alone, so what they say now stands.
        return path == settings or not path.startswith(f"{target}/$")

    gone = sorted(p for p in now if ours(p) and p not in before)
    back = sorted(p for p in before if ours(p) and p != settings and now.get(p) != before[p])
    write_all(
        client,
        [
            *((path, None) for path in gone if _is_trigger(path)),
            *((path, before[path]) for path in back if not _is_trigger(path)),
            (settings, before[settings]),
            *((path, None) for path in gone if not _is_trigger(path)),
            *((path, before[path]) for path in back if _is_trigger(path)),
        ],
        lambda batch: say(f"  {len(batch)} documents, to {batch[-1][0]}"),
    )
    with _private(directory / "undone", "w") as file:
        file.write(str(time.time()))
    say(f"{target} and {source} are as they were when the plan was made")


# --- Command line -------------------------------------------------------------------------


def connect(project: str, database: str):
    from google.cloud import firestore

    return firestore.Client(project=project, database=database)


def main(arguments=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    commands = parser.add_subparsers(dest="command", required=True)
    planning = commands.add_parser("plan", help="read, save and report; change nothing")
    planning.add_argument("--project", required=True)
    planning.add_argument("--database", required=True)
    planning.add_argument("--from", dest="source", required=True)
    planning.add_argument("--to", dest="target", required=True)
    planning.add_argument("--accept", action="append", default=[], metavar="NAME")
    for name in ("apply", "undo"):
        changing = commands.add_parser(name)
        changing.add_argument("--confirm", required=True, metavar="WORKSPACE")
        if name == "undo":
            changing.add_argument("--files-kept", action="store_true")
    for command in commands.choices.values():
        command.add_argument("--dir", type=Path, required=True)
    options = parser.parse_args(arguments)

    try:
        if options.command == "plan":
            return _plan(options)
        plan = load(options.dir)
        if options.confirm != plan["target"]:
            raise Refused(f"--confirm must name the workspace being replaced, {plan['target']}")
        client = connect(plan["project"], plan["database"])
        if options.command == "apply":
            apply(client, options.dir)
        else:
            undo(client, options.dir, options.files_kept)
    except Refused as refusal:
        print(f"Refused, nothing written: {refusal}", file=sys.stderr)
        return 1
    return 0


def _plan(options) -> int:
    if options.source == options.target:
        raise Refused("the two workspaces are the same")
    if (options.dir / "started").exists():
        raise Refused(f"{options.dir} holds a swap that was applied; use another folder")
    client = connect(options.project, options.database)
    plan, before = make_plan(client, options.source, options.target)
    accepted = set(options.accept)
    unknown = accepted - plan.blockers.keys()
    if unknown:
        raise Refused(f"--accept names nothing that stops the swap: {', '.join(sorted(unknown))}")
    options.dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    save(
        options.dir,
        {
            "project": options.project,
            "database": options.database,
            "source": plan.source,
            "target": plan.target,
            "blockers": sorted(plan.blockers.keys() - accepted),
            "before": before,
            "after": plan.made,
        },
    )
    summary = describe(plan, accepted)
    with _private(options.dir / "summary.txt", "w") as file:
        file.write(summary + "\n")
    print(summary)
    return 1 if plan.blockers.keys() - accepted else 0


if __name__ == "__main__":
    sys.exit(main())
