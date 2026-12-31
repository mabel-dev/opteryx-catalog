"""The restore drill's test workspace (docs/RESTORE_RUNBOOK.md, "The drill"). Runs against the LIVE catalog.

create                  make the workspace; refuses if it exists
fingerprint <out.json>  hash every row of every version and every catalog document
drop-table | drop-workspace
compare <a.json> <b.json>  exits 1 on any difference
"""

import hashlib
import json
import os
import sys
import time
from pathlib import Path

os.environ.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WS, ME = "restore_drill_2026_12", "restore-drill"
from google.cloud import firestore

from opteryx_catalog import OpteryxCatalog


def cat(create=False):
    return OpteryxCatalog(
        workspace=WS,
        firestore_project="mabeldev",
        firestore_database="catalogs",
        gcs_bucket="opteryx_data",
        create_if_missing=create,
    )


def morsel(start, n):
    from draken.interop.vector_sequence import vector_from_sequence as v
    from draken.morsels.morsel import Morsel

    r = range(start, start + n)
    return Morsel.from_vectors(
        ["id", "amount", "note"],
        [
            v(list(r), dtype="INT64"),
            v([(i * 7919) % 100003 for i in r], dtype="INT64"),
            v([None if i % 11 == 0 else f"row {i} é" for i in r], dtype="VARCHAR"),
        ],
    )


def read(io, path):
    from rugo.parquet import read_parquet

    with io.new_input(path).open() as f:
        data = f.read()
    with read_parquet(bytes(data)) as reader:
        return list(reader)


def rows(ds, snap=None):
    dv = ds.delete_vectors(snap)
    out = []
    for df in ds.scan(snapshot_id=snap):
        gone, base = set(dv.get(df.file_path, ())), 0
        for m in read(ds.io, df.file_path):
            cols = [m.column(c).to_pylist() for c in m.column_names]
            out += [r for i, r in enumerate(zip(*cols)) if base + i not in gone]
            base += m.num_rows
    return sorted(out, key=lambda r: r[0])


def tree(ref, out):
    for c in ref.collections():
        for d in c.list_documents():
            tree(d, out)
    s = ref.get()
    if s.exists:
        out[ref.path] = hashlib.sha256(
            json.dumps(s.to_dict(), sort_keys=True, default=str).encode()
        ).hexdigest()


def create():
    db = firestore.Client(project="mabeldev", database="catalogs")
    assert not list(db.collection(WS).list_documents()), "workspace exists"
    c = cat(True)
    c.set_workspace_properties({"listed": False, "egress_protection": True}, author=ME)
    c.create_collection("demo", author=ME)
    for name, parts in (("orders", 3), ("events", 2)):
        ds = c.create_dataset(f"demo.{name}", morsel(0, 1), author=ME)
        for p in range(parts):
            ds.append(morsel(p * 50000, 50000), author=ME, commit_message=f"part {p}")
            time.sleep(0.01)
    ds = c.load_dataset("demo.events")
    first = min(d.file_path for d in ds.scan())
    ds.delete_rows({first: range(0, 50000, 5)}, author=ME, commit_message="drill delete")
    c.create_view(
        "demo.big_orders", f"SELECT id FROM {WS}.demo.orders WHERE amount > 50000", author=ME
    )
    c.create_task("demo.noop", f"SELECT COUNT(*) FROM {WS}.demo.orders", author=ME)
    db.collection(WS).document("$favourites").collection("starred").document("restore-drill").set(
        {"note": "drill"}
    )


def fingerprint(out):
    c, r = cat(), {"tables": {}, "docs": {}}
    for n in ("orders", "events"):
        ds = c.load_dataset(f"demo.{n}")
        for s in [d.id for d in c._snapshots_collection("demo", n).stream()]:
            got = rows(ds, int(s))
            r["tables"][f"{n}@{s}"] = [len(got), hashlib.sha256(repr(got).encode()).hexdigest()]
        got = rows(c.load_dataset(f"demo.{n}"))
        r["tables"][n] = [len(got), hashlib.sha256(repr(got).encode()).hexdigest()]
    for d in c._catalog_ref.list_documents():
        tree(d, r["docs"])
    Path(out).write_text(json.dumps(r, indent=1))
    print({k: v[0] for k, v in r["tables"].items()}, len(r["docs"]), "catalog documents")


def compare(a, b):
    a, b = json.loads(Path(a).read_text()), json.loads(Path(b).read_text())
    ok = True
    for part in ("tables", "docs"):
        for k in sorted(set(a[part]) | set(b[part])):
            if a[part].get(k) != b[part].get(k):
                ok = False
                print("DIFF", part, k, a[part].get(k), b[part].get(k))
    print(
        "MATCH" if ok else "MISMATCH",
        len(a["tables"]),
        "table versions,",
        len(a["docs"]),
        "documents",
    )
    sys.exit(not ok)


cmd = sys.argv[1]
if cmd == "create":
    create()
elif cmd == "fingerprint":
    fingerprint(sys.argv[2])
elif cmd == "drop-table":
    cat().drop_dataset("demo.events", author=ME)
elif cmd == "drop-workspace":
    cat().set_workspace_properties({"deletion_protection": False}, author=ME)
    cat().drop_workspace(author=ME)
elif cmd == "compare":
    compare(sys.argv[2], sys.argv[3])
