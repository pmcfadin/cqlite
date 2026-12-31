#!/usr/bin/env bash
# Self-test of the Cassandra-reads-output checker (issue #4259 D6): it must go red on every way the
# leg can prove nothing or be wrong. No Cassandra, no docker, no cargo: the tool outputs are
# synthesised in the 5.0.8 sstabledump/sstableverify shape.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
python3 -I - "$ROOT" <<'PY'
import contextlib, copy, io, json, shutil, sys, tempfile
from pathlib import Path

root = Path(sys.argv[1])
sys.path.insert(0, str(root / "scripts" / "ci"))
import cassandra_reads_output as cro

full = cro.load_cases()
doc = dict(full, cases=[c for c in full["cases"] if c["name"] == "statics"])
B = 1700000000000000
ts = lambda n: str(B + n)


def cell(name, value, at=None):
    return dict({"name": name, "value": value}, **({"tstamp": ts(at)} if at else {}))


def part(key, rows):
    return {"table kind": "REGULAR", "partition": {"key": [key], "position": 0}, "rows": rows}


def row(ck, at, cells):
    return {"type": "row", "position": 1, "clustering": [ck], "liveness_info": {"tstamp": ts(at)}, "cells": cells}


DUMP = [
    part("2", [{"type": "static_block", "position": 9, "cells": [cell("s", "only", 102)]}]),
    part("1", [{"type": "static_block", "position": 2, "cells": [cell("s", "s1b", 200)]},
               row(1, 100, [cell("v", 1)]), row(2, 101, [cell("v", 2)])]),
]
DATA = "nb-1-big-Data.db"
failed = []


def build(work):
    for verb in doc["verbs"]:
        ident = f"statics__{verb}"
        (work / "in" / ident).mkdir(parents=True)
        (work / "in" / ident / DATA).write_bytes(b"x")
        out = work / "out" / ident
        out.mkdir(parents=True)
        (out / "verify.rc").write_text("0\n")
        (out / "verify.log").write_text(f"Verifying BigTableReader:big(path='/t/{DATA}') (1B)\n")
        (out / f"{DATA}.dump.rc").write_text("0\n")
        (out / f"{DATA}.dump.err").write_text("")
        (out / f"{DATA}.dump.json").write_text(json.dumps(DUMP))


def expect(label, green, sabotage=None, cases=None):
    work = Path(tempfile.mkdtemp())
    try:
        build(work)
        if sabotage:
            sabotage(work / "out" / "statics__salvage", work)
        with contextlib.redirect_stdout(io.StringIO()):
            got = cro.check(work, cases or doc)
        if got != green:
            failed.append(f"{label}: expected {'green' if green else 'red'}")
    finally:
        shutil.rmtree(work)


def dump_edit(edit):
    def sabotage(out, work):
        dump = copy.deepcopy(DUMP)
        edit(dump)
        (out / f"{DATA}.dump.json").write_text(json.dumps(dump))
    return sabotage


expect("healthy outputs", True)
expect("verify non-zero", False, lambda o, w: (o / "verify.rc").write_text("1\n"))
expect("verify log missing", False, lambda o, w: (o / "verify.log").unlink())
expect("verify exit 0 without verifying", False, lambda o, w: (o / "verify.log").write_text("nothing\n"))
expect("dump non-zero", False, lambda o, w: (o / f"{DATA}.dump.rc").write_text("1\n"))
expect("dump missing", False, lambda o, w: (o / f"{DATA}.dump.json").unlink())
expect("dump truncated", False, lambda o, w: (o / f"{DATA}.dump.json").write_text('[{"partition"'))
expect("dump empty", False, lambda o, w: (o / f"{DATA}.dump.json").write_text("[]"))
expect("output skipped", False, lambda o, w: shutil.rmtree(o))
expect("staged input missing", False, lambda o, w: shutil.rmtree(w / "in" / "statics__salvage"))
expect("wrong value", False, dump_edit(lambda d: d[1]["rows"][1]["cells"][0].update(value=7)))
expect("wrong timestamp", False, dump_edit(lambda d: d[0]["rows"][0]["cells"][0].update(tstamp=ts(1))))
expect("lost partition", False, dump_edit(lambda d: d.pop(0)))
expect("lost row", False, dump_edit(lambda d: d[1]["rows"].pop()))
expect("rows reordered", False, dump_edit(lambda d: d[1]["rows"].insert(1, d[1]["rows"].pop())))
expect("extra liveness", False, dump_edit(lambda d: d[1]["rows"][1].update(liveness_info={"tstamp": ts(200)})))
expect("extra partition deletion", False, dump_edit(lambda d: d[0]["partition"].update(
    deletion_info={"marked_deleted": ts(1), "local_delete_time": "1"})))
expect("unknown dump field", False, dump_edit(lambda d: d[1]["rows"][1].update(surprise=1)))
expect("unknown unfiltered", False, dump_edit(lambda d: d[1]["rows"].append({"type": "range_tombstone_bound"})))
expect("zero outputs", False, cases=dict(doc, cases=[]))


def rejects(label, mutate):
    broken = copy.deepcopy(full)
    mutate(broken)
    path = Path(tempfile.mkstemp(suffix=".json")[1])
    path.write_text(json.dumps(broken))
    try:
        cro.load_cases(path)
        failed.append(f"{label}: load_cases accepted it")
    except cro.Failure:
        pass
    finally:
        path.unlink()


rejects("a shape removed", lambda d: d["cases"].pop())
rejects("a verb removed", lambda d: d["verbs"].remove("salvage"))
rejects("expected rows emptied", lambda d: d["cases"][0].update(expected=[]))

image = cro.pinned_image()
if not image.startswith("cassandra:") or "5.0.8@" not in image:
    failed.append("image is not the pin")
scratch = tempfile.mkdtemp()
with contextlib.redirect_stderr(io.StringIO()):
    if cro.main(["run", "--work", scratch, "--cqlite", "/nonexistent"]) != 1:
        failed.append("missing cqlite binary did not fail")
shutil.rmtree(scratch)

for f in failed:
    print(f"FAIL: {f}")
print(f"test_cassandra_reads_output: {'FAIL' if failed else 'PASS'}")
sys.exit(1 if failed else 0)
PY
