#!/usr/bin/env python3
"""Cassandra reads our output, offline (issue #4259 design D6, issue #4496 AC3/AC4).

Stages, in order (`run` does all of them; the entry point is cassandra-reads-output.sh):

* generate: the `cqlite` binary writes one output per (case, verb) of
  test-data/cassandra-reads-output/cases.json: flush, compact, rebuild, salvage.
* tools: ONE container (pinned Cassandra 5.0.8, `--network none`, no node) runs sstabledump and
  sstableverify over every output.
* check: every expected (case, verb) must have verified and dumped, and the dumped rows must equal
  the committed expected rows. Fail closed: no outputs, a missing file, a non-zero tool, an
  unrecognised dump field or a skipped case is a failure.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CASES = ROOT / "test-data" / "cassandra-reads-output" / "cases.json"
HARNESS = Path(__file__).resolve().parent / "cassandra-reads-output"
VERSION = "5.0.8"
TIMEOUT = 600

# The floor: cases.json may grow, but it cannot lose a shape or a writer and stay green.
REQUIRED_CASES = ("deletes", "statics", "collections", "ttl")
REQUIRED_VERBS = ("flush", "compact", "rebuild", "salvage")


class Failure(Exception):
    pass


def load_cases(path=CASES):
    doc = json.loads(Path(path).read_text())
    names = [c["name"] for c in doc.get("cases", [])]
    if len(set(names)) != len(names):
        raise Failure("duplicate case names in cases.json")
    missing = [n for n in REQUIRED_CASES if n not in names]
    missing += [v for v in REQUIRED_VERBS if v not in doc.get("verbs", [])]
    if missing:
        raise Failure(f"cases.json lost required cases/verbs: {', '.join(missing)}")
    for case in doc["cases"]:
        if not case.get("expected") or not case.get("generations"):
            raise Failure(f"case {case['name']}: empty expected rows or generations")
    return doc


def table_uuid(index):
    return f"00000000-0000-0000-0000-{0x4259_0000 + index:012x}"


# ---------------------------------------------------------------------------------------------
# generate


def sh(args, log):
    proc = subprocess.run([str(a) for a in args], capture_output=True, text=True, timeout=TIMEOUT)
    with log.open("a") as fh:
        fh.write(f"$ {' '.join(str(a) for a in args)}\n{proc.stdout}{proc.stderr}")
    if proc.returncode != 0:
        raise Failure(f"writer command failed (rc={proc.returncode}), see {log}: {proc.stderr[-600:]}")


def write_generations(cqlite, write_dir, schema, generations, flush_each, log):
    """Apply the statements through the CLI. A string is CQL (`--execute`), an object is a
    mutation (`--mutation`). Flush after each generation, or only after the last one."""
    for g, statements in enumerate(generations):
        for s, statement in enumerate(statements):
            args = [cqlite, "--writable", "--write-dir", write_dir, "--schema", schema]
            if isinstance(statement, str):
                args += ["--execute", statement]
            else:
                args += ["--mutation", json.dumps(statement)]
            if s == len(statements) - 1 and (flush_each or g == len(generations) - 1):
                args.append("--flush")
            sh(args, log)


def data_files(directory):
    return sorted(Path(directory).glob("*-Data.db"))


def stage(source_dir, dest, what):
    """Copy the single generation in `source_dir` to `dest`."""
    found = data_files(source_dir)
    if len(found) != 1:
        raise Failure(f"{what}: expected exactly one Data.db in {source_dir}, found {len(found)}")
    prefix = found[0].name[: -len("Data.db")]
    dest.mkdir(parents=True)
    for component in Path(source_dir).glob(prefix + "*"):
        shutil.copy(component, dest / component.name)


def generate(cqlite, work, doc):
    keyspace = doc["keyspace"]
    plan = []
    (work / "in").mkdir(parents=True)
    (work / "gen").mkdir()
    for index, case in enumerate(doc["cases"]):
        name, table = case["name"], case["table"]
        base = work / "gen" / name
        base.mkdir()
        log = base / "writer.log"
        schema = base / "schema.cql"
        schema.write_text(
            f"CREATE KEYSPACE {keyspace} WITH replication = "
            "{'class':'SimpleStrategy','replication_factor':1};\n" + case["ddl"] + ";\n"
        )
        write_generations(cqlite, base / "one", schema, case["generations"], False, log)
        flushed = base / "one" / "data" / keyspace / table
        write_generations(cqlite, base / "many", schema, case["generations"], True, log)
        many = base / "many" / "data" / keyspace / table
        if len(case["generations"]) < 2 or len(data_files(many)) != len(case["generations"]):
            raise Failure(f"{name}: compaction input must be {len(case['generations'])} (>=2) SSTables")

        for verb in doc["verbs"]:
            out = base / f"out-{verb}"
            if verb == "flush":
                source = flushed
            elif verb == "compact":
                sh([cqlite, "compact", many, "--output", out, "--schema", schema], log)
                source = out / keyspace / table
            elif verb == "rebuild":
                sh([cqlite, "--schema", schema, "rebuild", flushed, "--table", table, "--components",
                    "index,summary,filter,digest,toc,crc,statistics", "--out", out], log)
                source = out
            elif verb == "salvage":
                sh([cqlite, "--schema", schema, "salvage", flushed, "--table", table, "--out", out], log)
                source = out / keyspace / table
            else:
                raise Failure(f"unknown verb {verb}")
            ident = f"{name}__{verb}"
            stage(source, work / "in" / ident, ident)
            plan.append((ident, keyspace, table, table_uuid(index), case["ddl"]))
    (work / "plan.tsv").write_text("".join("\t".join(row) + "\n" for row in plan))


# ---------------------------------------------------------------------------------------------
# tools


def pinned_image():
    script = f'. "{ROOT}/test-data/scripts/lib/cassandra-image.sh" && printf %s "$CQLITE_CASSANDRA_IMAGE"'
    env = {k: v for k, v in os.environ.items() if not k.startswith("CQLITE_CASSANDRA_")}
    image = subprocess.run(["bash", "-c", script], capture_output=True, text=True, env=env, check=True).stdout
    if not image.startswith("cassandra:" + VERSION + "@") or "@sha256:" not in image:
        raise Failure(f"pinned image is not {VERSION} by digest: {image!r}")
    return image


def run_tools(work, runner, cassandra_home):
    (work / "out").mkdir(exist_ok=True)
    times = {}
    if runner == "docker":
        image = pinned_image()
        started = time.monotonic()
        if subprocess.run(["docker", "image", "inspect", image], capture_output=True).returncode != 0:
            subprocess.run(["docker", "pull", "--quiet", image], check=True, timeout=TIMEOUT)
        times["image_pull_s"] = time.monotonic() - started
        command = ["docker", "run", "--rm", "--network", "none", "--user", f"{os.getuid()}:{os.getgid()}",
                   "-v", f"{work}:/work", "-v", f"{HARNESS}:/harness:ro", "--entrypoint", "bash", image,
                   "/harness/in-container.sh", "/opt/cassandra", "/work"]
    else:
        home = Path(cassandra_home or "")
        if not (home / "lib" / f"apache-cassandra-{VERSION}.jar").is_file():
            raise Failure(f"--cassandra-home {cassandra_home!r} is not an unpacked Cassandra {VERSION}")
        print(f"NOTE: local tarball {home}, NOT the pinned image (development only; CI uses docker)")
        command = ["bash", str(HARNESS / "in-container.sh"), str(home), str(work)]
    started = time.monotonic()
    proc = subprocess.run(command, timeout=TIMEOUT)
    times["invocation_s"] = time.monotonic() - started
    if proc.returncode != 0:
        raise Failure(f"tool invocation failed (rc={proc.returncode})")
    return times


# ---------------------------------------------------------------------------------------------
# check


def take(obj, allowed, where):
    extra = set(obj) - set(allowed)
    if extra:
        raise Failure(f"{where}: unrecognised sstabledump field(s) {sorted(extra)}")


def deletion(info, where):
    take(info, ("marked_deleted", "local_delete_time"), where)
    if "local_delete_time" not in info:
        raise Failure(f"{where}: deletion without local_delete_time")
    return int(info["marked_deleted"])


def cell_value(cell, live, where):
    """(value, timestamp, ttl) of a live cell, or ("del", timestamp). sstabledump omits a cell's
    tstamp, and separately its ttl, when equal to the row liveness (JsonTransformer.serializeCell,
    cassandra-5.0.8), so those are filled in from `live`. Under an expiring liveness it therefore
    cannot tell a non-expiring cell from one with the same ttl: this leg does not see that."""
    take(cell, ("name", "path", "value", "tstamp", "ttl", "expires_at", "expired", "deletion_info"), where)
    ts = int(cell["tstamp"]) if "tstamp" in cell else (live or {}).get("ts")
    if ts is None:
        raise Failure(f"{where}: cell without a timestamp")
    if "deletion_info" in cell:
        take(cell["deletion_info"], ("local_delete_time",), where)
        return {"del": ts}
    if cell.get("expired"):
        raise Failure(f"{where}: expired cell")
    out = {"v": cell["value"], "ts": ts}
    ttl = cell.get("ttl", (live or {}).get("ttl"))
    if ttl is not None:
        out["ttl"] = int(ttl)
    return out


def normalize_cells(cells, live, types, where):
    out = {}
    for cell in cells:
        name = cell["name"]
        at = f"{where} cell {name}"
        collection = types.get(name)
        if not collection:
            if name in out or "path" in cell:
                raise Failure(f"{at}: duplicate cell or unexpected path")
            out[name] = cell_value(cell, live, at)
            continue
        column = out.setdefault(name, {"cdel": None, "elems": []})
        if "path" not in cell:
            take(cell, ("name", "deletion_info"), at)
            if column["cdel"] is not None or column["elems"]:
                raise Failure(f"{at}: complex deletion repeated or out of order")
            column["cdel"] = deletion(cell["deletion_info"], at)
            continue
        value = cell_value(cell, live, at)
        if "v" not in value or "ttl" in value or len(cell["path"]) != 1:
            raise Failure(f"{at}: unexpected collection element shape")
        # A list element's path is a server-generated TimeUUID; only its order is meaningful.
        path = None if collection == "list" else cell["path"][0]
        column["elems"].append([path, value["v"], value["ts"]])
    return out


def normalize_row(row, types, where):
    kind = row.get("type")
    take(row, ("type", "position", "clustering", "liveness_info", "deletion_info", "cells"), where)
    if kind == "static_block":
        if "liveness_info" in row or "deletion_info" in row or not row.get("cells"):
            raise Failure(f"{where}: unexpected static block shape")
        return normalize_cells(row["cells"], None, types, where)
    if kind != "row":
        raise Failure(f"{where}: unexpected unfiltered type {kind!r}")
    live = None
    if "liveness_info" in row:
        info = row["liveness_info"]
        take(info, ("tstamp", "ttl", "expires_at", "expired"), where)
        if info.get("expired"):
            raise Failure(f"{where}: expired row liveness")
        live = {"ts": int(info["tstamp"])}
        if "ttl" in info:
            live["ttl"] = int(info["ttl"])
    return {
        "clustering": row.get("clustering", []),
        "liveness": live,
        "deletion": deletion(row["deletion_info"], where) if "deletion_info" in row else None,
        "cells": normalize_cells(row.get("cells", []), live, types, where),
    }


def collection_types(ddl):
    """Column name -> collection kind, read from the case's own CREATE TABLE."""
    import re

    return {name: kind for name, kind in re.findall(r"\b(\w+)\s+(list|set|map)\s*<", ddl)}


def normalize(dump, types, where):
    partitions = []
    for entry in dump:
        take(entry, ("table kind", "partition", "rows"), where)
        if entry.get("table kind") != "REGULAR":
            raise Failure(f"{where}: unexpected table kind {entry.get('table kind')!r}")
        head = entry["partition"]
        take(head, ("key", "position", "deletion_info"), where)
        at = f"{where} partition {head['key']}"
        out = {
            "key": head["key"],
            "deletion": deletion(head["deletion_info"], at) if "deletion_info" in head else None,
            "static": None,
            "rows": [],
        }
        for row in entry.get("rows", []):
            if row.get("type") == "static_block":
                if out["static"] is not None or out["rows"]:
                    raise Failure(f"{at}: static block repeated or after a row")
                out["static"] = normalize_row(row, types, at)
            else:
                out["rows"].append(normalize_row(row, types, at))
        partitions.append(out)
    return partitions


def by_key(partitions):
    # Partition order is token order: sstableverify checks it, so it is not part of the comparison.
    return sorted(partitions, key=lambda p: json.dumps(p["key"]))


def check_output(work, ident, case):
    staged = data_files(work / "in" / ident)
    out = work / "out" / ident
    if len(staged) != 1:
        raise Failure(f"{ident}: no staged output")

    def read(name):
        path = out / name
        if not path.is_file():
            raise Failure(f"{ident}: missing {name}")
        return path.read_text()

    data = staged[0].name
    log = read("verify.log")
    if read("verify.rc").strip() != "0":
        raise Failure(f"{ident}: sstableverify failed:\n{log[-2000:]}")
    if not any("Verifying " in line and data in line for line in log.splitlines()):
        raise Failure(f"{ident}: sstableverify exited 0 without verifying {data} (see {out}/verify.log)")

    if read(f"{data}.dump.rc").strip() != "0":
        raise Failure(f"{ident}: sstabledump failed: {read(data + '.dump.err')[-2000:]}")
    # sstabledump exits 0 even when reading fails part way, so the JSON and the rows are the check.
    try:
        dump = json.loads(read(f"{data}.dump.json"))
    except json.JSONDecodeError as err:
        raise Failure(f"{ident}: sstabledump output is not JSON ({err}): {read(data + '.dump.err')[-2000:]}")
    actual = by_key(normalize(dump, collection_types(case["ddl"]), ident))
    expected = by_key(case["expected"])
    canon = lambda v: json.dumps(v, sort_keys=True)
    if canon(actual) != canon(expected):
        raise Failure(f"{ident}: rows differ\n  expected {canon(expected)}\n  actual   {canon(actual)}")


def check(work, doc):
    failures, checked = [], 0
    for case in doc["cases"]:
        for verb in doc["verbs"]:
            ident = f"{case['name']}__{verb}"
            try:
                check_output(work, ident, case)
                print(f"PASS {ident}")
            except Failure as err:
                failures.append(str(err))
                print(f"FAIL {err}")
            except (KeyError, TypeError, ValueError) as err:
                failures.append(f"{ident}: malformed dump ({err!r})")
                print(f"FAIL {failures[-1]}")
            checked += 1
    if checked == 0:
        failures.append("0 outputs checked")
    print(f"cassandra-reads-output: {checked - len(failures)} of {checked} outputs passed")
    return not failures


def report_timing(work, times, outputs):
    total = work / "out" / "timing.txt"
    fields = dict(f.split("=") for f in total.read_text().split()) if total.is_file() else {}
    for key, value in times.items():
        print(f"TIMING {key}={value:.1f}")
    if {"compile_ms", "tools_ms"} <= set(fields):
        inside = (int(fields["compile_ms"]) + int(fields["tools_ms"])) / 1000
        print(f"TIMING schema_compile_s={int(fields['compile_ms']) / 1000:.1f}")
        print(f"TIMING tools_s={int(fields['tools_ms']) / 1000:.1f} "
              f"tools_per_output_s={int(fields['tools_ms']) / 1000 / outputs:.2f} outputs={outputs}")
        print(f"TIMING start_and_setup_s={times.get('invocation_s', inside) - inside:.1f}")
    for stage_name in ("dump_ms", "verify_ms"):
        values = [int(f.split("=")[1]) for p in sorted((work / "out").glob("*/timing.txt"))
                  for f in p.read_text().split() if f.startswith(stage_name)]
        if values:
            print(f"TIMING per_output_{stage_name[:-3]}_cpu_wall_s={sum(values) / len(values) / 1000:.2f}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("stage", choices=("run", "generate", "tools", "check"))
    parser.add_argument("--work", required=True, type=Path, help="scratch directory (must be new for run/generate)")
    parser.add_argument("--cqlite", type=Path, help="cqlite binary (run/generate)")
    parser.add_argument("--runner", choices=("docker", "local"), default="docker")
    parser.add_argument("--cassandra-home", help="unpacked 5.0.8 tarball, for --runner local")
    args = parser.parse_args(argv)
    work = args.work.resolve()
    try:
        doc = load_cases()
        if args.stage in ("run", "generate"):
            if not args.cqlite or not args.cqlite.is_file():
                raise Failure("--cqlite must name the built binary")
            if work.exists() and any(work.iterdir()):
                raise Failure(f"{work} is not empty: a stale output must never be judged")
            work.mkdir(parents=True, exist_ok=True)
            started = time.monotonic()
            generate(args.cqlite.resolve(), work, doc)
            print(f"TIMING generate_s={time.monotonic() - started:.1f}")
        times = {}
        if args.stage in ("run", "tools"):
            times = run_tools(work, args.runner, args.cassandra_home)
        if args.stage in ("run", "check"):
            ok = check(work, doc)
            report_timing(work, times, len(doc["cases"]) * len(doc["verbs"]))
            return 0 if ok else 1
        return 0
    except (Failure, subprocess.SubprocessError, OSError) as err:
        print(f"::error::cassandra-reads-output: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
