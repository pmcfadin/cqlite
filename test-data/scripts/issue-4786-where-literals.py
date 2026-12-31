#!/usr/bin/env python3
"""Build the issue #4786 fixture and its oracle from a real Cassandra 5.0.8.

Runs INSIDE the Cassandra container (see generate-issue-4786-where-literals.sh).
It writes two SSTables per table (one `nodetool flush` after each half of the
rows), then asks Cassandra every WHERE clause the CQLite test replays and
records the rows (the `n` column) or the refusal. No expected value is computed
here: Cassandra is the only authority.

Usage: issue-4786-where-literals.py <output-dir>
"""
import glob
import json
import os
import subprocess
import sys

sys.path.insert(0, glob.glob("/opt/cassandra/lib/cassandra-driver-internal-only-*.zip")[0]
                + "/" + "cassandra-driver-3.29.0")
from cassandra.cluster import Cluster  # noqa: E402

KS = "lit4786"
BIG = "123456789012345678901234567890"
U1 = "11111111-1111-4111-8111-111111111111"
U2 = "22222222-2222-4222-9222-222222222222"
T1 = "50554d6e-29bb-11e5-b345-feff819cdc9f"
T2 = "60554d6e-29bb-11e5-b345-feff819cdc9f"
T3 = "50554d6e-29bb-11e6-b345-feff819cdc9f"
FLOATS = ["-Infinity", "-1.5", "-0.0", "0.0", "1.1", "5.5", "Infinity", "NaN"]
FLOAT_PROBES = ["1.1", "-0.0", "0.0", "0", "5.50", "1.10000001", "1e0", "NaN",
                "Infinity", "-Infinity", "'1.1'", "true"]
TEXTS = ["'a'", "'A'", "'ab'", "'b'", "'it''s'", "'é'", "'10'", "'9'", r"'a\nb'"]

# type -> (stored literals, probe literals)
TYPES = {
    "tinyint": (["-128", "-1", "0", "5", "127"],
                ["5", "-1", "6", "128", "-129", "5.0", "'5'", "true"]),
    "smallint": (["-32768", "-1", "0", "5", "32767"],
                 ["5", "-1", "6", "32768", "'5'", "5.0"]),
    "int": (["-2147483648", "-1", "0", "5", "2147483647"],
            ["5", "-1", "6", "2147483648", "'5'", "5.5", "0x05"]),
    "bigint": (["-9223372036854775808", "-1", "0", "5", "9223372036854775807"],
               ["5", "-9223372036854775808", "9223372036854775807",
                "9223372036854775808", "'5'", "5.5"]),
    "varint": (["-" + BIG, "-129", "-128", "-1", "0", "5", "127", "128", "255",
                "256", BIG],
               ["5", "-129", "127", "128", "256", BIG, "-" + BIG, "6", "5.0", "'5'"]),
    "decimal": (["-10.5", "-1", "0", "5.5", "5.50", "9", "10", "100.001",
                 "0.00000000000000000000001", "12345678901234567890.123456789"],
                ["5.5", "5.50", "5.500", "10", "10.0", "1e1", "-10.50", "9", "0",
                 "12345678901234567890.123456789", "0.1", "'5.5'", "true"]),
    "float": (FLOATS, FLOAT_PROBES),
    "double": (FLOATS, FLOAT_PROBES),
    "boolean": (["false", "true"], ["true", "false", "TRUE", "1", "'true'"]),
    "text": (TEXTS, ["'a'", "'ab'", "'it''s'", "'é'", "'9'", "'10'", "'z'",
                     "$$a$$", r"'a\nb'", "5", "true"]),
    "ascii": (["'a'", "'b'", "'ab'"], ["'a'", "'ab'", "'é'", "5"]),
    "varchar": (["'a'", "'b'", "'ab'"], ["'a'", "'b'", "5"]),
    "blob": (["0x00", "0x01", "0x0102", "0x80", "0xff"],
             ["0x01", "0X0102", "0xFF", "0x7f", "'0x01'", "1"]),
    "timestamp": (["'1969-12-31 23:59:59+0000'", "'2023-11-14 22:13:20+0000'",
                   "'2023-11-14 22:13:20.123+0000'", "'2026-01-01+0000'",
                   "'2026-12-31 12:00+0100'"],
                  ["'2023-11-14 22:13:20+0000'", "'2023-11-14T22:13:20Z'",
                   "'2023-11-14 22:13:20'", "'2023-11-14 23:13:20+01:00'",
                   "'2023-11-14 22:13:20 UTC'", "1700000000000", "'1700000000000'",
                   "'2023-11-14 22:13:20.123000+0000'", "'2026-01-01'",
                   "'2026-01-01T00:00Z'", "-1000", "'2023-11-14 22:13:20.1+00'",
                   "'not a date'", "1.5", "true"]),
    "date": (["'1969-12-31'", "'1970-01-01'", "'2023-11-14'", "'2026-12-31'"],
             ["'2023-11-14'", "2147503323", "'2147503323'", "2147483648", "19675",
              "'1970-01-01'", "'2023-11-31'", "'2023-1-1'", "'abc'", "-1", "1.5"]),
    "time": (["'00:00:00'", "'08:12:54'", "'13:30:54.234'", "'23:59:59.999999999'"],
             ["'08:12:54'", "'08:12:54.000000000'", "29574000000000",
              "'29574000000000'", "'8:12:54'", "0", "'25:00:00'", "-1", "'08:12'"]),
    "uuid": ([U1, U2, T1], [U1, T1, "33333333-3333-4333-8333-333333333333",
                            "'" + U1 + "'", "5"]),
    "timeuuid": ([T1, T2, T3], [T1, T3, U1, "'" + T1 + "'", "5"]),
    "inet": (["'10.0.0.1'", "'10.0.0.2'", "'9.0.0.1'", "'192.168.1.1'", "'::1'",
              "'2001:db8::1'"],
             ["'10.0.0.1'", "'::1'", "'2001:0db8:0000:0000:0000:0000:0000:0001'",
              "'::ffff:10.0.0.1'", "'10.0.0.3'", "'nonsense'", "167772161"]),
}
DURATIONS = ["1h30m", "90m", "1mo2d", "1y", "-2d", "3s4ms5us6ns"]
DURATION_PROBES = ["1h30m", "90m", "1H30M", "PT1H30M", "P1Y", "-2d", "3s4ms5us6ns",
                   "1d", "'1h30m'", "5"]
RANGE_OPS = ["<", "<=", ">", ">="]
ALL_OPS = ["="] + RANGE_OPS


def dedup_clustering(cql_type, values):
    # 5.5 and 5.50 are one clustering row in a decimal-clustered partition.
    return [v for v in values if not (cql_type == "decimal" and v == "5.50")]


def rows_for(cql_type, values):
    """(n, pk, ck, v) for one table."""
    wide = dedup_clustering(cql_type, values)
    rows = [(j, values[0], ck, ck) for j, ck in enumerate(wide)]
    rows += [(100 + i, v, v, v) for i, v in enumerate(values) if i > 0]
    return rows


def queries_for(cql_type, values, probes):
    first, second = values[0], values[1]
    out = []
    for lit in probes:
        out.append("pk = %s" % lit)
        out.append("pk IN (%s, %s)" % (lit, second))
        out += ["pk %s %s ALLOW FILTERING" % (op, lit) for op in RANGE_OPS]
        out += ["pk = %s AND ck %s %s" % (first, op, lit) for op in ALL_OPS]
        out.append("pk = %s AND ck IN (%s, %s)" % (first, lit, second))
        out += ["v %s %s ALLOW FILTERING" % (op, lit) for op in ALL_OPS]
        out.append("ck = %s ALLOW FILTERING" % lit)
    return out


def main(out_dir):
    session = Cluster(["127.0.0.1"]).connect()
    session.default_timeout = 60
    session.execute("DROP KEYSPACE IF EXISTS %s" % KS)
    session.execute("CREATE KEYSPACE %s WITH replication = "
                    "{'class':'SimpleStrategy','replication_factor':1}" % KS)
    options = "WITH compression = {'enabled': false}"
    ddl, tables, updates = [], {}, []
    for cql_type, (values, probes) in TYPES.items():
        name = "t_" + cql_type
        ddl.append("CREATE TABLE %s.%s (pk %s, ck %s, v %s, n int, PRIMARY KEY (pk, ck))"
                   % (KS, name, cql_type, cql_type, cql_type))
        inserts = ["INSERT INTO %s.%s (pk, ck, v, n) VALUES (%s, %s, %s, %d)"
                   % (KS, name, pk, ck, v, n)
                   for n, pk, ck, v in rows_for(cql_type, values)]
        tables[name] = (inserts, queries_for(cql_type, values, probes))
        # Row n=0 is flushed with v=values[0] and then overwritten, so a filter on
        # `v` has to see the reconciled cell across the two SSTables.
        updates.append("UPDATE %s.%s SET v = %s WHERE pk = %s AND ck = %s"
                       % (KS, name, values[1], values[0], values[0]))

    # Static columns, one per type, in ONE SSTable: merging a static row across
    # SSTables is broken independently of literal types (issue #3168).
    columns = ", ".join("s_%s %s static" % (t, t) for t in TYPES)
    ddl.append("CREATE TABLE %s.t_static (pk int, ck int, %s, n int, PRIMARY KEY (pk, ck))"
               % (KS, columns))
    static_inserts = []
    for i in range(max(len(values) for values, _ in TYPES.values())):
        names = ", ".join("s_%s" % t for t in TYPES)
        literals = ", ".join(values[i % len(values)] for values, _ in TYPES.values())
        static_inserts.append("INSERT INTO %s.t_static (pk, ck, %s, n) VALUES (%d, 0, %s, %d)"
                              % (KS, names, i, literals, i))
    tables["t_static"] = ([], ["s_%s = %s ALLOW FILTERING" % (t, lit)
                               for t, (_, probes) in TYPES.items() for lit in probes])

    ddl.append("CREATE TABLE %s.t_duration (pk int PRIMARY KEY, v duration, n int)" % KS)
    tables["t_duration"] = (
        ["INSERT INTO %s.t_duration (pk, v, n) VALUES (%d, %s, %d)" % (KS, i, d, i)
         for i, d in enumerate(DURATIONS)],
        ["v = %s ALLOW FILTERING" % p for p in DURATION_PROBES]
        + ["v > 1h ALLOW FILTERING"])

    ddl.append("CREATE TABLE %s.t_composite (a varint, b date, c timestamp, v decimal, "
               "n int, PRIMARY KEY ((a, b), c))" % KS)
    stamps = ["'2023-01-01+0000'", "'2024-01-01+0000'", "'2025-01-01+0000'"]
    inserts, n = [], 0
    for a in ["5", "-129", BIG]:
        for b in ["'2023-11-14'", "'2026-12-31'"]:
            for c in stamps:
                inserts.append("INSERT INTO %s.t_composite (a, b, c, v, n) VALUES "
                               "(%s, %s, %s, %d.50, %d)" % (KS, a, b, c, n % 4, n))
                n += 1
    queries = []
    for a in ["5", "-129", BIG, "7"]:
        for b in ["'2023-11-14'", "2147503323", "'2026-12-31'"]:
            queries.append("a = %s AND b = %s" % (a, b))
            queries.append("a IN (%s, 5) AND b = %s" % (a, b))
            for op in ALL_OPS:
                queries.append("a = %s AND b = %s AND c %s '2024-01-01T00:00Z'" % (a, b, op))
            queries.append("a = %s AND b = %s AND c = 1704067200000" % (a, b))
    queries += ["a = 5 ALLOW FILTERING", "b = '2023-11-14' ALLOW FILTERING",
                "v = 1.5 ALLOW FILTERING", "v > 1.500 ALLOW FILTERING",
                "a > 5 AND c < '2025-01-01' ALLOW FILTERING",
                "a = 5 AND b = '2023-11-14' AND v = 1.5 ALLOW FILTERING"]
    tables["t_composite"] = (inserts, queries)

    for statement in ddl:
        session.execute(statement)
    subprocess.check_call(["nodetool", "disableautocompaction", KS])
    for statement in static_inserts:
        session.execute(statement)
    for half in (0, 1):
        for inserts, _ in tables.values():
            for statement in inserts[half::2]:
                session.execute(statement)
        for statement in updates if half else []:
            session.execute(statement)
        subprocess.check_call(["nodetool", "flush", KS])

    oracle = {}
    for name, (_, queries) in sorted(tables.items()):
        answers = []
        for where in queries:
            try:
                rows = session.execute("SELECT n FROM %s.%s WHERE %s" % (KS, name, where))
                answers.append({"where": where, "rows": sorted(r.n for r in rows)})
            except Exception as error:  # the refusal text is the recorded answer
                answers.append({"where": where, "error": str(error)})
        oracle[name] = answers

    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "schema.cql"), "w") as handle:
        handle.write("".join(s + ";\n" for s in ddl))
    with open(os.path.join(out_dir, "oracle.json"), "w") as handle:
        handle.write('{\n')
        for i, (name, answers) in enumerate(oracle.items()):
            handle.write('"%s": [\n' % name)
            handle.write(",\n".join(json.dumps(a, ensure_ascii=False) for a in answers))
            handle.write("\n]%s\n" % ("," if i + 1 < len(oracle) else ""))
        handle.write('}\n')


if __name__ == "__main__":
    main(sys.argv[1])
