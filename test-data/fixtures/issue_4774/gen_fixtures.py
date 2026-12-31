"""Write per-table statement files: <name>.<ks>.{type,create,roundN}."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from stmts import TABLES, UDT
out = sys.argv[1]
for name, (cols, pk, rounds) in TABLES.items():
    for ks in ("nf", "wr"):
        t = f"{ks}.{name}"
        create = f"CREATE TABLE {t} ({cols.replace('u1', f'{ks}.u1') if ks == 'nf' else cols}, {pk})"
        opts = " WITH compression={'enabled':'false'} AND compaction={'class':'SizeTieredCompactionStrategy','enabled':'false'}" + (" AND gc_grace_seconds=0" if name == "purge" else "")
        open(f"{out}/{name}.{ks}.create", "w").write(create + opts + "\n")
        for i, r in enumerate(rounds):
            open(f"{out}/{name}.{ks}.round{i}", "w").write("".join(s.replace("$T", t) + "\n" for s in r))
        lines = [f"TYPE: CREATE TYPE {ks}.u1 {UDT}", "TABLE: " + create + " WITH compression={'enabled':'false'}"]
        if name == "epoch":
            import re
            keep = {1: "-1", 3: "327239", 7: "1700000000000000"}
            rounds = [[s for s in r if int(re.search(r"(?:pk=|VALUES \()(\d+)", s).group(1)) in (1, 3, 7, 100, 101)] for r in rounds]
        for r in rounds:
            lines.append("ROUND")
            lines += [s.replace("$T", t) for s in r]
        open(f"{out}/{name}.{ks}.writer", "w").write("\n".join(lines) + "\n")
