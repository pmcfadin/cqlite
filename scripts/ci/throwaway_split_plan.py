#!/usr/bin/env python3
"""THROWAWAY (do not merge): print the cargo selection for one default-set tier, building only its targets."""
import json, subprocess, sys
import yaml

tier = sys.argv[1]
meta = json.loads(subprocess.check_output(["cargo", "metadata", "--format-version", "1"]))
reg = yaml.safe_load(open("test-data/test-tiers.yml"))
sys.path.insert(0, "scripts/ci")
import check_test_tiers as c

wanted = {e["target"] for e in reg["tests"] if e["tier"] == tier and not e.get("disposition")
          and "default" in e.get("feature_sets", ["default"])}
enabled = {n["id"]: set(n["features"]) for n in meta["resolve"]["nodes"]}
picked = []
for p in meta["packages"]:
    if p["id"] not in meta["workspace_members"] or p["name"] == "cqlite-py":
        continue
    for t in p["targets"]:
        tid = c.target_id(p["name"], t) if t.get("test", False) else None
        if tid not in wanted or not set(t.get("required-features") or []) <= enabled[p["id"]]:
            continue
        kind, _, leaf = tid.partition("::")[2].rpartition("/")
        sel = "--lib" if not leaf else f"--{kind or 'test'} {leaf}"
        if sel not in picked:
            picked.append(sel)
print(f"{len(picked)} selectors for {tier}", file=sys.stderr)
print("--workspace --exclude cqlite-py " + " ".join(picked))
