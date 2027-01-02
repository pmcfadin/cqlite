"""Fixture statements. Each table: list of rounds (each round = one flushed input)."""
T = 1700000000000000
LONG = 300000000
def ttl(ts, t=None):
    return f"USING TIMESTAMP {ts}" + (f" AND TTL {t}" if t else "")
UDT = "(a int, b text)"
TABLES = {}
# TTL of collection/UDT elements that share the row's TTL (#4774)
cols = "pk int, ck int, v int, m map<text,int>, s set<text>, l list<int>, u u1"
ins = lambda t, pk, ts, tt: f"INSERT INTO {t} (pk,ck,v,m,s,l,u) VALUES ({pk},1,5,{{'a':1}},{{'x'}},[7],{{a:3,b:'q'}}) {ttl(ts, tt)}"
TABLES["ttl"] = (cols, "PRIMARY KEY (pk, ck)", [
  [ins("$T", 1, T, LONG), ins("$T", 2, T, LONG), ins("$T", 4, T, 2),
   f"UPDATE $T {ttl(T, LONG)} SET v=5, m={{'b':2}}, s=s+{{'q'}}, u.a=1 WHERE pk=3 AND ck=1",
   f"UPDATE $T {ttl(T, 2)} SET v=5, m=m+{{'b':2}}, s={{'q'}} WHERE pk=6 AND ck=1",
   ins("$T", 5, T, None)],
  [f"UPDATE $T {ttl(T+10, 200000000)} SET m=m+{{'c':3}} WHERE pk=2 AND ck=1",
   f"UPDATE $T {ttl(T+10, 2)} SET v=9, s=s+{{'z'}} WHERE pk=5 AND ck=1"],
])
# static non-frozen collections (#4775)
cols = "pk int, ck int, v int, si int static, sm map<text,int> static, ss set<text> static, sl list<int> static, su u1 static"
st = lambda pk, ts, tt: f"INSERT INTO $T (pk,ck,v,si,sm,ss,sl,su) VALUES ({pk},1,5,8,{{'a':1}},{{'x','y'}},[7],{{a:3,b:'q'}}) {ttl(ts, tt)}"
TABLES["static"] = (cols, "PRIMARY KEY (pk, ck)", [
  [st(1, T, None), st(2, T, LONG), st(4, T, 2),
   f"UPDATE $T {ttl(T)} SET ss = ss + {{'only'}}, sm['k']=4 WHERE pk=3",
   st(5, T, None),
   f"INSERT INTO $T (pk,ck,v) VALUES (6,1,5) {ttl(T)}"],
  [f"UPDATE $T {ttl(T+10)} SET ss = ss - {{'x'}} WHERE pk=1",
   f"UPDATE $T {ttl(T+10)} SET sm = {{'b':2}} WHERE pk=2",
   f"DELETE sl, si FROM $T USING TIMESTAMP {T+10} WHERE pk=5",
   f"UPDATE $T {ttl(T+10)} SET su.b = null WHERE pk=5"],
])
# timestamps around the Cassandra epoch (#4776)
cols = "pk int, ck int, v int, w int, m map<text,int>, ss set<text> static, sc int static"
E = 1442880000000000
tss = [-5000000000, -1, 0, 327239, E - 1, E, E + 1, T]
r1 = []; r2 = []
for i, ts in enumerate(tss):
    r1.append(f"INSERT INTO $T (pk,ck,v,w,m,ss,sc) VALUES ({i},1,5,6,{{'a':1}},{{'x'}},3) {ttl(ts)}")
    r1.append(f"UPDATE $T {ttl(ts)} SET v=2, m=m+{{'b':2}} WHERE pk={i} AND ck=2")
    r1.append(f"INSERT INTO $T (pk,ck,v) VALUES ({i},3,1) {ttl(ts)}")
    r1.append(f"INSERT INTO $T (pk,ck,v) VALUES ({i},4,1) {ttl(ts)}")
    r2.append(f"DELETE w, m['a'] FROM $T USING TIMESTAMP {ts+1} WHERE pk={i} AND ck=1")
    r2.append(f"DELETE FROM $T USING TIMESTAMP {ts+1} WHERE pk={i} AND ck=3")
    r2.append(f"DELETE FROM $T USING TIMESTAMP {ts+1} WHERE pk={i} AND ck>=4 AND ck<=5")
r2.append(f"DELETE FROM $T USING TIMESTAMP 327239 WHERE pk=100")
r2.append(f"DELETE FROM $T USING TIMESTAMP -7 WHERE pk=101")
TABLES["epoch"] = (cols, "PRIMARY KEY (pk, ck)", [r1, r2])
# gc_grace_seconds=0: purging, and tombstone-only inputs that are fully expired
cols = "pk int, ck int, v int, w int, m map<text,int>, sc int static"
P = 327239  # before the Cassandra epoch, which CQLSSTableWriter's headers state as the minimum
TABLES["purge"] = (cols, "PRIMARY KEY (pk, ck)", [
  [f"INSERT INTO $T (pk,ck,v,w) VALUES (1,1,null,null) USING TIMESTAMP {T} AND TTL {LONG}",
   f"INSERT INTO $T (pk,ck,v,w,m,sc) VALUES (2,1,5,6,{{'a':1}},3) USING TIMESTAMP {P}",
   f"UPDATE $T USING TIMESTAMP {P} SET v=5 WHERE pk=3 AND ck=1"],
  [f"DELETE v, m['a'] FROM $T USING TIMESTAMP {P+10} WHERE pk=2 AND ck=1",
   f"DELETE sc FROM $T USING TIMESTAMP {P+10} WHERE pk=2",
   f"DELETE FROM $T USING TIMESTAMP {P+10} WHERE pk=3"],
])
# plain columns only, rows inserted USING TTL (#4770)
TABLES["plain"] = ("pk int, ck int, v int, w text", "PRIMARY KEY (pk, ck)", [
  [f"INSERT INTO $T (pk,ck,v,w) VALUES (1,1,5,'a') {ttl(T, LONG)}",
   f"INSERT INTO $T (pk,ck,v,w) VALUES (2,1,6,'b') {ttl(T, 2)}",
   f"INSERT INTO $T (pk,ck,v) VALUES (3,1,7) {ttl(T)}"],
  [f"INSERT INTO $T (pk,ck,v) VALUES (4,1,8) {ttl(T+10, LONG)}"],
])
