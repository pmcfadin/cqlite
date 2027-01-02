CREATE TYPE wr.u1 (a int, b text);
CREATE TABLE wr.ttl (pk int, ck int, v int, m map<text,int>, s set<text>, l list<int>, u u1, PRIMARY KEY (pk, ck));
