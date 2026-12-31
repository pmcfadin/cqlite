CREATE TYPE wr.u1 (a int, b text);
CREATE TABLE wr.epoch (pk int, ck int, v int, w int, m map<text,int>, ss set<text> static, sc int static, PRIMARY KEY (pk, ck));
