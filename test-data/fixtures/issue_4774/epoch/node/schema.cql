CREATE TYPE nf.u1 (a int, b text);
CREATE TABLE nf.epoch (pk int, ck int, v int, w int, m map<text,int>, ss set<text> static, sc int static, PRIMARY KEY (pk, ck));
