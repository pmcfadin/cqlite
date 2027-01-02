CREATE TYPE nf.u1 (a int, b text);
CREATE TABLE nf.static (pk int, ck int, v int, si int static, sm map<text,int> static, ss set<text> static, sl list<int> static, su u1 static, PRIMARY KEY (pk, ck));
