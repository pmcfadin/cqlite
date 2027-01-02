TYPE: CREATE TYPE ro.addr (n int, s text, x int)
TABLE: CREATE TABLE ro.t (pk int, k frozen<addr>, ck int, v text, PRIMARY KEY ((pk, k), ck))
INSERT INTO ro.t (pk, k, ck, v) VALUES (4, {n: 5, s: 'e', x: 9}, 1, 'val4') USING TIMESTAMP ?
