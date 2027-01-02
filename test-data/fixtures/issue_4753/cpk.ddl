TYPE: CREATE TYPE ro.addr (n int, s text)
TABLE: CREATE TABLE ro.t (pk int, k frozen<addr>, ck int, v text, PRIMARY KEY ((pk, k), ck))
INSERT INTO ro.t (pk, k, ck, v) VALUES (1, {n: 2, s: 'k'}, 1, 'val') USING TIMESTAMP ?
