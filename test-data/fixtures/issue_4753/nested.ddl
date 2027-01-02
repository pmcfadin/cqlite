TYPE: CREATE TYPE ro.addr (n int, s text)
TYPE: CREATE TYPE ro.wrapper (a frozen<addr>, n int)
TABLE: CREATE TABLE ro.t (pk int, ck int, v frozen<wrapper>, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, v) VALUES (1, 1, {a: {n: 2, s: 'x'}, n: 3}) USING TIMESTAMP ?
