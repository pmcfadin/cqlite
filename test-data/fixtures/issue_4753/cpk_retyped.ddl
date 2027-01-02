TYPE: CREATE TYPE ro.addr (n bigint, s text)
TABLE: CREATE TABLE ro.t (pk int, k frozen<addr>, ck int, v text, PRIMARY KEY ((pk, k), ck))
INSERT INTO ro.t (pk, k, ck, v) VALUES (3, {n: 4, s: 'w'}, 1, 'val3') USING TIMESTAMP ?
