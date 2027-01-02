TYPE: CREATE TYPE ro.addr (street text, n int)
TABLE: CREATE TABLE ro.t (pk int, ck int, v frozen<tuple<int, addr>>, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, v) VALUES (1, 1, (7, {street: 's', n: 2})) USING TIMESTAMP ?
