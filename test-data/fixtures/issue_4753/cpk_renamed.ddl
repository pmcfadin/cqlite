TYPE: CREATE TYPE ro.addr (n int, label text)
TABLE: CREATE TABLE ro.t (pk int, k frozen<addr>, ck int, v text, PRIMARY KEY ((pk, k), ck))
INSERT INTO ro.t (pk, k, ck, v) VALUES (2, {n: 3, label: 'r'}, 1, 'val2') USING TIMESTAMP ?
