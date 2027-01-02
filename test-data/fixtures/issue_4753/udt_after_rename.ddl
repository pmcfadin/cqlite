TYPE: CREATE TYPE ro.addr (n int, label text)
TABLE: CREATE TABLE ro.t (pk int, ck int, st frozen<addr> static, f frozen<addr>, l list<frozen<addr>>, u addr, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, st, f, l, u) VALUES (2, 1, {n: 1, label: 'st'}, {n: 2, label: 'f'}, [{n: 3, label: 'l'}], {n: 4, label: 'u'}) USING TIMESTAMP ?
