TYPE: CREATE TYPE ro.addr (n int, s text)
TABLE: CREATE TABLE ro.t (pk int, ck int, st frozen<addr> static, f frozen<addr>, l list<frozen<addr>>, u addr, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, st, f, l, u) VALUES (1, 1, {n: 1, s: 'st'}, {n: 2, s: 'f'}, [{n: 3, s: 'l'}], {n: 4, s: 'u'}) USING TIMESTAMP ?
