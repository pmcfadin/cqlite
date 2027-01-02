TYPE: CREATE TYPE ro.home_addr (n int, s text)
TABLE: CREATE TABLE ro.t (pk int, ck int, f frozen<home_addr>, l list<frozen<home_addr>>, m map<text, frozen<home_addr>>, u home_addr, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, f, l, m, u) VALUES (1, 1, {n: 1, s: 'f'}, [{n: 2, s: 'l'}], {'k': {n: 3, s: 'm'}}, {n: 4, s: 'u'}) USING TIMESTAMP ?
