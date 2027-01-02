TABLE: CREATE TABLE ro.t (pk int, ck int, v text, w int, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, v, w) VALUES (1, 1, 'keep', 9) USING TIMESTAMP ?
