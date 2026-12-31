TABLE: CREATE TABLE ro.t (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)
INSERT INTO ro.t (pk, ck, v) VALUES (1, 1, 'x') USING TIMESTAMP ?
