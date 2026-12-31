TABLE: CREATE TABLE ro.t (pk int, ck int, v 'org.apache.cassandra.db.marshal.DateType', PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, v) VALUES (1, 1, '2020-01-02 03:04:05+0000') USING TIMESTAMP ?
