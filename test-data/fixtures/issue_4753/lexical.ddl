TABLE: CREATE TABLE ro.t (pk int, ck 'org.apache.cassandra.db.marshal.LexicalUUIDType', v text, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, v) VALUES (1, '5132b130-ae79-11ee-9be4-bd3ccb1b3bd6', 'x') USING TIMESTAMP ?
