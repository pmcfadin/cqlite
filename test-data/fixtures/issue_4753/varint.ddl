TABLE: CREATE TABLE ro.t (pk varint, ck int, v varint, l list<varint>, PRIMARY KEY (pk, ck))
INSERT INTO ro.t (pk, ck, v, l) VALUES (70000, 1, 100000, [123456789012345678901234567890, -5]) USING TIMESTAMP ?
