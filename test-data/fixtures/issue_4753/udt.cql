CREATE TYPE ro.addr (street text, n int);
CREATE TABLE ro.t (pk int, ck int, v frozen<tuple<int, addr>>, PRIMARY KEY (pk, ck));
