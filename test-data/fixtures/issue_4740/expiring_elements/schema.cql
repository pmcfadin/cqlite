CREATE TABLE cq4744_ttl.e (id int PRIMARY KEY, v int, m map<int,text>) WITH compression={'enabled':'false'};
INSERT INTO cq4744_ttl.e (id,v) VALUES (1,10) USING TIMESTAMP 100;
UPDATE cq4744_ttl.e USING TIMESTAMP 100 AND TTL 315360000 SET m = m + {1:'a',2:'b'} WHERE id=1;
