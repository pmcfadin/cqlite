CREATE TYPE ro.uv (a int, v vector<float, 2>, t text);
CREATE TABLE ro.single_cell (pk int, ck int, st vector<float, 2> static, vf vector<float, 3>, fl frozen<list<vector<float, 2>>>, fs frozen<set<vector<float, 2>>>, fm frozen<map<text, vector<float, 2>>>, tu tuple<int, vector<float, 2>, text>, fu frozen<uv>, PRIMARY KEY (pk, ck));
