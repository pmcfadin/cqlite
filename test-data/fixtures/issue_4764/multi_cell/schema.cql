CREATE TYPE ro.uv (a int, v vector<float, 2>, t text);
CREATE TABLE ro.multi_cell (pk int, ck int, lv list<vector<float, 2>>, mv map<text, vector<float, 2>>, sv set<vector<float, 2>>, u uv, PRIMARY KEY (pk, ck));
