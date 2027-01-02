# A static collection deleted by an older writer (#4799)

One `nb` SSTable flushed by CQLite main at f89b7e26 from
`INSERT INTO ro.mx (pk, ck, v) VALUES (n, 1, 'rown')` for `n` = 1, 2, 3 and
`DELETE ss FROM ro.mx WHERE pk = 1`. That writer stored the deletion of the
static `set<text>` column `ss` as a simple tombstone cell, which is malformed:
the input of `salvage_of_a_static_collection_stored_as_a_simple_tombstone`.

Columns: `pk int, ck int, m map<text, int>, s set<text>, l list<int>,
u address, v text`, then static `sm`, `ss`, `sl`, `su`, `sv` of the same types.
`address` is a UDT `(a text, b int)`.
