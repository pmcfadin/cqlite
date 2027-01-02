# Old-format WAL records (#4739)

`coll.wal` and `stat.wal` were written by `WriteEngine` as it stood on `main` at
1b66f4084346361e9085374d4d88c51e9f83d492, before assignments were expanded at acceptance: they hold
whole writes of multi-cell columns, for appends as well as assignments. `generator.rs.txt` is
the program that wrote them, and lists the statements. It also printed what main flushed from
them, which is what `collection_replay.rs` expects.

Regenerate by building the program against a checkout of that commit; the current engine cannot
write these records.

`deletes.wal` and `rows.wal` put explicit column deletes, row and partition deletes among whole
writes. `generator.rs.txt` writes them with the argument `deletes`.

`empties.wal` and `empties_static.wal` hold empty and `NULL` whole writes (`+= {}`, `= null`),
written with the argument `empties`.
An empty write adds and removes nothing on replay; a `NULL` one supersedes the earlier unflushed
whole writes. `+= x` then `= null` and `+= x` then `+= null` are logged like pk 4.
