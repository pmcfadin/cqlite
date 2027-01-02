# Issue #4753 fixtures

Written by Apache Cassandra 5.0.8 `CQLSSTableWriter`, one SSTable per `.ddl` file (`TYPE:` and
`TABLE:` lines, then one `INSERT` per writer). `sstables/<name>/` holds the output of `<name>.ddl`.
`drop.json` is a CQLite JSON schema for `sstables/drop`.

Regenerate with this program, compiled and run against `lib/*` of the 5.0.8 distribution
(`java <its JVM options> -cp classes:lib/* Gen <outdir> <name>.ddl`):

```java
import java.nio.file.*;
import java.io.File;
import java.util.*;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
/** args: outdir ddlfile. File lines: "TYPE: ...", "TABLE: ...", then DML lines (literal values). Each "DML:" group shares a writer per statement; "FLUSH" ends an sstable. */
public class Gen {
  public static void main(String[] a) throws Exception {
    org.apache.cassandra.config.DatabaseDescriptor.toolInitialization(); List<String> types = new ArrayList<>(); String table = null; CQLSSTableWriter w = null;
    for (String line : Files.readAllLines(Paths.get(a[1]))) {
      if (line.isBlank()) continue;
      if (line.startsWith("TYPE: ")) { types.add(line.substring(6)); continue; }
      if (line.startsWith("TABLE: ")) { table = line.substring(7); continue; }
      new File(a[0]).mkdirs();
      CQLSSTableWriter.Builder b = CQLSSTableWriter.builder().inDirectory(a[0]).forTable(table);
      for (String t : types) b.withType(t);
      w = b.using(line).build(); w.addRow(1000L + (long)(System.nanoTime() % 1000000)); w.close();
    }
    System.exit(0);
  }
}
```

`nested`, `containers` and `cpk` (UDT columns, nested UDTs, a UDT in a composite partition key)
were generated the same way on a Freeside cluster.

`cpk_renamed`, `cpk_retyped` and `cpk_extra` are `cpk`'s table with another `ro.addr` (a renamed
field, another field type, one field more); `lexical` has a `LexicalUUIDType` clustering column.

`udt_before_rename` and `udt_after_rename` are one table before and after
`ALTER TYPE ro.addr RENAME s TO label`, with the UDT in a static, a regular frozen, a collection and a
multicell column; generated on Freeside.
