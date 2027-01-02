import java.nio.file.*;
import java.io.File;
import java.util.*;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
/** args: outdir stmtfile. "TYPE: ..", "TABLE: ..", "ROUND" separates inputs, other lines are literal DML. One writer per (round, statement). */
public class Gen {
  public static void main(String[] a) throws Exception {
    org.apache.cassandra.config.DatabaseDescriptor.toolInitialization();
    List<String> types = new ArrayList<>(); String table = null;
    for (String line : Files.readAllLines(Paths.get(a[1]))) {
      if (line.isBlank() || line.equals("ROUND") || line.startsWith("SLEEP")) continue;
      if (line.startsWith("TYPE: ")) { types.add(line.substring(6)); continue; }
      if (line.startsWith("TABLE: ")) { table = line.substring(7); continue; }
      new File(a[0]).mkdirs();
      CQLSSTableWriter.Builder b = CQLSSTableWriter.builder().inDirectory(a[0]).forTable(table);
      for (String t : types) b.withType(t);
      java.util.regex.Matcher m = java.util.regex.Pattern.compile("TIMESTAMP (-?[0-9]+)").matcher(line);
      if (!m.find()) throw new IllegalStateException(line);
      long ts = Long.parseLong(m.group(1));
      CQLSSTableWriter w = b.using(m.replaceFirst("TIMESTAMP ?")).build(); w.addRow(ts); w.close();
    }
    System.exit(0);
  }
}
