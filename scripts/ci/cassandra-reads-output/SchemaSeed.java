// Offline schema for Cassandra's own StandaloneVerifier (sstableverify), issue #4259 design D6.
//
// sstableverify resolves its table through Schema.instance.loadFromDisk(), which reads
// system_schema from a node's data directory. There is no node here, so this handler answers that
// one load with the case's CREATE TABLE instead. The verifier tool itself runs unmodified. Selected
// by -Dcassandra.schema.update_handler_factory.class=SchemaSeed; the table comes from
// -Dcqlite.seed.{keyspace,ddl,id}.
import java.util.function.BiConsumer;

import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.schema.*;
import org.apache.cassandra.schema.SchemaTransformation.SchemaTransformationResult;

public class SchemaSeed implements SchemaUpdateHandlerFactory
{
    @Override
    public SchemaUpdateHandler getSchemaUpdateHandler(boolean online, BiConsumer<SchemaTransformationResult, Boolean> callback)
    {
        return new OfflineSchemaUpdateHandler(callback)
        {
            @Override
            public void reset(boolean local)
            {
                String keyspace = System.getProperty("cqlite.seed.keyspace");
                TableMetadata table = CreateTableStatement.parse(System.getProperty("cqlite.seed.ddl"), keyspace)
                                                          .id(TableId.fromString(System.getProperty("cqlite.seed.id")))
                                                          .build();
                KeyspaceMetadata ks = KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), Tables.of(table));
                apply(keyspaces -> keyspaces.withAddedOrUpdated(ks), local);
            }
        };
    }
}
