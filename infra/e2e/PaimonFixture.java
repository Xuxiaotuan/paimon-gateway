import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.types.DataTypes;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

public final class PaimonFixture {
    private static final int WIDE_BUCKETS = 256;
    private static final int MAX_BUCKET_SEARCH_ROWS = 1_000_000;
    private static final String MARKER_NAME = ".paimon-gateway-fixture-v1";
    private static final String INITIALIZING_NAME = MARKER_NAME + ".initializing";
    private static final String MARKER_CONTENT = "paimon-gateway-fixture-v1\n";
    private static final String VALIDATION = "records=3 wide_records=256 splits=256";
    private static final Set<String> EXPECTED_TABLES = Set.of("records", "wide_records");

    private PaimonFixture() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: PaimonFixture WAREHOUSE_DIRECTORY");
        }
        Path warehouse = Path.of(args[0]).toAbsolutePath().normalize();
        Files.createDirectories(warehouse);
        Path marker = warehouse.resolve(MARKER_NAME);
        Path initializing = warehouse.resolve(INITIALIZING_NAME);

        if (Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
            validateMarker(marker);
            try (Catalog catalog = catalog(warehouse)) {
                validateFixture(catalog);
            }
            System.out.println("fixture marker valid; existing warehouse unchanged: " + VALIDATION);
            return;
        }

        refuseNonEmptyWarehouse(warehouse);
        writeAndForce(initializing, "initializing\n", StandardOpenOption.CREATE_NEW);

        try (Catalog catalog = catalog(warehouse)) {
            catalog.createDatabase("default", false);
            createRecords(catalog);
            createWideRecords(catalog);
            validateFixture(catalog);
        } catch (Exception failure) {
            System.err.println("fixture initialization failed; preserving warehouse and initialization marker for diagnosis");
            throw failure;
        }

        writeAndForce(initializing, MARKER_CONTENT, StandardOpenOption.TRUNCATE_EXISTING);
        try {
            Files.move(initializing, marker, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException failure) {
            throw new IllegalStateException("warehouse filesystem does not support atomic fixture marker publication", failure);
        }
        System.out.println("fixture validation passed: " + VALIDATION);
    }

    private static Catalog catalog(Path warehouse) {
        Options options = new Options();
        options.set("metastore", "filesystem");
        options.set("warehouse", warehouse.toUri().toString());
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static void validateMarker(Path marker) throws Exception {
        if (!Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalStateException("fixture marker is not a regular file; refusing to use warehouse");
        }
        if (!Files.readString(marker, StandardCharsets.UTF_8).equals(MARKER_CONTENT)) {
            throw new IllegalStateException("fixture marker version/content is invalid; refusing to use warehouse");
        }
    }

    private static void refuseNonEmptyWarehouse(Path warehouse) throws Exception {
        try (var entries = Files.list(warehouse)) {
            if (entries.findAny().isPresent()) {
                throw new IllegalStateException(
                        "warehouse contains fixture data without a validated marker; refusing to modify it");
            }
        }
    }

    private static void writeAndForce(Path path, String content, StandardOpenOption creationOption) throws Exception {
        try (FileChannel channel = FileChannel.open(
                path,
                StandardOpenOption.WRITE,
                creationOption,
                LinkOption.NOFOLLOW_LINKS)) {
            ByteBuffer bytes = StandardCharsets.UTF_8.encode(content);
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
    }

    private static void createRecords(Catalog catalog) throws Exception {
        Identifier identifier = Identifier.create("default", "records");
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("name", DataTypes.STRING())
                .option("bucket", "1")
                .option("bucket-key", "id")
                .build();
        catalog.createTable(identifier, schema, false);
        Table table = catalog.getTable(identifier);
        write(table, new GenericRow[] {
                GenericRow.of(1, BinaryString.fromString("alpha"))
        });
        write(table, new GenericRow[] {
                GenericRow.of(2, BinaryString.fromString("beta")),
                GenericRow.of(3, BinaryString.fromString("gamma"))
        });
    }

    private static void createWideRecords(Catalog catalog) throws Exception {
        Identifier identifier = Identifier.create("default", "wide_records");
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .option("bucket", Integer.toString(WIDE_BUCKETS))
                .option("bucket-key", "id")
                .option("scan.max-splits-per-task", "1")
                .build();
        catalog.createTable(identifier, schema, false);
        Table table = catalog.getTable(identifier);
        var builder = table.newBatchWriteBuilder();
        BatchTableWrite write = builder.newWrite();
        BatchTableCommit commit = null;
        try {
            commit = builder.newCommit();
            GenericRow[] rowByBucket = new GenericRow[WIDE_BUCKETS];
            int populatedBuckets = 0;
            for (int id = 0; id < MAX_BUCKET_SEARCH_ROWS && populatedBuckets < WIDE_BUCKETS; id++) {
                GenericRow row = GenericRow.of(id);
                int bucket = write.getBucket(row);
                if (rowByBucket[bucket] == null) {
                    rowByBucket[bucket] = row;
                    populatedBuckets++;
                }
            }
            if (populatedBuckets != WIDE_BUCKETS) {
                throw new IllegalStateException("wide fixture did not populate every bucket");
            }
            for (GenericRow row : rowByBucket) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        } finally {
            close(write, commit);
        }
    }

    private static void write(Table table, GenericRow[] rows) throws Exception {
        var builder = table.newBatchWriteBuilder();
        BatchTableWrite write = builder.newWrite();
        BatchTableCommit commit = null;
        try {
            commit = builder.newCommit();
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        } finally {
            close(write, commit);
        }
    }

    private static void close(BatchTableWrite write, BatchTableCommit commit) throws Exception {
        Exception failure = null;
        try {
            write.close();
        } catch (Exception closeFailure) {
            failure = closeFailure;
        }
        if (commit != null) {
            try {
                commit.close();
            } catch (Exception closeFailure) {
                if (failure == null) {
                    failure = closeFailure;
                } else {
                    failure.addSuppressed(closeFailure);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static void validateFixture(Catalog catalog) throws Exception {
        List<String> databases = new ArrayList<>(catalog.listDatabases());
        databases.sort(String::compareTo);
        if (!databases.equals(List.of("default"))) {
            throw new IllegalStateException("fixture database set is invalid; expected only default");
        }
        List<String> tables = new ArrayList<>(catalog.listTables("default"));
        tables.sort(String::compareTo);
        if (!tables.equals(EXPECTED_TABLES.stream().sorted().toList())) {
            throw new IllegalStateException("fixture table set is invalid; expected records and wide_records");
        }

        Table records = catalog.getTable(Identifier.create("default", "records"));
        assertSchema(records, DataTypes.ROW(
                DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "name", DataTypes.STRING())));
        assertOption(records, "bucket", "1");
        assertOption(records, "bucket-key", "id");
        if (records.latestSnapshot().orElseThrow().id() != 2L) {
            throw new IllegalStateException("records snapshot count is invalid; expected latest snapshot 2");
        }
        List<RecordValue> recordRows = readRecords(records);
        List<RecordValue> expectedRecords = List.of(
                new RecordValue(1, "alpha"),
                new RecordValue(2, "beta"),
                new RecordValue(3, "gamma"));
        if (!recordRows.equals(expectedRecords)) {
            throw new IllegalStateException("records rows are invalid; expected exactly ids 1,2,3");
        }

        Table wide = catalog.getTable(Identifier.create("default", "wide_records"));
        assertSchema(wide, DataTypes.ROW(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())));
        assertOption(wide, "bucket", Integer.toString(WIDE_BUCKETS));
        assertOption(wide, "bucket-key", "id");
        assertOption(wide, "scan.max-splits-per-task", "1");
        if (wide.latestSnapshot().orElseThrow().id() != 1L) {
            throw new IllegalStateException("wide_records snapshot count is invalid; expected latest snapshot 1");
        }
        int splits = wide.newReadBuilder().newScan().plan().splits().size();
        if (splits != WIDE_BUCKETS) {
            throw new IllegalStateException("wide_records split count is invalid; expected 256");
        }
        List<Integer> actualWideRows = readIds(wide);
        List<Integer> expectedWideRows = expectedWideRows(wide);
        if (!actualWideRows.equals(expectedWideRows)) {
            throw new IllegalStateException("wide_records rows are invalid; expected one deterministic row per bucket");
        }
    }

    private static void assertSchema(Table table, org.apache.paimon.types.RowType expected) {
        if (!table.rowType().equals(expected)) {
            throw new IllegalStateException(table.name() + " schema is invalid");
        }
        if (!table.partitionKeys().isEmpty() || !table.primaryKeys().isEmpty()) {
            throw new IllegalStateException(table.name() + " keys are invalid");
        }
    }

    private static void assertOption(Table table, String name, String expected) {
        if (!expected.equals(table.options().get(name))) {
            throw new IllegalStateException(table.name() + " option " + name + " is invalid");
        }
    }

    private static List<RecordValue> readRecords(Table table) throws Exception {
        List<RecordValue> rows = new ArrayList<>();
        readRows(table, row -> rows.add(new RecordValue(
                row.getInt(0), row.isNullAt(1) ? null : row.getString(1).toString())));
        rows.sort(Comparator.comparingInt(RecordValue::id));
        return rows;
    }

    private static List<Integer> readIds(Table table) throws Exception {
        List<Integer> rows = new ArrayList<>();
        readRows(table, row -> rows.add(row.getInt(0)));
        rows.sort(Integer::compareTo);
        return rows;
    }

    private static void readRows(Table table, RowConsumer consumer) throws Exception {
        var builder = table.newReadBuilder();
        for (var split : builder.newScan().plan().splits()) {
            try (RecordReader<InternalRow> reader = builder.newRead().createReader(split)) {
                RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
                while (batch != null) {
                    try {
                        InternalRow row = batch.next();
                        while (row != null) {
                            consumer.accept(row);
                            row = batch.next();
                        }
                    } finally {
                        batch.releaseBatch();
                    }
                    batch = reader.readBatch();
                }
            }
        }
    }

    private static List<Integer> expectedWideRows(Table table) throws Exception {
        var builder = table.newBatchWriteBuilder();
        BatchTableWrite write = builder.newWrite();
        try {
            Integer[] rowByBucket = new Integer[WIDE_BUCKETS];
            int populated = 0;
            for (int id = 0; id < MAX_BUCKET_SEARCH_ROWS && populated < WIDE_BUCKETS; id++) {
                GenericRow row = GenericRow.of(id);
                int bucket = write.getBucket(row);
                if (rowByBucket[bucket] == null) {
                    rowByBucket[bucket] = id;
                    populated++;
                }
            }
            if (populated != WIDE_BUCKETS) {
                throw new IllegalStateException("could not derive one expected row per wide_records bucket");
            }
            List<Integer> rows = new ArrayList<>(List.of(rowByBucket));
            rows.sort(Integer::compareTo);
            return rows;
        } finally {
            write.close();
        }
    }

    @FunctionalInterface
    private interface RowConsumer {
        void accept(InternalRow row) throws Exception;
    }

    private record RecordValue(int id, String name) {
    }
}
