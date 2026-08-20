package com.company.paimon.runner;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ExportResultWriterTest {

    @TempDir
    Path outputDirectory;

    @Test
    void writesCsvWithHeaderAndEscapedValues() throws Exception {
        TableResult result = tableResult(Row.of(1L, "Ada, Lovelace"));

        Path output = new ExportResultWriter().write(result, outputDirectory, "CSV");

        assertEquals("id,name\n1,\"Ada, Lovelace\"\n", Files.readString(output));
    }

    @Test
    void rejectsUnsupportedExportFormat() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ExportResultWriter().write(tableResult(), outputDirectory, "JSON"));
    }

    @Test
    void writesParquetFile() throws Exception {
        Path output = new ExportResultWriter().write(tableResult(Row.of(1L, "Ada")), outputDirectory, "PARQUET");

        assertEquals("PAR1", new String(Files.readAllBytes(output), 0, 4));
    }

    @Test
    void parquetPreservesSupportedLogicalTypesValuesAndNulls() throws Exception {
        List<Column> columns = List.of(
                Column.physical("flag", DataTypes.BOOLEAN()),
                Column.physical("tiny", DataTypes.TINYINT()),
                Column.physical("small", DataTypes.SMALLINT()),
                Column.physical("integer_value", DataTypes.INT()),
                Column.physical("big", DataTypes.BIGINT()),
                Column.physical("float_value", DataTypes.FLOAT()),
                Column.physical("double_value", DataTypes.DOUBLE()),
                Column.physical("amount", DataTypes.DECIMAL(12, 3)),
                Column.physical("business_date", DataTypes.DATE()),
                Column.physical("business_time", DataTypes.TIME(6)),
                Column.physical("created_at", DataTypes.TIMESTAMP(6)),
                Column.physical("code", DataTypes.CHAR(4)),
                Column.physical("description", DataTypes.STRING()),
                Column.physical("fixed_bytes", DataTypes.BINARY(3)),
                Column.physical("payload", DataTypes.BYTES()));
        Row expected = Row.of(
                true, (byte) 7, (short) 300, 42, 9_000_000_000L, 1.25f, 2.5d,
                new BigDecimal("123456.789"), LocalDate.of(2026, 8, 20), LocalTime.of(12, 34, 56, 123_456_000),
                LocalDateTime.of(2026, 8, 20, 12, 34, 56, 654_321_000), "ABCD", "hello",
                new byte[]{1, 2, 3}, new byte[]{4, 5});
        Row nulls = Row.of(new Object[columns.size()]);

        Path output = new ExportResultWriter().write(tableResult(columns, expected, nulls), outputDirectory, "PARQUET");

        try (ParquetReader<GenericRecord> reader = AvroParquetReader.<GenericRecord>builder(
                new org.apache.hadoop.fs.Path(output.toUri())).build()) {
            GenericRecord actual = reader.read();
            assertEquals(true, actual.get("flag"));
            assertEquals(7, actual.get("tiny"));
            assertEquals(300, actual.get("small"));
            assertEquals(42, actual.get("integer_value"));
            assertEquals(9_000_000_000L, actual.get("big"));
            assertEquals(1.25f, actual.get("float_value"));
            assertEquals(2.5d, actual.get("double_value"));
            assertEquals(new BigDecimal("123456.789"), decimal(actual, "amount", 3));
            assertEquals((int) LocalDate.of(2026, 8, 20).toEpochDay(), actual.get("business_date"));
            assertEquals(45_296_123_456L, actual.get("business_time"));
            LocalDateTime createdAt = LocalDateTime.of(2026, 8, 20, 12, 34, 56, 654_321_000);
            assertEquals(createdAt.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + createdAt.getNano() / 1_000L,
                    actual.get("created_at"));
            assertEquals("ABCD", actual.get("code").toString());
            assertEquals("hello", actual.get("description").toString());
            assertTrue(Arrays.equals(new byte[]{1, 2, 3}, bytes(actual.get("fixed_bytes"))));
            assertTrue(Arrays.equals(new byte[]{4, 5}, bytes(actual.get("payload"))));

            Schema schema = actual.getSchema();
            assertEquals("TINYINT", schema.getField("tiny").getProp("flink.logical-type"));
            assertEquals("SMALLINT", schema.getField("small").getProp("flink.logical-type"));
            assertEquals("DECIMAL(12, 3)", schema.getField("amount").getProp("flink.logical-type"));
            assertEquals("TIME(6)", schema.getField("business_time").getProp("flink.logical-type"));
            assertEquals("TIMESTAMP(6)", schema.getField("created_at").getProp("flink.logical-type"));
            assertEquals("decimal", valueSchema(schema, "amount").getLogicalType().getName());
            assertEquals("date", valueSchema(schema, "business_date").getLogicalType().getName());
            assertEquals("time-micros", valueSchema(schema, "business_time").getLogicalType().getName());
            assertEquals("local-timestamp-micros", valueSchema(schema, "created_at").getLogicalType().getName());

            GenericRecord actualNulls = reader.read();
            for (Column column : columns) {
                assertNull(actualNulls.get(column.getName()));
            }
            assertNull(reader.read());
        }
    }

    @Test
    void parquetRejectsUnsupportedComplexTypeBeforeCollectingRows() {
        TableResult result = tableResult(
                List.of(Column.physical("items", DataTypes.ARRAY(DataTypes.STRING()))),
                Row.of((Object) new String[]{"a"}));

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> new ExportResultWriter().write(result, outputDirectory, "PARQUET"));

        assertTrue(failure.getMessage().contains("ARRAY<STRING>"));
    }

    @Test
    void parquetRejectsNanosecondTimeThatCannotBeRepresentedLosslessly() {
        TableResult result = tableResult(
                List.of(Column.physical("created_at", DataTypes.TIMESTAMP(9))),
                Row.of(LocalDateTime.of(2026, 8, 20, 12, 0, 0, 123_456_789)));

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> new ExportResultWriter().write(result, outputDirectory, "PARQUET"));

        assertTrue(failure.getMessage().contains("TIMESTAMP(9)"));
    }

    @Test
    void parquetPreservesLocalZonedTimestampAsUtcInstant() throws Exception {
        Instant expected = Instant.parse("2026-08-20T12:34:56.654321Z");
        TableResult result = tableResult(
                List.of(Column.physical("observed_at", DataTypes.TIMESTAMP_LTZ(6))), Row.of(expected));

        Path output = new ExportResultWriter().write(result, outputDirectory, "PARQUET");

        try (ParquetReader<GenericRecord> reader = AvroParquetReader.<GenericRecord>builder(
                new org.apache.hadoop.fs.Path(output.toUri())).build()) {
            GenericRecord actual = reader.read();
            assertEquals(expected.getEpochSecond() * 1_000_000L + expected.getNano() / 1_000L,
                    actual.get("observed_at"));
            assertEquals("timestamp-micros",
                    valueSchema(actual.getSchema(), "observed_at").getLogicalType().getName());
        }
    }

    private static TableResult tableResult(Row... rows) {
        return tableResult(List.of(
                Column.physical("id", DataTypes.BIGINT()),
                Column.physical("name", DataTypes.STRING())), rows);
    }

    private static TableResult tableResult(List<Column> columns, Row... rows) {
        TableResult result = mock(TableResult.class);
        when(result.getResolvedSchema()).thenReturn(ResolvedSchema.of(columns));
        when(result.collect()).thenAnswer(invocation -> CloseableIterator.adapterForIterator(List.of(rows).iterator()));
        return result;
    }

    private static BigDecimal decimal(GenericRecord record, String field, int scale) {
        return new BigDecimal(new java.math.BigInteger(bytes(record.get(field))), scale);
    }

    private static Schema valueSchema(Schema recordSchema, String field) {
        return recordSchema.getField(field).schema().getTypes().stream()
                .filter(schema -> schema.getType() != Schema.Type.NULL)
                .findFirst()
                .orElseThrow();
    }

    private static byte[] bytes(Object value) {
        if (value instanceof org.apache.avro.generic.GenericFixed fixed) {
            return fixed.bytes();
        }
        ByteBuffer buffer = ((ByteBuffer) value).duplicate();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }
}
