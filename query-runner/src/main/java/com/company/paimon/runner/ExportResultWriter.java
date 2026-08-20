package com.company.paimon.runner;

import org.apache.avro.Schema;
import org.apache.avro.LogicalTypes;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.TimeType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.io.BufferedWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/** Writes an export result after its asynchronous Flink application job completes. */
public final class ExportResultWriter {

    public Path write(TableResult result, Path outputDirectory, String format) throws Exception {
        Objects.requireNonNull(result, "result");
        Objects.requireNonNull(outputDirectory, "outputDirectory");
        Files.createDirectories(outputDirectory);
        return switch (normalizeFormat(format)) {
            case "CSV" -> writeCsv(result, outputDirectory.resolve("data.csv"));
            case "PARQUET" -> writeParquet(result, outputDirectory.resolve("data.parquet"));
            default -> throw new IllegalArgumentException("Unsupported export format: " + format);
        };
    }

    private Path writeCsv(TableResult result, java.nio.file.Path output) throws Exception {
        try (BufferedWriter writer = Files.newBufferedWriter(output);
             CloseableIterator<Row> rows = result.collect()) {
            writeRecord(writer, result.getResolvedSchema().getColumnNames());
            while (rows.hasNext()) {
                Row row = rows.next();
                java.util.ArrayList<Object> values = new java.util.ArrayList<>(row.getArity());
                for (int index = 0; index < row.getArity(); index++) {
                    values.add(row.getField(index));
                }
                writeRecord(writer, values);
            }
        }
        return output;
    }

    private Path writeParquet(TableResult result, java.nio.file.Path output) throws Exception {
        List<Column> columns = result.getResolvedSchema().getColumns();
        List<ColumnEncoding> encodings = new ArrayList<>(columns.size());
        List<Schema.Field> fields = new ArrayList<>(columns.size());
        for (int index = 0; index < columns.size(); index++) {
            Column column = columns.get(index);
            ColumnEncoding encoding = encoding(column, index);
            encodings.add(encoding);
            Schema fieldSchema = column.getDataType().getLogicalType().isNullable()
                    ? Schema.createUnion(List.of(Schema.create(Schema.Type.NULL), encoding.valueSchema()))
                    : encoding.valueSchema();
            Schema.Field field = new Schema.Field(column.getName(), fieldSchema, null,
                    column.getDataType().getLogicalType().isNullable() ? Schema.Field.NULL_DEFAULT_VALUE : null);
            field.addProp("flink.logical-type", column.getDataType().getLogicalType().asSummaryString());
            fields.add(field);
        }
        Schema schema = Schema.createRecord("export_row", null, null, false, fields);
        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(
                new org.apache.hadoop.fs.Path(output.toUri()))
                .withSchema(schema)
                .build();
             CloseableIterator<Row> rows = result.collect()) {
            while (rows.hasNext()) {
                Row row = rows.next();
                GenericRecord record = new GenericData.Record(schema);
                for (int index = 0; index < columns.size(); index++) {
                    Object value = row.getField(index);
                    record.put(columns.get(index).getName(), value == null ? null : encodings.get(index).convert(value));
                }
                writer.write(record);
            }
        }
        return output;
    }

    private static ColumnEncoding encoding(Column column, int index) {
        LogicalType type = column.getDataType().getLogicalType();
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> primitive(Schema.Type.BOOLEAN, Boolean.class);
            case TINYINT, SMALLINT, INTEGER -> new ColumnEncoding(
                    Schema.create(Schema.Type.INT), value -> requireNumber(value, type).intValue());
            case BIGINT -> new ColumnEncoding(
                    Schema.create(Schema.Type.LONG), value -> requireNumber(value, type).longValue());
            case FLOAT -> new ColumnEncoding(
                    Schema.create(Schema.Type.FLOAT), value -> requireNumber(value, type).floatValue());
            case DOUBLE -> new ColumnEncoding(
                    Schema.create(Schema.Type.DOUBLE), value -> requireNumber(value, type).doubleValue());
            case DECIMAL -> decimal((DecimalType) type);
            case DATE -> new ColumnEncoding(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)),
                    value -> Math.toIntExact(require(value, LocalDate.class, type).toEpochDay()));
            case TIME_WITHOUT_TIME_ZONE -> time((TimeType) type);
            case TIMESTAMP_WITHOUT_TIME_ZONE -> timestamp((TimestampType) type);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> localZonedTimestamp((LocalZonedTimestampType) type);
            case CHAR, VARCHAR -> new ColumnEncoding(
                    Schema.create(Schema.Type.STRING), value -> require(value, String.class, type));
            case BINARY -> fixedBinary(column, type, index);
            case VARBINARY -> new ColumnEncoding(
                    Schema.create(Schema.Type.BYTES), value -> ByteBuffer.wrap(require(value, byte[].class, type)));
            default -> throw unsupported(type);
        };
    }

    private static ColumnEncoding decimal(DecimalType type) {
        Schema schema = LogicalTypes.decimal(type.getPrecision(), type.getScale())
                .addToSchema(Schema.create(Schema.Type.BYTES));
        return new ColumnEncoding(schema, value -> {
            BigDecimal decimal = require(value, BigDecimal.class, type).setScale(type.getScale(), RoundingMode.UNNECESSARY);
            if (decimal.precision() > type.getPrecision()) {
                throw new IllegalArgumentException("Value exceeds " + type.asSummaryString() + " precision: " + decimal);
            }
            return ByteBuffer.wrap(decimal.unscaledValue().toByteArray());
        });
    }

    private static ColumnEncoding time(TimeType type) {
        int precision = requireMicrosecondPrecision(type.getPrecision(), type);
        Schema schema = precision <= 3
                ? LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT))
                : LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG));
        return new ColumnEncoding(schema, value -> {
            LocalTime time = require(value, LocalTime.class, type);
            requireValuePrecision(time.getNano(), precision, type);
            long nanos = time.toNanoOfDay();
            return precision <= 3 ? Math.toIntExact(nanos / 1_000_000L) : nanos / 1_000L;
        });
    }

    private static ColumnEncoding timestamp(TimestampType type) {
        int precision = requireMicrosecondPrecision(type.getPrecision(), type);
        Schema schema = precision <= 3
                ? LogicalTypes.localTimestampMillis().addToSchema(Schema.create(Schema.Type.LONG))
                : LogicalTypes.localTimestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
        return new ColumnEncoding(schema, value -> {
            LocalDateTime timestamp = require(value, LocalDateTime.class, type);
            requireValuePrecision(timestamp.getNano(), precision, type);
            long seconds = timestamp.toEpochSecond(ZoneOffset.UTC);
            return precision <= 3
                    ? Math.addExact(Math.multiplyExact(seconds, 1_000L), timestamp.getNano() / 1_000_000L)
                    : Math.addExact(Math.multiplyExact(seconds, 1_000_000L), timestamp.getNano() / 1_000L);
        });
    }

    private static ColumnEncoding localZonedTimestamp(LocalZonedTimestampType type) {
        int precision = requireMicrosecondPrecision(type.getPrecision(), type);
        Schema schema = precision <= 3
                ? LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG))
                : LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
        return new ColumnEncoding(schema, value -> {
            Instant timestamp = require(value, Instant.class, type);
            requireValuePrecision(timestamp.getNano(), precision, type);
            return precision <= 3
                    ? Math.addExact(Math.multiplyExact(timestamp.getEpochSecond(), 1_000L),
                            timestamp.getNano() / 1_000_000L)
                    : Math.addExact(Math.multiplyExact(timestamp.getEpochSecond(), 1_000_000L),
                            timestamp.getNano() / 1_000L);
        });
    }

    private static ColumnEncoding fixedBinary(Column column, LogicalType type, int index) {
        int length = ((org.apache.flink.table.types.logical.BinaryType) type).getLength();
        Schema schema = Schema.createFixed("export_row_fixed_" + index, null, null, length);
        return new ColumnEncoding(schema, value -> {
            byte[] bytes = require(value, byte[].class, type);
            if (bytes.length != length) {
                throw new IllegalArgumentException(column.getName() + " requires " + length + " bytes, got " + bytes.length);
            }
            return new GenericData.Fixed(schema, bytes);
        });
    }

    private static ColumnEncoding primitive(Schema.Type schemaType, Class<?> valueType) {
        Schema schema = Schema.create(schemaType);
        return new ColumnEncoding(schema, value -> require(value, valueType, schemaType.getName()));
    }

    private static int requireMicrosecondPrecision(int precision, LogicalType type) {
        if (precision > 6) {
            throw unsupported(type);
        }
        return precision;
    }

    private static void requireValuePrecision(int nanos, int precision, LogicalType type) {
        int divisor = (int) Math.pow(10, 9 - precision);
        if (nanos % divisor != 0) {
            throw new IllegalArgumentException("Value has finer precision than " + type.asSummaryString());
        }
    }

    private static Number requireNumber(Object value, LogicalType type) {
        return require(value, Number.class, type);
    }

    private static <T> T require(Object value, Class<T> expected, Object type) {
        if (!expected.isInstance(value)) {
            throw new IllegalArgumentException("Expected " + type + " value as " + expected.getSimpleName()
                    + ", got " + value.getClass().getName());
        }
        return expected.cast(value);
    }

    private static IllegalArgumentException unsupported(LogicalType type) {
        return new IllegalArgumentException("Unsupported Parquet export type: " + type.asSummaryString());
    }

    private record ColumnEncoding(Schema valueSchema, ValueConverter converter) {
        Object convert(Object value) {
            return converter.convert(value);
        }
    }

    @FunctionalInterface
    private interface ValueConverter {
        Object convert(Object value);
    }

    private static String normalizeFormat(String format) {
        if (format == null || format.isBlank()) {
            throw new IllegalArgumentException("format must not be blank");
        }
        return format.toUpperCase(Locale.ROOT);
    }

    private static void writeRecord(BufferedWriter writer, List<?> fields) throws IOException {
        for (int index = 0; index < fields.size(); index++) {
            if (index > 0) {
                writer.write(',');
            }
            String value = String.valueOf(fields.get(index));
            if (value.indexOf(',') >= 0 || value.indexOf('"') >= 0 || value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
                writer.write('"');
                writer.write(value.replace("\"", "\"\""));
                writer.write('"');
            } else {
                writer.write(value);
            }
        }
        writer.newLine();
    }
}
