package com.company.paimon.runner;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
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
        List<String> columns = result.getResolvedSchema().getColumnNames();
        SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record("export_row").fields();
        for (String column : columns) {
            fields = fields.name(column).type().optional().stringType();
        }
        Schema schema = fields.endRecord();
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
                    record.put(columns.get(index), value == null ? null : String.valueOf(value));
                }
                writer.write(record);
            }
        }
        return output;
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
