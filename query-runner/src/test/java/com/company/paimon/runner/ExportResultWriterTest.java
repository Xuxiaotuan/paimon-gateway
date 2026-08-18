package com.company.paimon.runner;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

    private static TableResult tableResult(Row... rows) {
        TableResult result = mock(TableResult.class);
        when(result.getResolvedSchema()).thenReturn(ResolvedSchema.of(List.of(
                Column.physical("id", DataTypes.BIGINT()),
                Column.physical("name", DataTypes.STRING()))));
        when(result.collect()).thenAnswer(invocation -> CloseableIterator.adapterForIterator(List.of(rows).iterator()));
        return result;
    }
}
