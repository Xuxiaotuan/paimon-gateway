package com.company.paimon.runner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class QueryRunnerRuntimeMetadataTest {

    @TempDir
    Path resultDirectory;

    @Test
    void runtimeMetadataUsesJsonPreviewPathAndDescriptorMaxRows() throws Exception {
        ObjectMapper json = new ObjectMapper();
        TaskDescriptorClient.TaskDescriptor descriptor = new TaskDescriptorClient.TaskDescriptor(
                UUID.randomUUID(),
                0,
                "RUNTIME_METADATA",
                "SELECT * FROM `sales`.`reporting`.`orders$files` LIMIT 100",
                "sales",
                "reporting",
                "http://gravitino.test",
                "metalake-a",
                "CSV",
                resultDirectory.toUri().toString(),
                1,
                URI.create("http://gateway.test/internal/query-events"),
                "signed-job-token");
        TableResult tableResult = tableResult(Row.of(1L, "one"), Row.of(2L, "two"));

        var output = QueryRunner.writeResult(descriptor, tableResult, json);

        assertEquals(resultDirectory.resolve("data.json"), output.path());
        assertEquals("JSON", output.format());
        JsonNode stored = json.readTree(Files.readString(output.path()));
        assertEquals(1, stored.path("rows").size());
        assertTrue(stored.path("truncated").asBoolean());
    }

    private static TableResult tableResult(Row... rows) throws IOException {
        TableResult result = mock(TableResult.class);
        when(result.getResolvedSchema()).thenReturn(ResolvedSchema.of(List.of(
                Column.physical("id", DataTypes.BIGINT()),
                Column.physical("name", DataTypes.STRING()))));
        when(result.collect()).thenAnswer(
                invocation -> CloseableIterator.adapterForIterator(List.of(rows).iterator()));
        return result;
    }
}
