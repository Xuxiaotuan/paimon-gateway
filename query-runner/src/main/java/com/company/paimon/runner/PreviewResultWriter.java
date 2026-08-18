package com.company.paimon.runner;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class PreviewResultWriter {

    private final ObjectMapper json;

    public PreviewResultWriter(ObjectMapper json) {
        this.json = Objects.requireNonNull(json, "json");
    }

    public void write(TableResult result, Path outputFile, int maxRows) throws Exception {
        Objects.requireNonNull(result, "result");
        Objects.requireNonNull(outputFile, "outputFile");
        if (maxRows < 1) {
            throw new IllegalArgumentException("maxRows must be positive");
        }

        List<List<Object>> rows = new ArrayList<>();
        boolean truncated;
        try (CloseableIterator<Row> iterator = result.collect()) {
            while (iterator.hasNext() && rows.size() < maxRows) {
                rows.add(fields(iterator.next()));
            }
            truncated = iterator.hasNext();
        }

        Map<String, Object> preview = new LinkedHashMap<>();
        preview.put("columns", result.getResolvedSchema().getColumnNames());
        preview.put("types", result.getResolvedSchema().getColumnDataTypes().stream().map(Object::toString).toList());
        preview.put("rows", rows);
        preview.put("truncated", truncated);
        Files.createDirectories(outputFile.toAbsolutePath().getParent());
        json.writeValue(outputFile.toFile(), preview);
    }

    private static List<Object> fields(Row row) {
        List<Object> values = new ArrayList<>(row.getArity());
        for (int index = 0; index < row.getArity(); index++) {
            values.add(row.getField(index));
        }
        return values;
    }
}
