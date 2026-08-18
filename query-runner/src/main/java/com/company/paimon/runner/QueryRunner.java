package com.company.paimon.runner;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;

import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.util.Map;

public final class QueryRunner {

    private QueryRunner() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: QueryRunner --descriptor-url=<server-issued-url> --job-token=<token>");
        }
        String descriptorUrl = null;
        String jobToken = null;
        for (String argument : args) {
            if (argument.startsWith("--descriptor-url=") && descriptorUrl == null) {
                descriptorUrl = argument.substring("--descriptor-url=".length());
            } else if (argument.startsWith("--job-token=") && jobToken == null) {
                jobToken = argument.substring("--job-token=".length());
            } else {
                throw new IllegalArgumentException("Usage: QueryRunner --descriptor-url=<server-issued-url> --job-token=<token>");
            }
        }
        if (descriptorUrl == null || descriptorUrl.isBlank() || jobToken == null || jobToken.isBlank()) {
            throw new IllegalArgumentException("Usage: QueryRunner --descriptor-url=<server-issued-url> --job-token=<token>");
        }
        run(URI.create(descriptorUrl), jobToken);
    }

    static void run(URI descriptorUrl, String jobToken) throws Exception {
        ObjectMapper json = new ObjectMapper();
        TaskDescriptorClient client = new TaskDescriptorClient(HttpClient.newHttpClient(), json);
        TaskDescriptorClient.TaskDescriptor descriptor = client.fetch(descriptorUrl, jobToken);
        try {
            TableEnvironment tableEnvironment = TableEnvironment.create(EnvironmentSettings.inBatchMode());
            registerCatalog(tableEnvironment, descriptor.catalog(), client.loadCatalogProperties(descriptor));
            tableEnvironment.useCatalog(descriptor.catalog());
            tableEnvironment.useDatabase(descriptor.schema());
            TableResult result = tableEnvironment.executeSql(descriptor.sql());
            if ("PREVIEW".equals(descriptor.intent())) {
                new PreviewResultWriter(json).write(result, outputFile(descriptor.resultPath()), descriptor.maxRows());
            } else if ("EXPORT".equals(descriptor.intent())) {
                new ExportResultWriter().write(result, outputDirectory(descriptor.resultPath()), "CSV");
            } else {
                throw new IllegalArgumentException("Unsupported descriptor intent: " + descriptor.intent());
            }
            client.callback(descriptor, "FINISHED");
        } catch (Exception failure) {
            try {
                client.callback(descriptor, "FAILED");
            } catch (Exception callbackFailure) {
                failure.addSuppressed(callbackFailure);
            }
            throw failure;
        }
    }

    private static Path outputFile(String resultPath) {
        return outputDirectory(resultPath).resolve("data.json");
    }

    private static Path outputDirectory(String resultPath) {
        URI uri = URI.create(resultPath);
        return uri.getScheme() == null ? Path.of(resultPath) : Path.of(uri);
    }

    private static void registerCatalog(TableEnvironment tableEnvironment, String catalog, Map<String, String> properties) {
        String entries = properties.entrySet().stream()
                .map(entry -> "'" + escape(entry.getKey()) + "' = '" + escape(entry.getValue()) + "'")
                .collect(java.util.stream.Collectors.joining(", "));
        tableEnvironment.executeSql("CREATE CATALOG `" + catalog.replace("`", "``") + "` WITH (" + entries + ")");
    }

    private static String escape(String value) {
        return value.replace("'", "''");
    }
}
