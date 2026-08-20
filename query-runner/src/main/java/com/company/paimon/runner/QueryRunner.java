package com.company.paimon.runner;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;

import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class QueryRunner {

    private QueryRunner() {
    }

    public static void main(String[] args) throws Exception {
        LaunchContext launch = parseLaunchContext(args);
        TaskDescriptorClient client = new TaskDescriptorClient(HttpClient.newHttpClient(), new ObjectMapper());
        run(launch, client);
    }

    static LaunchContext parseLaunchContext(String[] args) {
        if (args.length != 5) {
            throw usage();
        }
        Map<String, String> values = new LinkedHashMap<>();
        for (String argument : args) {
            int separator = argument.indexOf('=');
            if (!argument.startsWith("--") || separator < 3
                    || values.putIfAbsent(argument.substring(2, separator), argument.substring(separator + 1)) != null) {
                throw usage();
            }
        }
        try {
            return new LaunchContext(
                    URI.create(values.get("descriptor-url")), URI.create(values.get("callback-url")),
                    UUID.fromString(values.get("query-id")), Integer.parseInt(values.get("attempt")),
                    values.get("job-token"));
        } catch (RuntimeException failure) {
            throw usage();
        }
    }

    static void run(LaunchContext launch, TaskDescriptorClient client) throws Exception {
        ObjectMapper json = new ObjectMapper();
        run(launch, client, descriptor -> {
            TableEnvironment tableEnvironment = TableEnvironment.create(EnvironmentSettings.inBatchMode());
            registerCatalog(tableEnvironment, descriptor.catalog(), client.loadCatalogProperties(descriptor));
            tableEnvironment.useCatalog(descriptor.catalog());
            tableEnvironment.useDatabase(descriptor.schema());
            TableResult result = tableEnvironment.executeSql(descriptor.sql());
            return writeResult(descriptor, result, json);
        });
    }

    static void run(LaunchContext launch, TaskDescriptorClient client, QueryExecution execution) throws Exception {
        client.callback(launch.callbackUrl(), launch.queryId(), launch.attempt(), launch.jobToken(), "RUNNING");
        TaskDescriptorClient.TaskDescriptor descriptor;
        try {
            descriptor = client.fetch(launch.descriptorUrl(), launch.jobToken());
        } catch (Exception failure) {
            try {
                client.callback(launch.callbackUrl(), launch.queryId(), launch.attempt(), launch.jobToken(), "FAILED");
            } catch (Exception callbackFailure) {
                failure.addSuppressed(callbackFailure);
            }
            throw failure;
        }
        ResultOutput output;
        try {
            output = execution.execute(descriptor);
        } catch (Exception failure) {
            try {
                client.callback(descriptor, "FAILED");
            } catch (Exception callbackFailure) {
                failure.addSuppressed(callbackFailure);
            }
            throw failure;
        }
        try {
            client.callback(descriptor, "FINISHED", output.path().toUri(), output.format());
        } catch (Exception failure) {
            if (failure instanceof TaskDescriptorClient.CallbackRejectedException) {
                try {
                    client.callback(descriptor, "FAILED");
                } catch (Exception callbackFailure) {
                    failure.addSuppressed(callbackFailure);
                }
            }
            throw failure;
        }
    }

    static ResultOutput writeResult(
            TaskDescriptorClient.TaskDescriptor descriptor,
            TableResult result,
            ObjectMapper json) throws Exception {
        if ("PREVIEW".equals(descriptor.intent()) || "RUNTIME_METADATA".equals(descriptor.intent())) {
            Path output = outputFile(descriptor.resultPath());
            new PreviewResultWriter(json).write(result, output, descriptor.maxRows());
            return new ResultOutput(output, "JSON");
        }
        if ("EXPORT".equals(descriptor.intent())) {
            String format = descriptor.exportFormat();
            Path output = new ExportResultWriter().write(
                    result, outputDirectory(descriptor.resultPath()), format);
            return new ResultOutput(output, format);
        }
        throw new IllegalArgumentException("Unsupported descriptor intent: " + descriptor.intent());
    }

    private static IllegalArgumentException usage() {
        return new IllegalArgumentException("Usage: QueryRunner --descriptor-url=<url> --job-token=<token> "
                + "--callback-url=<url> --query-id=<uuid> --attempt=<number>");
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

    record LaunchContext(URI descriptorUrl, URI callbackUrl, UUID queryId, int attempt, String jobToken) {
        LaunchContext {
            Objects.requireNonNull(descriptorUrl, "descriptorUrl");
            Objects.requireNonNull(callbackUrl, "callbackUrl");
            Objects.requireNonNull(queryId, "queryId");
            if (attempt < 0) {
                throw new IllegalArgumentException("attempt must not be negative");
            }
            if (jobToken == null || jobToken.isBlank()) {
                throw new IllegalArgumentException("jobToken must not be blank");
            }
        }
    }

    record ResultOutput(Path path, String format) {
        ResultOutput {
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(format, "format");
        }
    }

    @FunctionalInterface
    interface QueryExecution {
        ResultOutput execute(TaskDescriptorClient.TaskDescriptor descriptor) throws Exception;
    }
}
