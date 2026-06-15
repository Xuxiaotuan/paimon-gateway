# Task 12：开发 QueryRunner Flink Job 执行器

## 元信息

| 字段 | 值 |
|---|---|
| ID | 12 |
| 阶段 | 核心后端（第 1 层） |
| 依赖 | Task 01（后端工程结构）、Task 04（Gravitino 部署） |
| 对应设计章节 | 第 11 节（QueryRunner 设计） |
| 预估耗时 | 10-12 小时（核心难点，需 Flink 环境调试） |

## 目标

开发运行在 Flink Job 内部的 QueryRunner 程序，负责：接收参数 → 连接 Gravitino 获取 Catalog 配置 → 初始化 Flink TableEnvironment → 执行 SQL → 写结果 → 回调 Gateway。

## 注意事项

- 此模块**不使用 Spring Boot**，是纯 Java main class
- 使用 `maven-shade-plugin` 打 fat jar
- 不依赖任何 Gateway 内部模块
- 运行在 Flink TaskManager 进程中

## 执行步骤

### 1. 创建 QueryRunner 主入口

`query-runner/src/main/java/.../runner/QueryRunner.java`

```java
public class QueryRunner {
    public static void main(String[] args) throws Exception {
        // 1. 解析参数
        RunnerParams params = RunnerParams.parse(args);

        // 2. 初始化 Flink 执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        try {
            // 3. 从 Gravitino 获取 Catalog 配置
            GravitinoCatalogLoader loader = new GravitinoCatalogLoader(
                params.getGravitinoUrl(), params.getMetalake(), params.getCatalog());
            Map<String, String> catalogProps = loader.loadCatalogProperties();

            // 4. 注册 Paimon Catalog
            PaimonCatalogRegistrar registrar = new PaimonCatalogRegistrar(tableEnv);
            registrar.register(params.getCatalog(), catalogProps);

            // 5. USE CATALOG / USE DATABASE
            tableEnv.useCatalog(params.getCatalog());
            tableEnv.useDatabase(params.getSchema());

            // 6. 读取 SQL 文件
            String sql = readSqlFile(params.getSqlFile());
            // 处理多条 SQL（分号分割，只执行最后一条 SELECT）
            List<String> statements = splitStatements(sql);
            String finalQuery = statements.get(statements.size() - 1);

            // 7. 执行 SQL
            Table result = tableEnv.executeSql(finalQuery);

            // 8. 写结果
            if ("preview".equals(params.getQueryType())) {
                PreviewResultWriter writer = new PreviewResultWriter(
                    params.getResultPath(), params.getMaxRows());
                writer.write(result);
            } else {
                ExportResultWriter writer = new ExportResultWriter(
                    params.getResultPath(), params.getResultFormat());
                writer.write(result);
            }

            // 9. 回调 Gateway 成功
            GatewayCallbackClient callback = new GatewayCallbackClient(
                params.getGatewayCallbackUrl());
            callback.notifySuccess(params.getQueryId(), params.getResultPath());

        } catch (Exception e) {
            // 10. 写错误文件
            writeErrorFile(params.getResultPath(), e);

            // 11. 回调 Gateway 失败
            GatewayCallbackClient callback = new GatewayCallbackClient(
                params.getGatewayCallbackUrl());
            callback.notifyFailure(params.getQueryId(), e.getMessage());

            throw e;
        }
    }

    private static String readSqlFile(String sqlFilePath) throws Exception {
        // 如果是 S3 路径，使用 S3 SDK 读取
        // 如果是 HDFS 路径，使用 Hadoop FS API 读取
        // 如果是本地路径，直接读取
    }

    private static List<String> splitStatements(String sql) {
        // 按分号分割，排除空语句
    }

    private static void writeErrorFile(String resultPath, Exception e) {
        // 写 error.json 到结果目录
    }
}
```

### 2. 创建 RunnerParams 参数解析

```java
@Data
public class RunnerParams {
    private String queryId;
    private String queryType;        // preview / export
    private String sqlFile;
    private String resultPath;
    private String resultFormat;     // json / csv / parquet
    private int maxRows = 1000;
    private String gravitinoUrl;
    private String metalake;
    private String catalog;
    private String schema;
    private String gatewayCallbackUrl;

    public static RunnerParams parse(String[] args) {
        RunnerParams params = new RunnerParams();
        for (String arg : args) {
            if (arg.startsWith("--")) {
                String[] kv = arg.substring(2).split("=", 2);
                if (kv.length == 2) {
                    switch (kv[0]) {
                        case "query-id" -> params.queryId = kv[1];
                        case "query-type" -> params.queryType = kv[1];
                        case "sql-file" -> params.sqlFile = kv[1];
                        case "result-path" -> params.resultPath = kv[1];
                        case "result-format" -> params.resultFormat = kv[1];
                        case "max-rows" -> params.maxRows = Integer.parseInt(kv[1]);
                        case "gravitino-url" -> params.gravitinoUrl = kv[1];
                        case "metalake" -> params.metalake = kv[1];
                        case "catalog" -> params.catalog = kv[1];
                        case "schema" -> params.schema = kv[1]; // 可从 SQL 中提取
                        case "gateway-callback-url" -> params.gatewayCallbackUrl = kv[1];
                    }
                }
            }
        }
        // 校验必填参数
        validate(params);
        return params;
    }
}
```

### 3. 创建 GravitinoCatalogLoader

```java
public class GravitinoCatalogLoader {
    private final String gravitinoUrl;
    private final String metalake;
    private final String catalog;
    private final HttpClient httpClient = HttpClient.newHttpClient();

    /**
     * 从 Gravitino REST API 获取 Paimon Catalog 的 Properties
     * 返回值用于 Flink CREATE CATALOG 语句
     */
    public Map<String, String> loadCatalogProperties() throws Exception {
        String url = gravitinoUrl + "/api/metalakes/" + metalake
            + "/catalogs/" + catalog;

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .GET()
            .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new RuntimeException("Failed to load catalog from Gravitino: " + response.body());
        }

        // 解析 JSON 响应，提取 properties
        ObjectMapper mapper = new ObjectMapper();
        JsonNode root = mapper.readTree(response.body());
        JsonNode props = root.get("catalog").get("properties");

        Map<String, String> result = new HashMap<>();
        props.fields().forEachRemaining(entry -> result.put(entry.getKey(), entry.getValue().asText()));

        // 添加必要的 Paimon catalog type
        result.put("type", "paimon");

        return result;
    }
}
```

### 4. 创建 PaimonCatalogRegistrar

```java
public class PaimonCatalogRegistrar {
    private final StreamTableEnvironment tableEnv;

    public PaimonCatalogRegistrar(StreamTableEnvironment tableEnv) {
        this.tableEnv = tableEnv;
    }

    /**
     * 使用 Flink SQL 注册 Paimon Catalog
     *
     * 示例：
     * CREATE CATALOG paimon_catalog WITH (
     *   'type' = 'paimon',
     *   'warehouse' = 's3://bucket/paimon/warehouse',
     *   's3.endpoint' = 'http://minio:9000',
     *   ...
     * )
     */
    public void register(String catalogName, Map<String, String> properties) {
        StringBuilder sql = new StringBuilder();
        sql.append("CREATE CATALOG `").append(catalogName).append("` WITH (\n");

        List<String> props = new ArrayList<>();
        properties.forEach((k, v) ->
            props.add("  '" + k + "' = '" + v.replace("'", "\\'") + "'")
        );
        sql.append(String.join(",\n", props));
        sql.append("\n)");

        tableEnv.executeSql(sql.toString());
        System.out.println("Registered Paimon catalog: " + catalogName);
    }
}
```

### 5. 创建 PreviewResultWriter

```java
public class PreviewResultWriter {
    private final String resultPath;
    private final int maxRows;

    /**
     * 将查询结果写为 JSON 文件
     *
     * 格式：
     * {
     *   "columns": ["col1", "col2", ...],
     *   "types": ["VARCHAR", "BIGINT", ...],
     *   "rows": [
     *     ["value1", 123],
     *     ["value2", 456]
     *   ],
     *   "totalRows": 100,
     *   "truncated": false
     * }
     */
    public void write(Table result) throws Exception {
        // 1. 获取列名和类型
        // 2. 收集行数据（最多 maxRows 行）
        // 3. 构建 JSON 结构
        // 4. 写入 S3/HDFS resultPath/data.json
    }
}
```

### 6. 创建 ExportResultWriter

```java
public class ExportResultWriter {
    private final String resultPath;
    private final String format;  // parquet / csv

    /**
     * 将查询结果写为 Parquet 或 CSV 文件
     *
     * 使用 Flink FileSystemTableSink：
     * INSERT INTO `result_table`
     * SELECT * FROM source_table
     *
     * 或直接使用 Flink Table API 的 executeInsert
     */
    public void write(Table result) throws Exception {
        if ("parquet".equals(format)) {
            writeParquet(result);
        } else if ("csv".equals(format)) {
            writeCsv(result);
        }
    }

    private void writeParquet(Table result) throws Exception {
        // 使用 Flink 的 FileSystem SQL Connector
        // CREATE TABLE result_sink (...) WITH ('connector'='filesystem', 'format'='parquet', 'path'=...)
        // INSERT INTO result_sink SELECT * FROM result
    }
}
```

### 7. 创建 GatewayCallbackClient

```java
public class GatewayCallbackClient {
    private final String callbackUrl;
    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final ObjectMapper mapper = new ObjectMapper();

    public GatewayCallbackClient(String callbackUrl) {
        this.callbackUrl = callbackUrl;
    }

    public void notifySuccess(String queryId, String resultPath) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("queryId", queryId);
        body.put("status", "SUCCESS");
        body.put("resultPath", resultPath);
        // 列出结果文件
        body.put("resultFiles", listResultFiles(resultPath));

        sendCallback(body);
    }

    public void notifyFailure(String queryId, String errorMessage) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("queryId", queryId);
        body.put("status", "FAILED");
        body.put("errorMessage", errorMessage);

        sendCallback(body);
    }

    private void sendCallback(Map<String, Object> body) throws Exception {
        String json = mapper.writeValueAsString(body);
        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create(callbackUrl))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(json))
            .timeout(Duration.ofSeconds(10))
            .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            System.err.println("Callback failed: " + response.body());
        }
    }
}
```

### 8. 配置 Maven Shade Plugin

`query-runner/pom.xml` 关键配置：

```xml
<build>
    <plugins>
        <plugin>
            <groupId>org.apache.maven.plugins</groupId>
            <artifactId>maven-shade-plugin</artifactId>
            <version>3.5.2</version>
            <executions>
                <execution>
                    <phase>package</phase>
                    <goals><goal>shade</goal></goals>
                    <configuration>
                        <transformers>
                            <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                                <mainClass>com.company.paimon.gateway.runner.QueryRunner</mainClass>
                            </transformer>
                        </transformers>
                        <filters>
                            <filter>
                                <artifact>*:*</artifact>
                                <excludes>
                                    <exclude>META-INF/*.SF</exclude>
                                    <exclude>META-INF/*.DSA</exclude>
                                    <exclude>META-INF/*.RSA</exclude>
                                </excludes>
                            </filter>
                        </filters>
                    </configuration>
                </execution>
            </executions>
        </plugin>
    </plugins>
</build>
```

### 9. 构建并集成到镜像

```bash
cd /Users/xujiawei/magic/workbench/paimon-gateway
mvn clean package -pl query-runner -am -DskipTests

# 将 jar 复制到 Docker 构建目录
cp query-runner/target/paimon-query-runner.jar docker/flink-paimon-query/lib/

# 重新构建 Flink 镜像
cd docker/flink-paimon-query
docker build -t your-registry/flink-paimon-query:1.1.0 .
docker push your-registry/flink-paimon-query:1.1.0
```

## 验收标准

1. ✅ `mvn package` 生成 fat jar（约 50-100MB）
2. ✅ jar 包含 Main-Class manifest
3. ✅ 集成到 Flink 镜像后，手动提交 FlinkSessionJob 能执行
4. ✅ 能从 Gravitino 读取 Catalog Properties
5. ✅ 能注册 Paimon Catalog 并执行 SQL 查询
6. ✅ Preview 结果正确写为 JSON 文件
7. ✅ Export 结果正确写为 Parquet/CSV 文件
8. ✅ 成功/失败时正确回调 Gateway
9. ✅ 错误信息写入 error.json
