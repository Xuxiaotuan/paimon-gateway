# Task 07：实现 Gravitino 元数据服务（gateway-metadata）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 07 |
| 阶段 | 核心后端（第 1 层） |
| 依赖 | Task 04（Gravitino 部署完成） |
| 对应设计章节 | 第 6.1 节、第 14.2 节、第 21 节（缓存策略） |
| 预估耗时 | 6-8 小时 |

## 目标

封装 Gravitino REST API，实现元数据查询服务 + 缓存 + 5 个 Metadata API。

## 执行步骤

### 1. 创建 Gravitino REST Client 封装

`gateway-metadata/src/main/java/.../metadata/GravitinoMetadataService.java`

由于 Gravitino Java Client 可能不在 Maven Central，使用 RestTemplate/WebClient 调用 REST API：

```java
@Service
@Slf4j
public class GravitinoMetadataService {
    @Value("${gravitino.url}")
    private String gravitinoUrl;
    @Value("${gravitino.metalake}")
    private String defaultMetalake;

    private final RestTemplate restTemplate = new RestTemplate();

    /**
     * 查询所有 Metalake
     */
    public List<MetalakeVO> listMetalakes() {
        String url = gravitinoUrl + "/api/metalakes";
        // GET 请求，解析响应
    }

    /**
     * 查询指定 Metalake 下的所有 Catalog
     */
    public List<CatalogVO> listCatalogs(String metalake) {
        String url = gravitinoUrl + "/api/metalakes/" + metalake + "/catalogs";
    }

    /**
     * 查询 Catalog 下的所有 Schema
     */
    public List<SchemaVO> listSchemas(String metalake, String catalog) {
        String url = gravitinoUrl + "/api/metalakes/" + metalake
            + "/catalogs/" + catalog + "/schemas";
    }

    /**
     * 查询 Schema 下的所有 Table
     */
    public List<TableVO> listTables(String metalake, String catalog, String schema) {
        String url = gravitinoUrl + "/api/metalakes/" + metalake
            + "/catalogs/" + catalog + "/schemas/" + schema + "/tables";
    }

    /**
     * 查询 Table 详情（含 Column、Properties）
     */
    public TableDetailVO getTableDetail(String metalake, String catalog,
                                         String schema, String table) {
        String url = gravitinoUrl + "/api/metalakes/" + metalake
            + "/catalogs/" + catalog + "/schemas/" + schema
            + "/tables/" + table + "?details=true";
    }

    /**
     * 查询 Table 的 Column 列表
     */
    public List<ColumnVO> listColumns(String metalake, String catalog,
                                       String schema, String table) {
        // 从 getTableDetail 中解析 columns 字段
    }
}
```

### 2. Gravitino REST API 响应解析

Gravitino REST API 返回结构参考：

```json
// GET /api/metalakes/prod_lake/catalogs/paimon_catalog/schemas/default/tables/my_table
{
  "table": {
    "name": "my_table",
    "properties": {
      "bucket": "1",
      "changelog-producer": "none",
      "snapshot.time-retained": "1 h"
    },
    "columns": [
      {
        "name": "order_id",
        "type": "bigint",
        "nullable": true,
        "comment": "订单ID"
      }
    ]
  }
}
```

封装解析逻辑为 VO 对象。

### 3. 创建元数据缓存服务

`gateway-metadata/src/main/java/.../metadata/MetadataCacheService.java`

使用 Caffeine 做本地缓存（按第 21 节缓存策略）：

```java
@Service
public class MetadataCacheService {
    private final Cache<String, Object> metalakeCache;    // TTL 5min
    private final Cache<String, Object> catalogCache;     // TTL 5min
    private final Cache<String, Object> schemaCache;      // TTL 5min
    private final Cache<String, Object> tableListCache;   // TTL 1-5min
    private final Cache<String, Object> tableDetailCache; // TTL 5-30min

    public MetadataCacheService() {
        metalakeCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofMinutes(5))
            .maximumSize(100)
            .build();
        catalogCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofMinutes(5))
            .maximumSize(500)
            .build();
        schemaCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofMinutes(5))
            .maximumSize(1000)
            .build();
        tableListCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofMinutes(2))
            .maximumSize(5000)
            .build();
        tableDetailCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofMinutes(15))
            .maximumSize(2000)
            .build();
    }

    // 封装缓存穿透逻辑：cache miss → 调 GravitinoMetadataService → 写缓存 → 返回
    public List<CatalogVO> getCatalogs(String metalake) {
        String key = "catalogs:" + metalake;
        return (List<CatalogVO>) catalogCache.get(key,
            k -> gravitinoMetadataService.listCatalogs(metalake));
    }
    // ... 其他方法类似
}
```

> 如果需要跨实例共享缓存，可同时配置 Redis 缓存（L1 = Caffeine, L2 = Redis）。

### 4. 创建元数据组装器

`gateway-metadata/src/main/java/.../metadata/MetadataAssembler.java`

负责将 Gravitino 原始返回结构转换为前端需要的格式：

```java
@Component
public class MetadataAssembler {
    /**
     * 组装元数据树结构（前端 MetadataTree 需要）
     * 返回格式：
     * [
     *   {
     *     label: "prod_lake",
     *     type: "metalake",
     *     children: [
     *       {
     *         label: "paimon_catalog",
     *         type: "catalog",
     *         children: [
     *           { label: "default", type: "schema", children: [...] }
     *         ]
     *       }
     *     ]
     *   }
     * ]
     */
    public List<TreeNodeVO> buildMetadataTree(String metalake) { ... }

    /**
     * 组装 Table 详情（含 Tab 数据）
     */
    public TableDetailVO assembleTableDetail(TableDetailVO detail,
                                              List<ColumnVO> columns) { ... }
}
```

### 5. 创建 Metadata Controller

`gateway-metadata/src/main/java/.../metadata/controller/MetadataController.java`

```java
@RestController
@RequestMapping("/api/metadata")
public class MetadataController {

    @GetMapping("/metalakes")
    public ApiResponse<List<MetalakeVO>> listMetalakes() { ... }

    @GetMapping("/catalogs")
    public ApiResponse<List<CatalogVO>> listCatalogs(
        @RequestParam(defaultValue = "${gravitino.metalake}") String metalake) { ... }

    @GetMapping("/catalogs/{catalog}/schemas")
    public ApiResponse<List<SchemaVO>> listSchemas(
        @PathVariable String catalog,
        @RequestParam(defaultValue = "${gravitino.metalake}") String metalake) { ... }

    @GetMapping("/catalogs/{catalog}/schemas/{schema}/tables")
    public ApiResponse<List<TableVO>> listTables(
        @PathVariable String catalog,
        @PathVariable String schema,
        @RequestParam(defaultValue = "${gravitino.metalake}") String metalake) { ... }

    @GetMapping("/catalogs/{catalog}/schemas/{schema}/tables/{table}")
    public ApiResponse<TableDetailVO> getTableDetail(
        @PathVariable String catalog,
        @PathVariable String schema,
        @PathVariable String table,
        @RequestParam(defaultValue = "${gravitino.metalake}") String metalake) { ... }
}
```

### 6. 创建 VO / DTO 类

```
gateway-metadata/src/main/java/.../metadata/dto/
├── MetalakeVO.java          // { name, properties }
├── CatalogVO.java           // { name, type, provider, properties }
├── SchemaVO.java            // { name }
├── TableVO.java             // { name, comment }
├── TableDetailVO.java       // { name, columns[], properties, partitionKeys }
├── ColumnVO.java            // { name, type, nullable, comment }
└── TreeNodeVO.java          // { label, type, children[] }  前端树结构
```

### 7. 记录审计

每次 Metadata 查询写审计日志（通过 `AuditEventPublisher`，Task 13 实现后接入）。

## 验收标准

1. ✅ Gravitino REST API 调用封装正确，能解析返回结构
2. ✅ Caffeine 缓存生效，第二次请求不调 Gravitino（检查日志）
3. ✅ 5 个 API 均可正常调用并返回数据
4. ✅ 前端树结构数据格式正确（`TreeNodeVO`）
5. ✅ Table Detail 包含 Columns 和 Properties
6. ✅ Gravitino 不可达时返回友好错误信息（不暴露堆栈）
