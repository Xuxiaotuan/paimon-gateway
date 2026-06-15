# Task 08：实现 SQL 解析与风控服务（gateway-sql）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 08 |
| 阶段 | 核心后端（第 1 层） |
| 依赖 | Task 01（后端工程结构） |
| 对应设计章节 | 第 9 节（SQL 风控规则）、第 7 节（查询类型）、第 8 节（查询路由） |
| 预估耗时 | 8-10 小时（核心难点） |

## 目标

实现 SQL 解析、风险分析、SQL 改写（补 LIMIT）、查询路由判断。这是整个 Gateway 安全能力的核心。

## 执行步骤

### 1. 创建 SQL 解析服务

`gateway-sql/src/main/java/.../sql/SqlParserService.java`

基于 JSqlParser 解析 SQL：

```java
@Service
@Slf4j
public class SqlParserService {
    /**
     * 解析 SQL 为 Statement
     * 失败时抛 SqlParseException
     */
    public Statement parse(String sql) {
        try {
            return CCJSqlParserUtil.parse(sql);
        } catch (JSQLParserException e) {
            throw new SqlRejectedException("SQL 解析失败: " + e.getMessage());
        }
    }

    /**
     * 判断 SQL 是否为 SELECT 类型
     */
    public boolean isSelectQuery(Statement stmt) {
        return stmt instanceof Select;
    }

    /**
     * 判断 SQL 是否为危险语句
     */
    public boolean isDangerousStatement(Statement stmt) {
        return stmt instanceof Insert
            || stmt instanceof Update
            || stmt instanceof Delete
            || stmt instanceof Drop
            || stmt instanceof Alter
            || stmt instanceof Truncate
            || stmt instanceof Create;
    }

    /**
     * 判断是否为多语句
     */
    public boolean isMultiStatement(String sql) {
        try {
            Statements stmts = CCJSqlParserUtil.parseStatements(sql);
            return stmts.getStatements().size() > 1;
        } catch (JSQLParserException e) {
            return true; // 解析失败视为危险
        }
    }

    /**
     * 判断是否包含 LIMIT
     */
    public boolean hasLimit(Statement stmt) {
        if (stmt instanceof Select select) {
            PlainSelect plain = (PlainSelect) select.getSelectBody();
            return plain.getLimit() != null;
        }
        return false;
    }

    /**
     * 获取 LIMIT 值
     */
    public Long getLimitValue(Statement stmt) {
        // 解析 LIMIT 子句返回值
    }
}
```

### 2. 创建表名提取服务

`gateway-sql/src/main/java/.../sql/SqlTableExtractor.java`

```java
@Service
public class SqlTableExtractor {
    /**
     * 提取 SQL 中所有表名（含别名）
     * 返回 List<TableReference>
     *   TableReference: { catalog, schema, table }
     */
    public List<TableReference> extractTables(Statement stmt) {
        // 使用 JSqlParser 的 TablesNamesFinder
        TablesNamesFinder finder = new TablesNamesFinder();
        List<String> tableNames = finder.getTableList(stmt);
        // 解析 catalog.schema.table 格式
    }

    /**
     * 判断是否为 Paimon 系统表（$snapshots、$options 等）
     */
    public boolean isPaimonSystemTable(String tableName) {
        return tableName.contains("$snapshots")
            || tableName.contains("$schemas")
            || tableName.contains("$options")
            || tableName.contains("$partitions")
            || tableName.contains("$files");
    }
}
```

### 3. 创建分区过滤检查器

`gateway-sql/src/main/java/.../sql/PartitionFilterChecker.java`

```java
@Component
public class PartitionFilterChecker {
    /**
     * 检查 SQL WHERE 子句是否包含分区字段的过滤条件
     * @param stmt SQL Statement
     * @param partitionKeys 表的分区字段列表，如 ["dt", "channel"]
     * @return true = 包含分区过滤
     */
    public boolean hasPartitionFilter(Statement stmt, List<String> partitionKeys) {
        // 解析 WHERE 子句中的所有条件字段
        // 检查 partitionKeys 中的每个字段是否出现在条件中
    }

    /**
     * 检查分区过滤是否精确（=、IN）而非模糊（>、<、BETWEEN）
     */
    public boolean isPartitionFilterPrecise(Statement stmt, List<String> partitionKeys) {
        // 精确匹配：dt = '2026-06-16' 或 dt IN ('2026-06-16', '2026-06-15')
    }
}
```

### 4. 创建 SQL 风险分析器

`gateway-sql/src/main/java/.../sql/SqlRiskAnalyzer.java`

```java
@Service
@Slf4j
public class SqlRiskAnalyzer {
    @Autowired private SqlParserService parserService;
    @Autowired private SqlTableExtractor tableExtractor;
    @Autowired private PartitionFilterChecker partitionChecker;

    /**
     * 完整的 SQL 风险分析
     * @return SqlAnalysisResult
     */
    public SqlAnalysisResult analyze(String sql, String queryType,
                                      TablePolicyEntity policy) {
        SqlAnalysisResult result = new SqlAnalysisResult();

        // 1. 多语句检查
        if (parserService.isMultiStatement(sql)) {
            result.reject("禁止多语句 SQL");
            return result;
        }

        // 2. 解析 SQL
        Statement stmt = parserService.parse(sql);

        // 3. 类型检查（只允许 SELECT/SHOW/DESCRIBE）
        if (!parserService.isSelectQuery(stmt)) {
            result.reject("只允许 SELECT 查询");
            return result;
        }

        // 4. 危险语句检查
        if (parserService.isDangerousStatement(stmt)) {
            result.reject("禁止 DML/DDL 操作");
            return result;
        }

        // 5. 提取表名
        List<TableReference> tables = tableExtractor.extractTables(stmt);
        result.setTables(tables);

        // 6. 检查表授权（通过 policy）
        // ...

        // 7. Preview 规则检查
        if ("PREVIEW".equals(queryType)) {
            applyPreviewRules(stmt, tables, policy, result);
        }

        // 8. Export 规则检查
        if ("EXPORT".equals(queryType)) {
            applyExportRules(stmt, tables, policy, result);
        }

        // 9. 判断路由类型
        result.setRouteType(determineRouteType(queryType, result.getRiskLevel()));

        return result;
    }

    private void applyPreviewRules(Statement stmt, List<TableReference> tables,
                                    TablePolicyEntity policy,
                                    SqlAnalysisResult result) {
        // 规则 1: 无 LIMIT 自动补 LIMIT 100
        // 规则 2: 最大 LIMIT 1000
        // 规则 3: 大表必须带分区条件
        // 规则 4: SELECT * 大表 LIMIT 最大 100
        // 规则 5: JOIN 表最多 2 张
        // 规则 6: GROUP BY 字段最多 5 个
        // 规则 7: 禁止 GROUP BY 高基数字段
    }

    private void applyExportRules(Statement stmt, List<TableReference> tables,
                                   TablePolicyEntity policy,
                                   SqlAnalysisResult result) {
        // 规则 1: 必须异步执行
        // 规则 2: 检查分区过滤
        // 规则 3: 检查并发限制
    }
}
```

### 5. 创建 SQL 改写器

`gateway-sql/src/main/java/.../sql/SqlRewriter.java`

```java
@Component
public class SqlRewriter {
    /**
     * 自动补 LIMIT
     */
    public String addLimit(String sql, int maxLimit) {
        Statement stmt = CCJSqlParserUtil.parse(sql);
        if (stmt instanceof Select select) {
            PlainSelect plain = (PlainSelect) select.getSelectBody();
            if (plain.getLimit() == null) {
                plain.setLimit(new Limit().withRowCount(new LongValue(maxLimit)));
            } else {
                // 检查现有 LIMIT 是否超过 maxLimit
                long existing = ((LongValue) plain.getLimit().getRowCount()).getValue();
                if (existing > maxLimit) {
                    plain.getLimit().setRowCount(new LongValue(maxLimit));
                }
            }
        }
        return stmt.toString();
    }

    /**
     * 添加分区过滤条件（如前端未填，自动补全）
     */
    public String addPartitionFilter(String sql, String partitionKey, String partitionValue) {
        // 在 WHERE 子句中添加 partitionKey = 'partitionValue'
    }
}
```

### 6. 创建风险规则引擎

`gateway-sql/src/main/java/.../sql/rule/SqlRuleEngine.java`

```java
@Component
public class SqlRuleEngine {
    private final List<SqlRule> rules;

    public SqlRuleEngine() {
        this.rules = List.of(
            new NoMultiStatementRule(),
            new ReadOnlyRule(),
            new NoDangerousFunctionRule(),  // SLEEP, BENCHMARK 等
            new MaxJoinTablesRule(),
            new MaxGroupByKeysRule(),
            new PartitionFilterRule()
        );
    }

    /**
     * 执行所有规则，返回触发的风险项列表
     */
    public List<SqlRiskItem> executeRules(Statement stmt, String queryType,
                                           TablePolicyEntity policy) {
        return rules.stream()
            .filter(rule -> rule.supports(queryType))
            .map(rule -> rule.check(stmt, policy))
            .filter(Objects::nonNull)
            .toList();
    }
}
```

### 7. 创建查询路由判断

`gateway-sql/src/main/java/.../sql/QueryRouter.java`

```java
@Component
public class QueryRouter {
    /**
     * 判断查询路由类型（第 8 节路由规则）
     *
     * 1. Paimon 系统表 → SESSION_JOB
     * 2. PREVIEW + 低风险 → SESSION_JOB
     * 3. PREVIEW + 中风险 → SESSION_JOB（带告警）
     * 4. EXPORT → APPLICATION_JOB
     * 5. 高风险 → REJECT
     */
    public RouteType determineRoute(String queryType, RiskLevel riskLevel,
                                     boolean isSystemTable) {
        if (isSystemTable) return RouteType.SESSION_JOB;
        if ("REJECTED".equals(riskLevel.name())) return null; // 已拒绝
        if ("EXPORT".equals(queryType)) return RouteType.APPLICATION_JOB;
        return RouteType.SESSION_JOB;
    }
}
```

### 8. 创建分析结果模型

```java
@Data
public class SqlAnalysisResult {
    private boolean accepted = true;
    private String rejectReason;
    private RiskLevel riskLevel = RiskLevel.LOW;
    private RouteType routeType;
    private String rewrittenSql;
    private List<TableReference> tables = new ArrayList<>();
    private List<SqlRiskItem> riskItems = new ArrayList<>();

    public void reject(String reason) {
        this.accepted = false;
        this.rejectReason = reason;
        this.riskLevel = RiskLevel.REJECTED;
    }

    public void addRisk(RiskLevel level, String message) {
        riskItems.add(new SqlRiskItem(level, message));
        if (level.ordinal() > riskLevel.ordinal()) {
            this.riskLevel = level;
        }
    }
}
```

## 验收标准

1. ✅ `SELECT * FROM table` 无 LIMIT → 自动补 `LIMIT 100`
2. ✅ `SELECT * FROM table LIMIT 2000` → 改写为 `LIMIT 1000`（超过上限）
3. ✅ `INSERT INTO ...` → 拒绝，返回"只允许 SELECT"
4. ✅ `SELECT * FROM t1; DROP TABLE t2;` → 拒绝，返回"禁止多语句"
5. ✅ 大表无分区过滤 → 拒绝（当 policy.requirePartitionFilter = true）
6. ✅ 系统表查询（`$snapshots`）→ 路由为 SESSION_JOB
7. ✅ Export 查询 → 路由为 APPLICATION_JOB
8. ✅ JOIN 超过 2 张表 → 风险标记为 HIGH
9. ✅ GROUP BY 高基数字段（order_id）→ 风险标记
10. ✅ 所有规则可通过单元测试独立验证
