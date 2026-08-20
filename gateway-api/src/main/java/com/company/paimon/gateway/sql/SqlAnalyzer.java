package com.company.paimon.gateway.sql;

import com.company.paimon.gateway.policy.TablePolicy;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.HexValue;
import net.sf.jsqlparser.expression.JdbcNamedParameter;
import net.sf.jsqlparser.expression.JdbcParameter;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.Parenthesis;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.conditional.OrExpression;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.GreaterThan;
import net.sf.jsqlparser.expression.operators.relational.GreaterThanEquals;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.MinorThan;
import net.sf.jsqlparser.expression.operators.relational.MinorThanEquals;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.Statements;
import net.sf.jsqlparser.statement.DescribeStatement;
import net.sf.jsqlparser.statement.ShowStatement;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.Join;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.util.TablesNamesFinder;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.statement.select.SetOperationList;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

public final class SqlAnalyzer {

    private static final String MULTIPLE_STATEMENTS = "Multiple SQL statements are not allowed";
    private static final String UNSUPPORTED_STATEMENT = "Only SELECT, SHOW, and DESCRIBE statements are allowed";
    private static final long MAX_PREVIEW_LIMIT = 1000;

    private final PreviewSqlRewriter previewSqlRewriter;

    public SqlAnalyzer() {
        this(new PreviewSqlRewriter());
    }

    SqlAnalyzer(PreviewSqlRewriter previewSqlRewriter) {
        this.previewSqlRewriter = Objects.requireNonNull(previewSqlRewriter, "previewSqlRewriter");
    }

    public SqlAnalysis analyze(String sql, QueryIntent intent, List<TablePolicy> policies) {
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(policies, "policies");

        final Statements statements;
        try {
            statements = CCJSqlParserUtil.parseStatements(sql);
        } catch (JSQLParserException exception) {
            return rejected(List.of("SQL could not be parsed"), List.of());
        }
        if (statements.size() != 1) {
            return rejected(List.of(MULTIPLE_STATEMENTS), List.of());
        }

        Statement statement = statements.get(0);
        if (!isAllowedStatement(statement)) {
            return rejected(List.of(UNSUPPORTED_STATEMENT), List.of());
        }
        List<String> selectReasons = selectReasons(statement, intent);
        if (!selectReasons.isEmpty()) {
            return rejected(selectReasons, List.of());
        }

        List<String> referencedTables = List.copyOf(new TablesNamesFinder().getTables(statement));
        List<String> reasons = policyReasons(statement, intent, referencedTables, policies);
        if (!reasons.isEmpty()) {
            return rejected(reasons, referencedTables);
        }

        String rewrittenSql = intent == QueryIntent.PREVIEW
                ? previewSqlRewriter.addDefaultLimit(statement)
                : statement.toString();
        return new SqlAnalysis(true, List.of(), referencedTables, rewrittenSql);
    }

    private boolean isAllowedStatement(Statement statement) {
        if (statement instanceof Select) {
            return true;
        }
        return statement instanceof ShowStatement || statement instanceof DescribeStatement;
    }

    private List<String> selectReasons(Statement statement, QueryIntent intent) {
        if (!(statement instanceof Select select)) {
            return List.of();
        }
        String unsafeReason = unsafeSelectReason(select);
        if (unsafeReason != null) {
            return List.of(unsafeReason);
        }
        if (intent != QueryIntent.PREVIEW) {
            return List.of();
        }
        if (select.getLimit() != null && exceedsPreviewLimit(select.getLimit().getRowCount())) {
            return List.of("Preview limit exceeds maximum of " + MAX_PREVIEW_LIMIT);
        }
        if (select.getFetch() != null && exceedsPreviewLimit(select.getFetch().getExpression())) {
            return List.of("Preview limit exceeds maximum of " + MAX_PREVIEW_LIMIT);
        }
        return List.of();
    }

    private String unsafeSelectReason(Select select) {
        if (select instanceof PlainSelect plainSelect) {
            if ((plainSelect.getIntoTables() != null && !plainSelect.getIntoTables().isEmpty())
                    || plainSelect.getIntoTempTable() != null) {
                return "SELECT INTO is not allowed";
            }
            if (select.getForClause() != null || plainSelect.getForMode() != null
                    || plainSelect.getForUpdateTable() != null || plainSelect.isNoWait() || plainSelect.isSkipLocked()) {
                return "SELECT locking clauses are not allowed";
            }
            String fromItemReason = unsafeFromItemReason(plainSelect.getFromItem());
            if (fromItemReason != null) {
                return fromItemReason;
            }
            if (plainSelect.getJoins() != null) {
                for (Join join : plainSelect.getJoins()) {
                    String joinReason = unsafeFromItemReason(join.getRightItem());
                    if (joinReason != null) {
                        return joinReason;
                    }
                }
            }
        }
        if (select instanceof ParenthesedSelect parenthesedSelect && parenthesedSelect.getSelect() != null) {
            String nestedReason = unsafeSelectReason(parenthesedSelect.getSelect());
            if (nestedReason != null) {
                return nestedReason;
            }
        }
        if (select instanceof SetOperationList setOperationList && setOperationList.getSelects() != null) {
            for (Select nestedSelect : setOperationList.getSelects()) {
                String nestedReason = unsafeSelectReason(nestedSelect);
                if (nestedReason != null) {
                    return nestedReason;
                }
            }
        }
        if (select.getWithItemsList() != null) {
            for (Object withItem : select.getWithItemsList()) {
                if (withItem instanceof ParenthesedSelect parenthesedSelect && parenthesedSelect.getSelect() != null) {
                    String nestedReason = unsafeSelectReason(parenthesedSelect.getSelect());
                    if (nestedReason != null) {
                        return nestedReason;
                    }
                }
            }
        }
        return null;
    }

    private String unsafeFromItemReason(FromItem fromItem) {
        if (fromItem instanceof ParenthesedSelect parenthesedSelect && parenthesedSelect.getSelect() != null) {
            return unsafeSelectReason(parenthesedSelect.getSelect());
        }
        return null;
    }

    private boolean exceedsPreviewLimit(net.sf.jsqlparser.expression.Expression limit) {
        return !(limit instanceof LongValue longValue) || longValue.getValue() > MAX_PREVIEW_LIMIT;
    }

    private List<String> policyReasons(
            Statement statement,
            QueryIntent intent,
            List<String> referencedTables,
            List<TablePolicy> policies) {
        List<String> reasons = new ArrayList<>();
        for (String table : referencedTables) {
            TablePolicy policy = policies.stream()
                    .filter(candidate -> candidate.qualifiedTable().equalsIgnoreCase(table))
                    .findFirst()
                    .orElse(null);
            if (policy == null) {
                reasons.add("Table is not authorized: " + table);
                continue;
            }
            if (!policy.allows(intent)) {
                reasons.add("Table is not authorized for " + intent + ": " + table);
                continue;
            }
            if (policy.requiresPartitionPredicate()) {
                if (hasProtectedSelfJoin(statement, table)) {
                    reasons.add("Protected table self-joins are not allowed: " + table);
                    continue;
                }
                policy.partitionKeys().stream()
                        .filter(key -> !hasPartitionPredicate(statement, table, key))
                        .forEach(key -> reasons.add(
                                "Table " + table + " requires a predicate on partition key " + key));
            }
        }
        return reasons;
    }

    private boolean hasProtectedSelfJoin(Statement statement, String table) {
        if (!(statement instanceof PlainSelect plainSelect)) {
            return false;
        }
        return sourceTables(plainSelect).stream()
                .filter(source -> source.getFullyQualifiedName().equalsIgnoreCase(table))
                .limit(2)
                .count() == 2;
    }

    private boolean hasPartitionPredicate(Statement statement, String table, String partitionKey) {
        if (!(statement instanceof Select select) || select.getPlainSelect() == null
                || select.getPlainSelect().getWhere() == null) {
            return false;
        }
        List<Table> sourceTables = sourceTables(select.getPlainSelect());
        Table protectedTable = sourceTables.stream()
                .filter(source -> source.getFullyQualifiedName().equalsIgnoreCase(table))
                .findFirst()
                .orElse(null);
        if (protectedTable == null) {
            return false;
        }
        Set<String> matchingQualifiers = new HashSet<>();
        matchingQualifiers.add(protectedTable.getFullyQualifiedName().toLowerCase(Locale.ROOT));
        matchingQualifiers.add(protectedTable.getName().toLowerCase(Locale.ROOT));
        if (protectedTable.getAlias() != null) {
            matchingQualifiers.add(protectedTable.getAlias().getName().toLowerCase(Locale.ROOT));
        }
        return restrictsPartition(
                select.getPlainSelect().getWhere(), partitionKey, matchingQualifiers, sourceTables.size() == 1);
    }

    private boolean restrictsPartition(
            Expression expression,
            String partitionKey,
            Set<String> matchingQualifiers,
            boolean unqualifiedAllowed) {
        if (expression instanceof Parenthesis parenthesis) {
            return restrictsPartition(
                    parenthesis.getExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed);
        }
        if (expression instanceof AndExpression and) {
            return restrictsPartition(and.getLeftExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed)
                    || restrictsPartition(and.getRightExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed);
        }
        if (expression instanceof OrExpression or) {
            return restrictsPartition(or.getLeftExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed)
                    && restrictsPartition(or.getRightExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed);
        }
        if (expression instanceof Between between && !between.isNot()) {
            return isProtectedColumn(between.getLeftExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed)
                    && isBoundValue(between.getBetweenExpressionStart())
                    && isBoundValue(between.getBetweenExpressionEnd());
        }
        if (expression instanceof InExpression in && !in.isNot()) {
            return isProtectedColumn(in.getLeftExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed)
                    && in.getRightExpression() instanceof ExpressionList<?> values
                    && !values.isEmpty()
                    && values.stream().allMatch(this::isBoundValue);
        }
        if (expression instanceof EqualsTo
                || expression instanceof GreaterThan
                || expression instanceof GreaterThanEquals
                || expression instanceof MinorThan
                || expression instanceof MinorThanEquals) {
            BinaryExpression comparison = (BinaryExpression) expression;
            return isProtectedColumn(
                            comparison.getLeftExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed)
                    && isBoundValue(comparison.getRightExpression())
                    || isProtectedColumn(
                            comparison.getRightExpression(), partitionKey, matchingQualifiers, unqualifiedAllowed)
                    && isBoundValue(comparison.getLeftExpression());
        }
        return false;
    }

    private boolean isProtectedColumn(
            Expression expression,
            String partitionKey,
            Set<String> matchingQualifiers,
            boolean unqualifiedAllowed) {
        if (!(expression instanceof Column column) || !column.getColumnName().equalsIgnoreCase(partitionKey)) {
            return false;
        }
        if (column.getTable() == null || column.getTable().getName() == null) {
            return unqualifiedAllowed;
        }
        return matchingQualifiers.contains(column.getTable().getFullyQualifiedName().toLowerCase(Locale.ROOT));
    }

    private boolean isBoundValue(Expression expression) {
        if (expression instanceof SignedExpression signed) {
            return isBoundValue(signed.getExpression());
        }
        return expression instanceof StringValue
                || expression instanceof LongValue
                || expression instanceof DoubleValue
                || expression instanceof DateValue
                || expression instanceof TimeValue
                || expression instanceof TimestampValue
                || expression instanceof HexValue
                || expression instanceof JdbcParameter
                || expression instanceof JdbcNamedParameter;
    }

    private List<Table> sourceTables(PlainSelect plainSelect) {
        List<Table> tables = new ArrayList<>();
        addTable(plainSelect.getFromItem(), tables);
        if (plainSelect.getJoins() != null) {
            for (Join join : plainSelect.getJoins()) {
                addTable(join.getRightItem(), tables);
            }
        }
        return tables;
    }

    private void addTable(FromItem fromItem, List<Table> tables) {
        if (fromItem instanceof Table table) {
            tables.add(table);
        }
    }

    private SqlAnalysis rejected(List<String> reasons, List<String> referencedTables) {
        return new SqlAnalysis(false, reasons, referencedTables, null);
    }
}
