package com.company.paimon.gateway.sql;

import com.company.paimon.gateway.policy.TablePolicy;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.ExpressionVisitorAdapter;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.Statements;
import net.sf.jsqlparser.statement.DescribeStatement;
import net.sf.jsqlparser.statement.ShowStatement;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.util.TablesNamesFinder;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

public final class SqlAnalyzer {

    private static final String MULTIPLE_STATEMENTS = "Multiple SQL statements are not allowed";
    private static final String UNSUPPORTED_STATEMENT = "Only SELECT, SHOW, and DESCRIBE statements are allowed";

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

    private List<String> policyReasons(
            Statement statement,
            QueryIntent intent,
            List<String> referencedTables,
            List<TablePolicy> policies) {
        List<String> reasons = new ArrayList<>();
        Set<String> predicateColumns = predicateColumns(statement);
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
                policy.partitionKeys().stream()
                        .filter(key -> !predicateColumns.contains(key.toLowerCase(Locale.ROOT)))
                        .forEach(key -> reasons.add(
                                "Table " + table + " requires a predicate on partition key " + key));
            }
        }
        return reasons;
    }

    private Set<String> predicateColumns(Statement statement) {
        if (!(statement instanceof Select select) || select.getPlainSelect() == null
                || select.getPlainSelect().getWhere() == null) {
            return Set.of();
        }
        Set<String> columns = new HashSet<>();
        select.getPlainSelect().getWhere().accept(new ExpressionVisitorAdapter() {
            @Override
            public void visit(Column column) {
                columns.add(column.getColumnName().toLowerCase(Locale.ROOT));
            }
        });
        return columns;
    }

    private SqlAnalysis rejected(List<String> reasons, List<String> referencedTables) {
        return new SqlAnalysis(false, reasons, referencedTables, null);
    }
}
