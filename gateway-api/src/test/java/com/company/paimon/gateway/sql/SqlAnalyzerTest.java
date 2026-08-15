package com.company.paimon.gateway.sql;

import com.company.paimon.gateway.policy.TablePolicy;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SqlAnalyzerTest {

    private final SqlAnalyzer analyzer = new SqlAnalyzer();

    @Test
    void rejectsMultiStatementSql() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT * FROM catalog.sales.orders; DELETE FROM catalog.sales.orders",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("Multiple SQL statements are not allowed");
    }

    @Test
    void rejectsDeleteStatement() {
        SqlAnalysis analysis = analyzer.analyze(
                "DELETE FROM catalog.sales.orders",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("Only SELECT, SHOW, and DESCRIBE statements are allowed");
    }

    @Test
    void previewWithoutLimitGetsLimit100() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isTrue();
        assertThat(analysis.rewrittenSql()).isEqualTo("SELECT id FROM catalog.sales.orders LIMIT 100");
        assertThat(analysis.referencedTables()).containsExactly("catalog.sales.orders");
    }

    @Test
    void previewAllowsLimit1000() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders LIMIT 1000",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isTrue();
        assertThat(analysis.rewrittenSql()).isEqualTo("SELECT id FROM catalog.sales.orders LIMIT 1000");
    }

    @Test
    void previewRejectsLimit1001() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders LIMIT 1001",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("Preview limit exceeds maximum of 1000");
    }

    @Test
    void previewAllowsLimit1000WithOffset() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders LIMIT 1000 OFFSET 5",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isTrue();
        assertThat(analysis.rewrittenSql())
                .isEqualTo("SELECT id FROM catalog.sales.orders LIMIT 1000 OFFSET 5");
    }

    @Test
    void previewRejectsFetchFirst1001() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders FETCH FIRST 1001 ROWS ONLY",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("Preview limit exceeds maximum of 1000");
    }

    @Test
    void previewAllowsFetchFirst1000WithoutAddingLimit() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders FETCH FIRST 1000 ROWS ONLY",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isTrue();
        assertThat(analysis.rewrittenSql())
                .isEqualTo("SELECT id FROM catalog.sales.orders FETCH FIRST 1000 ROWS ONLY");
    }

    @Test
    void rejectsLargeTableWithoutRequiredPartitionPredicate() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders",
                QueryIntent.PREVIEW,
                List.of(new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt"))));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons())
                .contains("Table catalog.sales.orders requires a predicate on partition key dt");
        assertThat(analysis.rewrittenSql()).isNull();
    }

    @Test
    void rejectsJoinedTablePartitionPredicateForAnotherTableAlias() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT o.id FROM catalog.sales.orders o "
                        + "JOIN catalog.sales.audit a ON o.id = a.order_id WHERE a.dt = '2026-08-15'",
                QueryIntent.PREVIEW,
                List.of(
                        new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt")),
                        policy("catalog.sales.audit")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons())
                .contains("Table catalog.sales.orders requires a predicate on partition key dt");
    }

    @Test
    void rejectsUnqualifiedPartitionPredicateInJoinedQuery() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT o.id FROM catalog.sales.orders o "
                        + "JOIN catalog.sales.audit a ON o.id = a.order_id WHERE dt = '2026-08-15'",
                QueryIntent.PREVIEW,
                List.of(
                        new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt")),
                        policy("catalog.sales.audit")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons())
                .contains("Table catalog.sales.orders requires a predicate on partition key dt");
    }

    @Test
    void allowsProtectedTablePartitionPredicateForItsAlias() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT o.id FROM catalog.sales.orders o "
                        + "JOIN catalog.sales.audit a ON o.id = a.order_id WHERE o.dt = '2026-08-15'",
                QueryIntent.PREVIEW,
                List.of(
                        new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt")),
                        policy("catalog.sales.audit")));

        assertThat(analysis.allowed()).isTrue();
    }

    @Test
    void allowsProtectedTableAliasPredicateAlongsideAnotherTablePartitionPredicate() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT o.id FROM catalog.sales.orders o "
                        + "JOIN catalog.sales.audit a ON o.id = a.order_id "
                        + "WHERE o.dt = '2026-08-15' AND a.dt = '2026-08-15'",
                QueryIntent.PREVIEW,
                List.of(
                        new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt")),
                        policy("catalog.sales.audit")));

        assertThat(analysis.allowed()).isTrue();
    }

    @Test
    void rejectsSelectInto() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id INTO archive FROM catalog.sales.orders",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("SELECT INTO is not allowed");
    }

    @Test
    void rejectsSelectForUpdate() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders FOR UPDATE",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("SELECT locking clauses are not allowed");
    }

    @Test
    void userInputNeverBecomesAStoragePath() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT * FROM catalog.sales.orders",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(SqlAnalysis.class.getRecordComponents())
                .extracting(component -> component.getName())
                .doesNotContain("storagePath");
    }

    private TablePolicy policy(String table) {
        return new TablePolicy(table, true, true, false, List.of());
    }
}
