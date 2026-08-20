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
    void rejectsPartitionPredicateWithTautologicalOrBypass() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders WHERE dt = '2026-08-20' OR 1 = 1",
                QueryIntent.EXPORT,
                List.of(new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt"))));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons())
                .contains("Table catalog.sales.orders requires a predicate on partition key dt");
    }

    @Test
    void rejectsPartitionKeySelfComparison() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders WHERE dt = dt",
                QueryIntent.EXPORT,
                List.of(new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt"))));

        assertThat(analysis.allowed()).isFalse();
    }

    @Test
    void allowsConservativePartitionEqualityRangeAndInPredicates() {
        TablePolicy protectedTable = new TablePolicy(
                "catalog.sales.orders", true, true, true, List.of("dt"));

        assertThat(analyzer.analyze(
                "SELECT id FROM catalog.sales.orders WHERE dt = '2026-08-20'",
                QueryIntent.EXPORT, List.of(protectedTable)).allowed()).isTrue();
        assertThat(analyzer.analyze(
                "SELECT id FROM catalog.sales.orders WHERE dt >= '2026-08-01' AND dt < '2026-09-01'",
                QueryIntent.EXPORT, List.of(protectedTable)).allowed()).isTrue();
        assertThat(analyzer.analyze(
                "SELECT id FROM catalog.sales.orders WHERE dt IN ('2026-08-19', '2026-08-20')",
                QueryIntent.EXPORT, List.of(protectedTable)).allowed()).isTrue();
    }

    @Test
    void allowsQualifiedAliasPartitionRange() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT o.id FROM catalog.sales.orders o WHERE o.dt BETWEEN '2026-08-01' AND '2026-08-31'",
                QueryIntent.EXPORT,
                List.of(new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt"))));

        assertThat(analysis.allowed()).isTrue();
    }

    @Test
    void allowsOrOnlyWhenEveryBranchRestrictsTheQualifiedPartition() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT o.id FROM catalog.sales.orders o "
                        + "WHERE o.dt = '2026-08-19' OR o.dt IN ('2026-08-20', '2026-08-21')",
                QueryIntent.EXPORT,
                List.of(new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt"))));

        assertThat(analysis.allowed()).isTrue();
    }

    @Test
    void rejectsUnsupportedPartitionPredicateExpressionsFailClosed() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT id FROM catalog.sales.orders WHERE dt = CURRENT_DATE",
                QueryIntent.EXPORT,
                List.of(new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt"))));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons())
                .contains("Table catalog.sales.orders requires a predicate on partition key dt");
    }

    @Test
    void rejectsProtectedTableSelfJoinWhenOnlyOneAliasHasPartitionPredicate() {
        SqlAnalysis analysis = analyzer.analyze(
                "SELECT o1.id FROM catalog.sales.orders o1 "
                        + "JOIN catalog.sales.orders o2 ON o1.id = o2.parent_id "
                        + "WHERE o1.dt = '2026-08-15'",
                QueryIntent.PREVIEW,
                List.of(new TablePolicy("catalog.sales.orders", true, true, true, List.of("dt"))));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons())
                .contains("Protected table self-joins are not allowed: catalog.sales.orders");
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
    void rejectsCteSelectForUpdate() {
        SqlAnalysis analysis = analyzer.analyze(
                "WITH locked AS (SELECT id FROM catalog.sales.orders FOR UPDATE) SELECT id FROM locked",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("SELECT locking clauses are not allowed");
    }

    @Test
    void rejectsCteSelectInto() {
        SqlAnalysis analysis = analyzer.analyze(
                "WITH copied AS (SELECT id INTO archive FROM catalog.sales.orders) SELECT id FROM copied",
                QueryIntent.PREVIEW,
                List.of(policy("catalog.sales.orders")));

        assertThat(analysis.allowed()).isFalse();
        assertThat(analysis.rejectionReasons()).contains("SELECT INTO is not allowed");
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
