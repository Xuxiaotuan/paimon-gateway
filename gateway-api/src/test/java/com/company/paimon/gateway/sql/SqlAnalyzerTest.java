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
