package com.company.paimon.gateway.sql;

import java.util.List;

public record SqlAnalysis(
        boolean allowed,
        List<String> rejectionReasons,
        List<String> referencedTables,
        String rewrittenSql) {

    public SqlAnalysis {
        rejectionReasons = List.copyOf(rejectionReasons);
        referencedTables = List.copyOf(referencedTables);
    }
}
