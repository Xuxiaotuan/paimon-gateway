package com.company.paimon.gateway.sql;

import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.select.Limit;
import net.sf.jsqlparser.statement.select.Select;

public final class PreviewSqlRewriter {

    private static final long DEFAULT_LIMIT = 100;

    public String addDefaultLimit(Statement statement) {
        if (statement instanceof Select select && select.getLimit() == null && select.getFetch() == null) {
            select.setLimit(new Limit().withRowCount(new LongValue(DEFAULT_LIMIT)));
        }
        return statement.toString();
    }
}
