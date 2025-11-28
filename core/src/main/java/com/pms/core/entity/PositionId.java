package com.pms.core.entity;

import java.io.Serializable;
import java.util.Objects;

import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
public class PositionId implements Serializable {
    private String portfolioId;
    private String symbol;

    // Must implement equals and hashCode for composite keys
    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        PositionId that = (PositionId) o;
        return Objects.equals(portfolioId, that.portfolioId) &&
                Objects.equals(symbol, that.symbol);
    }

    @Override
    public int hashCode() {
        return Objects.hash(portfolioId, symbol);
    }
}
