package com.pms.ingest.dto;

import lombok.Data;

@Data
public class TradeDto {
    public String xRef;
    public String portfolioId;
    public String symbol;
    public String side; // BUY/SELL
    public Long qty;
    public Double price;
}
