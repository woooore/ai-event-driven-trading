package com.trading.engine.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.trading.engine.dto.Position;
import com.trading.engine.dto.StockSignalDto;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;

class TrendPositionTests {

    private PortfolioManager portfolio;
    private KisOrderService orders;

    @BeforeEach
    void setUp() {
        portfolio = new PortfolioManager();
        ReflectionTestUtils.setField(portfolio, "initialCapitalKrw", 20_000_000.0);
        ReflectionTestUtils.setField(portfolio, "usdKrwRate", 1000.0);
        ReflectionTestUtils.setField(portfolio, "feeRate", 0.0025);
        ReflectionTestUtils.setField(portfolio, "initialCashUsd", 20_000.0);
        ReflectionTestUtils.setField(portfolio, "currentCashUsd", 20_000.0);
        orders = new KisOrderService(portfolio);
        ReflectionTestUtils.setField(orders, "simulationMode", true);
        ReflectionTestUtils.setField(orders, "maxPositionPct", 26.0);
    }

    private StockSignalDto trend(String action, double price) throws Exception {
        // 워커가 실제로 보내는 JSON 형식
        return new ObjectMapper().readValue(String.format(
                "{\"ticker\":\"AAPL\",\"action\":\"%s\",\"confidence\":1.0,\"order_price\":%s,\"stop_loss\":%s,"
                        + "\"take_profit\":0.0,\"news_impact_score\":50,\"quant_score\":null,"
                        + "\"position_size_pct\":12.5,\"strategy\":\"TREND\",\"reason\":\"t\"}",
                action, price, price * 0.9), StockSignalDto.class);
    }

    @Test
    void trendBuyUsesOneEighthOfEquityAndKeepsStop() throws Exception {
        orders.executeOverseasOrder(trend("BUY", 100.0));
        Position p = portfolio.getPosition("AAPL");
        assertTrue(p.isTrend());
        assertEquals(25, p.getQuantity());
        assertEquals(90.0, p.getStopLossPrice(), 1e-9);
    }

    @Test
    void feesAreChargedOnBothSidesAndBooksBalance() throws Exception {
        orders.executeOverseasOrder(trend("BUY", 100.0));
        assertEquals(20_000 - 2_500 - 6.25, portfolio.getCurrentCashUsd(), 1e-6);
        orders.executeOverseasOrder(trend("SELL", 100.0));
        // 같은 가격에 사고팔면 수수료 두 번만큼 손실
        assertEquals(-12.5, portfolio.getCumulativeRealizedPnlUsd(), 1e-6);
        assertEquals(-12.5, portfolio.getTradeLogs().get(0).getRealizedPnl(), 1e-6);
        assertEquals(20_000 + portfolio.getCumulativeRealizedPnlUsd(), portfolio.getCurrentCashUsd(), 1e-6);
    }

    @Test
    void strategySurvivesSaveAndRestore() throws Exception {
        ObjectMapper m = new ObjectMapper();
        Position p = Position.builder().ticker("AAPL").strategy(Position.TREND).buyFeeUsd(6.25).build();
        Position back = m.readValue(m.writeValueAsString(p), Position.class);
        assertTrue(back.isTrend());
        assertEquals(6.25, back.getBuyFeeUsd(), 1e-9);
    }
}
