package com.trading.engine.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.time.LocalDateTime;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
@ToString
@JsonIgnoreProperties(ignoreUnknown = true)
public class Position {

    public static final String TREND = "TREND";

    private String strategy;            // 진입 전략 (TREND 또는 null=기존 뉴스 전략)
    private double buyFeeUsd;           // 매수 시 낸 수수료 (USD)
    private String ticker;              // 종목 티커 (예: NVDA, AAPL)
    private String stockName;           // 종목명
    private String exchange;            // 거래소 (NASD, NYSE)
    private int quantity;               // 보유 수량
    private double buyPrice;            // 평균 매수 단가 (USD)
    private double currentPrice;        // 현재 시장 가격 (USD)
    private double takeProfitPrice;     // 목표 익절가 (USD)
    private double stopLossPrice;       // 손절가 (USD)
    private String buyReason;           // AI 매수 근거
    private LocalDateTime buyTime;      // 매수 시각

    @Builder.Default
    private int entryCompositeScore = 75;       // 매수 당시 종합 점수 (뉴스 + 퀀트 스코어)

    @Builder.Default
    private double highestPrice = 0.0;          // 매수 이후 도달한 최고 시장가 (고점 추적용)

    @Builder.Default
    private boolean trailingStopActive = false; // 트레일링 스탑 발동 여부 (+2.5% 이상 도달 시 자동 활성화)

    @Builder.Default
    private double trailingStopPrice = 0.0;     // 고점 대비 -3.0% 트레일링 익절선 (USD)

    @JsonIgnore
    public boolean isTrend() {
        return TREND.equals(strategy);
    }

    /**
     * 현재 수익률 (%) 계산
     */
    public double getProfitRate() {
        if (buyPrice <= 0) return 0.0;
        return ((currentPrice - buyPrice) / buyPrice) * 100.0;
    }

    /**
     * 현재 평가 손익금 (USD) 계산
     */
    public double getUnrealizedPnl() {
        return (currentPrice - buyPrice) * quantity;
    }
}
