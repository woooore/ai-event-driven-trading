"""
추세 분산 전략 (LLM 호출 없음, API 비용 0원)

- 매수: 종가 > 50일선 > 150일선 인 종목 중 최근 63거래일 수익률 상위, 최대 8종목 균등 분산
- 매도: 종가가 100일선 아래로 마감하면 매도 (매수가 대비 -10% 손절은 Core Engine이 실시간 감시)
- 시장 필터: 유니버스 평균 지수가 50일선 아래면 신규 매수 중단
- 판단에는 "마감이 끝난 일봉"만 사용한다 (장중 미완성 봉 제외).

이 모듈은 순수 계산만 담당한다. 시세 수집과 주문 발행은 analyzer.py에 있다.
"""
from typing import Dict, List, Optional, Set

import pandas as pd

MAX_POSITIONS = 8
STOP_LOSS_RATIO = 0.10
MIN_HISTORY = 150
STRATEGY_NAME = "TREND"

# 엔진이 다른 종목 시세로 대체하거나(SPCX) 야후 티커 표기가 달라 가격 감시가 불가능한 종목은 제외
EXCLUDED_TICKERS: Set[str] = {"SPCX", "HXSCL"}


def is_tradable(ticker: str) -> bool:
    return ticker not in EXCLUDED_TICKERS and "." not in ticker


def market_is_healthy(closes: pd.DataFrame) -> bool:
    index = (1.0 + closes.pct_change(fill_method=None).mean(axis=1).fillna(0.0)).cumprod()
    if len(index) < 50:
        return False
    return bool(index.iloc[-1] > index.iloc[-50:].mean())


def plan_orders(
    closes: pd.DataFrame,
    live_prices: Dict[str, float],
    held: Dict[str, str],
    equity_usd: float,
    blocked: Optional[Set[str]] = None,
) -> dict:
    """
    closes: 마감된 일봉 종가 (행=날짜, 열=티커)
    held: 보유 티커 -> 전략명. 다른 전략의 보유 종목은 자리만 차지하고 매도 대상은 아니다.
    blocked: 최근 매도해서 오늘 다시 사지 않을 종목
    """
    blocked = blocked or set()
    closes = closes.ffill()

    sells: List[str] = []
    for ticker, strategy in held.items():
        if strategy != STRATEGY_NAME or ticker not in closes or ticker not in live_prices:
            continue
        series = closes[ticker].dropna()
        if len(series) >= 100 and series.iloc[-1] < series.iloc[-100:].mean():
            sells.append(ticker)

    healthy = market_is_healthy(closes)
    ranked = []
    for ticker in closes.columns:
        series = closes[ticker].dropna()
        if len(series) < MIN_HISTORY or not is_tradable(ticker):
            continue
        last = float(series.iloc[-1])
        ma50 = float(series.iloc[-50:].mean())
        ma150 = float(series.iloc[-150:].mean())
        if last > ma50 > ma150:
            ranked.append((last / float(series.iloc[-64]) - 1.0, ticker))
    ranked.sort(reverse=True)

    buys = []
    if healthy:
        free_slots = MAX_POSITIONS - (len(held) - len(sells))
        budget = equity_usd / MAX_POSITIONS
        for momentum, ticker in ranked:
            if len(buys) >= free_slots:
                break
            price = live_prices.get(ticker, 0.0)
            if ticker in held or ticker in blocked or price <= 0 or price > budget:
                continue
            buys.append({"ticker": ticker, "momentum_pct": round(momentum * 100.0, 1)})

    return {"healthy": healthy, "sells": sells, "buys": buys}
