import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import trend_strategy as ts


def frame(**daily_growth):
    days = pd.bdate_range("2025-01-01", periods=200)
    return pd.DataFrame({k: 100 * np.cumprod(np.full(200, 1 + g)) for k, g in daily_growth.items()}, index=days)


def live(closes):
    return closes.iloc[-1].to_dict()


def test_buys_strongest_first_and_skips_downtrend():
    c = frame(FAST=0.003, SLOW=0.001, DOWN=-0.001)
    plan = ts.plan_orders(c, live(c), {}, 1e6)
    assert [b["ticker"] for b in plan["buys"]] == ["FAST", "SLOW"]


def test_no_buys_in_weak_market_but_still_sells():
    c = frame(UP=0.001, DOWN=-0.004)
    plan = ts.plan_orders(c, live(c), {"DOWN": "TREND"}, 1e6)
    assert not plan["healthy"] and plan["buys"] == [] and plan["sells"] == ["DOWN"]


def test_other_strategy_positions_use_slots_but_are_not_sold():
    c = frame(UP=0.003, DOWN=-0.001)
    held = {f"OLD{i}": "" for i in range(7)} | {"DOWN": ""}
    plan = ts.plan_orders(c, live(c), held, 1e6)
    assert plan["sells"] == [] and plan["buys"] == []


def test_skips_held_blocked_unaffordable_and_unmonitorable():
    c = frame(HELD=0.003, SOLD=0.003, PRICEY=0.003, OK=0.002, SPCX=0.004)
    prices = live(c) | {"PRICEY": 1e9}
    plan = ts.plan_orders(c, prices, {"HELD": "TREND"}, 1e6, {"SOLD"})
    assert [b["ticker"] for b in plan["buys"]] == ["OK"]


def test_never_exceeds_max_positions():
    c = frame(**{f"T{i}": 0.001 + i * 1e-4 for i in range(20)})
    plan = ts.plan_orders(c, live(c), {"T0": "TREND", "T1": "TREND"}, 1e6)
    assert len(plan["buys"]) == ts.MAX_POSITIONS - 2
