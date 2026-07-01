import pandas as pd

from exception.exception_handler import handle_exceptions


def _calculate_ema(series: pd.Series, period: int) -> pd.Series:
    return series.ewm(span=period, adjust=False).mean()


def get_ema_pullback_context(
    df: pd.DataFrame,
    fast_period: int = 20,
    slow_period: int = 50,
):
    context = {
        "ema_fast": None,
        "ema_slow": None,
        "ema_gap_pct": None,
        "ema_fast_slope_pct": None,
        "ema_slow_slope_pct": None,
        "ema_pullback_distance_pct": None,
        "ema_trend_direction": None,
        "ema_trend_aligned": False,
        "ema_pullback_valid": False,
        "ema_resumption_strength": None,
    }

    if df is None or len(df) < slow_period + 3:
        return context

    if fast_period <= 0 or slow_period <= 0 or fast_period >= slow_period:
        return context

    df_sorted = df.copy()
    if "date" in df_sorted.columns:
        df_sorted["date"] = pd.to_datetime(df_sorted["date"])
        df_sorted = df_sorted.sort_values("date").reset_index(drop=True)
    else:
        df_sorted = df_sorted.sort_index().reset_index(drop=True)

    df_sorted["ema_fast"] = _calculate_ema(df_sorted["close"], fast_period)
    df_sorted["ema_slow"] = _calculate_ema(df_sorted["close"], slow_period)

    prev_candle = df_sorted.iloc[-2]
    current_candle = df_sorted.iloc[-1]

    current_range = current_candle["high"] - current_candle["low"]
    if current_range <= 0:
        return context

    ema_fast = current_candle["ema_fast"]
    ema_slow = current_candle["ema_slow"]
    prev_ema_fast = prev_candle["ema_fast"]
    prev_ema_slow = prev_candle["ema_slow"]

    trend_up = (
        ema_fast > ema_slow
        and prev_ema_fast > prev_ema_slow
        and ema_fast > prev_ema_fast
    )
    trend_down = (
        ema_fast < ema_slow
        and prev_ema_fast < prev_ema_slow
        and ema_fast < prev_ema_fast
    )

    close_strength = (current_candle["close"] - current_candle["low"]) / current_range

    long_pullback_distance = abs(prev_candle["low"] - prev_candle["ema_fast"]) / prev_candle["ema_fast"] * 100
    short_pullback_distance = abs(prev_candle["high"] - prev_candle["ema_fast"]) / prev_candle["ema_fast"] * 100

    long_pullback_valid = (
        prev_candle["low"] <= prev_candle["ema_fast"]
        and prev_candle["close"] >= prev_candle["ema_slow"]
    )
    short_pullback_valid = (
        prev_candle["high"] >= prev_candle["ema_fast"]
        and prev_candle["close"] <= prev_candle["ema_slow"]
    )

    bullish_resumption = (
        current_candle["close"] > prev_candle["high"]
        and current_candle["close"] > current_candle["ema_fast"]
        and close_strength > 0.6
    )
    bearish_resumption = (
        current_candle["close"] < prev_candle["low"]
        and current_candle["close"] < current_candle["ema_fast"]
        and close_strength < 0.4
    )

    trend_direction = None
    pullback_distance_pct = None
    pullback_valid = False
    resumption_strength = None

    if trend_up:
        trend_direction = "UP"
        pullback_distance_pct = round(long_pullback_distance, 3)
        pullback_valid = long_pullback_valid
    elif trend_down:
        trend_direction = "DOWN"
        pullback_distance_pct = round(short_pullback_distance, 3)
        pullback_valid = short_pullback_valid

    trend_aligned = trend_up or trend_down
    if trend_up and bullish_resumption:
        resumption_strength = round(close_strength, 3)
    elif trend_down and bearish_resumption:
        resumption_strength = round(1 - close_strength, 3)

    context.update({
        "ema_fast": round(ema_fast, 3),
        "ema_slow": round(ema_slow, 3),
        "ema_gap_pct": round(((ema_fast - ema_slow) / ema_slow) * 100, 3) if ema_slow else None,
        "ema_fast_slope_pct": round(((ema_fast - prev_ema_fast) / prev_ema_fast) * 100, 3) if prev_ema_fast else None,
        "ema_slow_slope_pct": round(((ema_slow - prev_ema_slow) / prev_ema_slow) * 100, 3) if prev_ema_slow else None,
        "ema_pullback_distance_pct": pullback_distance_pct,
        "ema_trend_direction": trend_direction,
        "ema_trend_aligned": trend_aligned,
        "ema_pullback_valid": pullback_valid,
        "ema_resumption_strength": resumption_strength,
    })

    return context


def _resolve_pullback_distance_threshold(
    max_distance_pct: float,
    atr_percentage=None,
    atr_multiplier=None,
) -> float:
    """
    Resolve the max allowed pullback-depth threshold (in % of price).

    Prefers a volatility-adjusted threshold (atr_multiplier * atr_percentage) so the
    same gate scales across low- and high-volatility names. Falls back to the flat
    max_distance_pct when ATR inputs are unavailable.
    """
    if (
        atr_percentage is not None
        and atr_multiplier is not None
        and atr_percentage > 0
        and atr_multiplier > 0
    ):
        return atr_multiplier * atr_percentage
    return max_distance_pct


@handle_exceptions
def ema_pullback_signal(
    df: pd.DataFrame,
    fast_period: int = 20,
    slow_period: int = 50,
    max_distance_pct: float = 0.35,
    atr_percentage=None,
    atr_multiplier=None,
):
    if df is None or len(df) < slow_period + 3:
        return None

    if fast_period <= 0 or slow_period <= 0 or fast_period >= slow_period:
        return None

    context = get_ema_pullback_context(df, fast_period, slow_period)

    distance_threshold = _resolve_pullback_distance_threshold(
        max_distance_pct, atr_percentage, atr_multiplier
    )

    if (
        context["ema_trend_direction"] == "UP"
        and context["ema_pullback_valid"]
        and context["ema_pullback_distance_pct"] is not None
        and context["ema_pullback_distance_pct"] <= distance_threshold
        and context["ema_resumption_strength"] is not None
        and context["ema_resumption_strength"] > 0.6
    ):
        return "CE"

    if (
        context["ema_trend_direction"] == "DOWN"
        and context["ema_pullback_valid"]
        and context["ema_pullback_distance_pct"] is not None
        and context["ema_pullback_distance_pct"] <= distance_threshold
        and context["ema_resumption_strength"] is not None
        and context["ema_resumption_strength"] > 0.6
    ):
        return "PE"

    return None
