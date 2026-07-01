import math
import pandas as pd

from exception.exception_handler import handle_exceptions


def get_opening_range_breakout_context(
    df: pd.DataFrame,
    timeframe_minutes: int = 15,
    opening_range_minutes: int = 30,
    signal_window_minutes: int = 30,
):
    context = {
        "orb_opening_high": None,
        "orb_opening_low": None,
        "orb_range_size": None,
        "orb_range_pct": None,
        "orb_breakout_distance_pct": None,
        "orb_signal_minutes_from_range_end": None,
        "orb_window_valid": False,
        "orb_breakout_strength": None,
        "orb_direction": None,
    }

    if df is None or df.empty:
        return context

    if timeframe_minutes <= 0 or opening_range_minutes <= 0 or signal_window_minutes <= 0:
        return context

    if "date" in df.columns:
        dates = pd.to_datetime(df["date"])
    elif isinstance(df.index, pd.DatetimeIndex):
        dates = pd.Series(df.index, index=df.index)
    else:
        return context

    df_sorted = df.copy()
    df_sorted["date"] = dates
    df_sorted = df_sorted.sort_values("date").reset_index(drop=True)

    latest_session_date = df_sorted["date"].iloc[-1].date()
    session_df = df_sorted[df_sorted["date"].dt.date == latest_session_date].copy()

    range_candles = max(1, math.ceil(opening_range_minutes / timeframe_minutes))
    if len(session_df) <= range_candles:
        return context

    opening_range_df = session_df.iloc[:range_candles]
    current_candle = session_df.iloc[-1]
    opening_start = opening_range_df["date"].iloc[0]
    opening_range_end = opening_start + pd.Timedelta(minutes=opening_range_minutes)
    signal_window_end = opening_range_end + pd.Timedelta(minutes=signal_window_minutes)
    current_close_time = current_candle["date"]

    opening_high = opening_range_df["high"].max()
    opening_low = opening_range_df["low"].min()
    opening_range_size = opening_high - opening_low
    close_price = current_candle["close"]

    signal_minutes_from_range_end = max(
        0,
        int((current_close_time - opening_range_end).total_seconds() // 60)
    )
    # Candle timestamps are start-of-candle (Kite convention): keep the lower
    # bound inclusive so the first post-range candle is eligible, and the upper
    # bound exclusive so the window spans exactly signal_window_minutes.
    window_valid = opening_range_end <= current_close_time < signal_window_end

    direction = None
    breakout_distance_pct = None
    breakout_strength = None

    if close_price > opening_high and opening_high > 0:
        direction = "UP"
        breakout_distance_pct = ((close_price - opening_high) / opening_high) * 100
        breakout_strength = (close_price - opening_high) / opening_range_size if opening_range_size > 0 else None
    elif close_price < opening_low and opening_low > 0:
        direction = "DOWN"
        breakout_distance_pct = ((opening_low - close_price) / opening_low) * 100
        breakout_strength = (opening_low - close_price) / opening_range_size if opening_range_size > 0 else None

    context.update({
        "orb_opening_high": round(opening_high, 3),
        "orb_opening_low": round(opening_low, 3),
        "orb_range_size": round(opening_range_size, 3),
        "orb_range_pct": round((opening_range_size / close_price) * 100, 3) if close_price else None,
        "orb_breakout_distance_pct": round(breakout_distance_pct, 3) if breakout_distance_pct is not None else None,
        "orb_signal_minutes_from_range_end": signal_minutes_from_range_end,
        "orb_window_valid": window_valid,
        "orb_breakout_strength": round(breakout_strength, 3) if breakout_strength is not None else None,
        "orb_direction": direction,
    })

    return context


@handle_exceptions
def opening_range_breakout_signal(
    df: pd.DataFrame,
    timeframe_minutes: int = 15,
    opening_range_minutes: int = 30,
    signal_window_minutes: int = 30,
    min_breakout_strength: float = 0.0,
):
    context = get_opening_range_breakout_context(
        df,
        timeframe_minutes=timeframe_minutes,
        opening_range_minutes=opening_range_minutes,
        signal_window_minutes=signal_window_minutes,
    )

    if not context["orb_window_valid"]:
        return None

    # Reject marginal breakouts that only tick past the level. breakout_strength
    # is the distance beyond the level normalized by the opening-range size, so
    # this gate is volatility-relative rather than a flat price threshold.
    if min_breakout_strength > 0:
        strength = context["orb_breakout_strength"]
        if strength is None or strength < min_breakout_strength:
            return None

    if "date" in df.columns:
        df_sorted = df.copy()
        df_sorted["date"] = pd.to_datetime(df["date"])
        df_sorted = df_sorted.sort_values("date").reset_index(drop=True)
    else:
        df_sorted = df.sort_index().reset_index(drop=True)

    latest_session_date = pd.to_datetime(df_sorted["date"]).iloc[-1].date()
    session_df = df_sorted[pd.to_datetime(df_sorted["date"]).dt.date == latest_session_date].copy()
    range_candles = max(1, math.ceil(opening_range_minutes / timeframe_minutes))
    current_candle = session_df.iloc[-1]
    reference_df = session_df.iloc[max(range_candles, len(session_df) - 6):-1]
    if reference_df.empty:
        reference_df = session_df.iloc[:range_candles]

    avg_range = (reference_df["high"] - reference_df["low"]).mean()
    current_range = current_candle["high"] - current_candle["low"]

    if avg_range <= 0 or current_range <= 0:
        return None

    breakout_up = context["orb_direction"] == "UP"
    breakout_down = context["orb_direction"] == "DOWN"
    expansion = current_range > (1.1 * avg_range)

    close_position = (current_candle["close"] - current_candle["low"]) / current_range
    strong_close_up = close_position > 0.6
    strong_close_down = close_position < 0.4

    if breakout_up and expansion and strong_close_up:
        return "CE"

    if breakout_down and expansion and strong_close_down:
        return "PE"

    return None
