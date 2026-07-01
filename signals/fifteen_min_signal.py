import uuid
from datetime import datetime, timedelta

import pandas as pd

from core.config_loader import Config
from data.historic_data import get_minutes_data
from data.zerodha_client import ZerodhaClient
from indicators.bollinger_compression_detector import BollingerCompressionDetector
from indicators.breakout import breakout_signal
from indicators.breakout import liquidity_sweep_breakout
from indicators.ema_pullback import ema_pullback_signal, get_ema_pullback_context
from indicators.indicator_metrics_calculator import calculate_price_change_pct, calculate_oi_change_pct, calculate_volume_spike_ratio, classify_oi_structure, identify_oi_trend, calculate_atr, calculate_atr_percentage_from_value, calculate_atr_series, is_atr_expanding_3_candles, is_atr_expanding_2_candles, extract_vwap_context, detect_compression
from indicators.indicator_metrics_calculator import calculate_rsi_wilder
from indicators.opening_range_breakout import opening_range_breakout_signal, get_opening_range_breakout_context


FEATURE_VERSION = 2


def _build_signal_id(row: pd.Series, strategy_name: str, signal: str, candle_close_time) -> str:
    symbol = row.get("symbol", "UNKNOWN")
    instrument_token = row.get("instrument_token", "")
    candle_ts = pd.Timestamp(candle_close_time)
    signal_key = f"{symbol}|{instrument_token}|{strategy_name}|{signal}|{candle_ts.isoformat()}"
    return str(uuid.uuid5(uuid.NAMESPACE_URL, signal_key))


def _safe_ratio(numerator, denominator, multiplier=1.0):
    if numerator is None or pd.isna(numerator):
        return None
    if denominator in (None, 0) or pd.isna(denominator):
        return None
    return (numerator / denominator) * multiplier


def _calculate_price_action_features(df_closed: pd.DataFrame, config: Config):
    current = df_closed.iloc[-1]
    previous = df_closed.iloc[-2] if len(df_closed) >= 2 else None

    open_price = current["open"]
    high_price = current["high"]
    low_price = current["low"]
    close_price = current["close"]

    candle_range = high_price - low_price
    body_size = close_price - open_price
    upper_wick = high_price - max(open_price, close_price)
    lower_wick = min(open_price, close_price) - low_price

    lookback = config.get_lookback_candles()
    recent_window = df_closed.iloc[max(0, len(df_closed) - lookback - 1):-1]
    if recent_window.empty:
        recent_window = df_closed.iloc[:-1]

    recent_high = recent_window["high"].max() if not recent_window.empty else None
    recent_low = recent_window["low"].min() if not recent_window.empty else None

    session_close_time = pd.Timestamp(current["date"])
    market_open_time = session_close_time.normalize() + pd.Timedelta(hours=9, minutes=15)
    market_close_time = session_close_time.normalize() + pd.Timedelta(hours=15, minutes=30)

    two_candle_reference = df_closed.iloc[-3]["close"] if len(df_closed) >= 3 else None
    three_candle_reference = df_closed.iloc[-4]["close"] if len(df_closed) >= 4 else None

    return {
        "open_price": open_price,
        "high_price": high_price,
        "low_price": low_price,
        "body_size": body_size,
        "body_pct": _safe_ratio(body_size, close_price, 100),
        "upper_wick": upper_wick,
        "lower_wick": lower_wick,
        "close_location_in_range": _safe_ratio(close_price - low_price, candle_range),
        "is_bullish_candle": close_price >= open_price,
        "prev_high": previous["high"] if previous is not None else None,
        "prev_low": previous["low"] if previous is not None else None,
        "prev_close": previous["close"] if previous is not None else None,
        "prev_range": (previous["high"] - previous["low"]) if previous is not None else None,
        "two_candle_momentum_pct": _safe_ratio(close_price - two_candle_reference, two_candle_reference, 100) if two_candle_reference else None,
        "three_candle_momentum_pct": _safe_ratio(close_price - three_candle_reference, three_candle_reference, 100) if three_candle_reference else None,
        "distance_from_recent_high_pct": _safe_ratio(close_price - recent_high, recent_high, 100) if recent_high else None,
        "distance_from_recent_low_pct": _safe_ratio(close_price - recent_low, recent_low, 100) if recent_low else None,
        "lookback_range_pct": _safe_ratio((recent_high - recent_low) if recent_high is not None and recent_low is not None else None, close_price, 100),
        "minutes_from_open": int((session_close_time - market_open_time).total_seconds() // 60),
        "minutes_to_close": int((market_close_time - session_close_time).total_seconds() // 60),
        "entry_hour": session_close_time.hour,
        "entry_minute_bucket": session_close_time.minute,
        "day_of_week": session_close_time.dayofweek,
    }


def _calculate_vwap_derived_features(df_closed: pd.DataFrame, latest_vwap: float):
    if latest_vwap in (None, 0) or pd.isna(latest_vwap):
        return {
            "distance_from_vwap_pct": None,
            "bars_above_vwap": None,
            "bars_below_vwap": None,
        }

    closes = df_closed["close"]
    bars_above = int((closes > latest_vwap).sum())
    bars_below = int((closes < latest_vwap).sum())

    return {
        "distance_from_vwap_pct": _safe_ratio(closes.iloc[-1] - latest_vwap, latest_vwap, 100),
        "bars_above_vwap": bars_above,
        "bars_below_vwap": bars_below,
    }


def _calculate_ema_derived_features(close_price: float, ema_context: dict):
    ema_fast = ema_context.get("ema_fast")
    ema_slow = ema_context.get("ema_slow")

    return {
        "price_vs_ema_fast_pct": _safe_ratio(close_price - ema_fast, ema_fast, 100) if ema_fast not in (None, 0) else None,
        "price_vs_ema_slow_pct": _safe_ratio(close_price - ema_slow, ema_slow, 100) if ema_slow not in (None, 0) else None,
    }

def _generate_strategy_signals(df_closed: pd.DataFrame, config: Config):
    strategy_signals = []

    for strategy_name in config.get_enabled_strategies():
        signal = None

        if strategy_name == "breakout":
            signal = breakout_signal(df_closed, config.get_lookback_candles())
        elif strategy_name == "opening_range_breakout":
            signal = opening_range_breakout_signal(
                df_closed,
                timeframe_minutes=config.get_timeframe_minutes(),
                opening_range_minutes=config.get_opening_range_minutes(),
                signal_window_minutes=config.get_opening_range_signal_minutes(),
                min_breakout_strength=config.get_orb_min_breakout_strength()
            )
        elif strategy_name == "ema_pullback_trend":
            atr_value = calculate_atr(df_closed)
            atr_percentage = calculate_atr_percentage_from_value(
                atr_value, df_closed.iloc[-1]["close"]
            )
            signal = ema_pullback_signal(
                df_closed,
                fast_period=config.get_ema_fast_period(),
                slow_period=config.get_ema_slow_period(),
                max_distance_pct=config.get_ema_pullback_max_distance_pct(),
                atr_percentage=atr_percentage,
                atr_multiplier=config.get_ema_pullback_atr_multiplier()
            )

        if signal is not None:
            strategy_signals.append((strategy_name, signal))

    return strategy_signals


def _build_signal_row(
    row: pd.Series,
    df_closed: pd.DataFrame,
    signal: str,
    strategy_name: str,
    config: Config
):
    signal_row = row.copy()
    candle_close_time = pd.Timestamp(df_closed.iloc[-1]["date"])
    signal_row["signal_id"] = _build_signal_id(row, strategy_name, signal, candle_close_time)
    signal_row["candle_close_time"] = candle_close_time
    signal_row["feature_version"] = FEATURE_VERSION
    signal_row["signal"] = signal
    signal_row["strategy"] = strategy_name
    signal_row["close"] = df_closed.iloc[-1]["close"]
    price_action_features = _calculate_price_action_features(df_closed, config)
    for key, value in price_action_features.items():
        signal_row[key] = value
    signal_row["volume_spike_ratio"] = calculate_volume_spike_ratio(df_closed)
    signal_row["price_change_pct"] = calculate_price_change_pct(df_closed)
    signal_row["oi_change_pct"] = calculate_oi_change_pct(df_closed)
    signal_row["oi_structure"] = classify_oi_structure(signal_row["price_change_pct"], signal_row["oi_change_pct"], 0.5)
    signal_row["oi_trend"] = identify_oi_trend(df_closed)
    signal_row["current_atr"] = calculate_atr(df_closed)
    atr_series = calculate_atr_series(df_closed)
    signal_row["atr_percentage"] = calculate_atr_percentage_from_value(signal_row["current_atr"], signal_row["close"])
    signal_row["candle_range"] = df_closed.iloc[-1]["high"] - df_closed.iloc[-1]["low"]
    signal_row["range_ratio"] = signal_row["candle_range"] / signal_row["close"]
    signal_row["atr_expanding_3_candles"] = is_atr_expanding_3_candles(atr_series)
    signal_row["atr_expanding_2_candles"] = is_atr_expanding_2_candles(atr_series)
    vwap_context = extract_vwap_context(df_closed)
    signal_row["vwap"] = vwap_context["vwap"]
    signal_row["is_vwap_slope_rising"] = vwap_context["is_vwap_slope_rising"]
    signal_row["above_vwap_duration_min"] = vwap_context["above_vwap_duration_min"]
    for key, value in _calculate_vwap_derived_features(df_closed, signal_row["vwap"]).items():
        signal_row[key] = value
    signal_row["is_compression"] = detect_compression(df_closed, atr_series, config.get_compression_window())
    signal_row["is_liquidity_sweep_breakout"] = liquidity_sweep_breakout(df_closed, config.get_lookback_candles(), direction=signal)
    signal_row["is_bollinger_compression"] = BollingerCompressionDetector().latest_signal(df_closed)

    ema_context = get_ema_pullback_context(
        df_closed,
        fast_period=config.get_ema_fast_period(),
        slow_period=config.get_ema_slow_period()
    )
    for key, value in ema_context.items():
        signal_row[key] = value
    for key, value in _calculate_ema_derived_features(signal_row["close"], ema_context).items():
        signal_row[key] = value

    orb_context = get_opening_range_breakout_context(
        df_closed,
        timeframe_minutes=config.get_timeframe_minutes(),
        opening_range_minutes=config.get_opening_range_minutes(),
        signal_window_minutes=config.get_opening_range_signal_minutes()
    )
    for key, value in orb_context.items():
        signal_row[key] = value

    return signal_row

def get_fifteen_min_signals(futures_master: pd.DataFrame):
    config = Config()
    kite = ZerodhaClient(config).get_kite()
    signals = []
    for _, row in futures_master.iterrows():
        try:
            symbol = row.get("symbol", "UNKNOWN")
            instrument_token = row["instrument_token"]
            to_date = datetime.now()
            from_date = to_date - timedelta(days=15)
            df = get_minutes_data(kite, instrument_token, from_date, to_date, config.get_timeframe_minutes(), oi=True)
            
            if df is None or len(df) < 2:
                continue
                
            df_closed = df.iloc[:-1].copy()
            for strategy_name, signal in _generate_strategy_signals(df_closed, config):
                signals.append(
                    _build_signal_row(row, df_closed, signal, strategy_name, config)
                )
        except Exception as e:
            symbol = row.get("symbol", "UNKNOWN")
            print(f"⚠️ Error processing {symbol} during signal generation: {e}")
            continue

    return signals
