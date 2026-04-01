from indicators.breakout import breakout_signal
from indicators.breakout import liquidity_sweep_breakout
from indicators.ema_pullback import ema_pullback_signal, get_ema_pullback_context
from indicators.opening_range_breakout import opening_range_breakout_signal, get_opening_range_breakout_context
import pandas as pd
from datetime import datetime, timedelta
from data.historic_data import get_minutes_data
from data.zerodha_client import ZerodhaClient
from core.config_loader import Config
from indicators.bollinger_compression_detector import BollingerCompressionDetector
from indicators.indicator_metrics_calculator import calculate_price_change_pct, calculate_oi_change_pct, calculate_volume_spike_ratio, classify_oi_structure, identify_oi_trend, calculate_atr, calculate_atr_percentage_from_value, calculate_atr_series, is_atr_expanding_3_candles, is_atr_expanding_2_candles, extract_vwap_context, detect_compression     
from indicators.indicator_metrics_calculator import calculate_rsi_wilder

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
                signal_window_minutes=config.get_opening_range_signal_minutes()
            )
        elif strategy_name == "ema_pullback_trend":
            signal = ema_pullback_signal(
                df_closed,
                fast_period=config.get_ema_fast_period(),
                slow_period=config.get_ema_slow_period(),
                max_distance_pct=config.get_ema_pullback_max_distance_pct()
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
    signal_row["signal"] = signal
    signal_row["strategy"] = strategy_name
    signal_row["close"] = df_closed.iloc[-1]["close"]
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
    signal_row["is_compression"] = detect_compression(df_closed, atr_series, config.get_compression_window())
    signal_row["is_liquidity_sweep_breakout"] = liquidity_sweep_breakout(df_closed, config.get_lookback_candles())
    signal_row["is_bollinger_compression"] = BollingerCompressionDetector().latest_signal(df_closed)

    ema_context = get_ema_pullback_context(
        df_closed,
        fast_period=config.get_ema_fast_period(),
        slow_period=config.get_ema_slow_period()
    )
    for key, value in ema_context.items():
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
