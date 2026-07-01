from exception.exception_handler import handle_exceptions

@handle_exceptions
def breakout_signal(df, lookback=12):
    if len(df) < lookback + 5:
        return None

    recent_high = df["high"].iloc[-lookback-1:-1].max()
    recent_low = df["low"].iloc[-lookback-1:-1].min()

    current_close = df["close"].iloc[-1]
    current_high = df["high"].iloc[-1]
    current_low = df["low"].iloc[-1]

    # 1️⃣ Donchian breakout
    breakout_up = current_close > recent_high
    breakout_down = current_close < recent_low

    # 2️⃣ Range expansion filter
    current_range = current_high - current_low
    avg_range = (df["high"] - df["low"]).iloc[-6:-1].mean()

    expansion = current_range > (1.2 * avg_range)

    # 3️⃣ Close strength filter
    if current_range > 0:
        close_position = (current_close - current_low) / current_range
    else:
        close_position = 0

    strong_close_up = close_position > 0.6
    strong_close_down = close_position < 0.4

    if breakout_up and expansion and strong_close_up:
        return "CE"

    if breakout_down and expansion and strong_close_down:
        return "PE"

    return None

def liquidity_sweep_breakout(df, window=10, direction="CE"):
    """
    Detect a direction-aware liquidity sweep breakout.

    CE (bullish): the previous candle wicks above resistance but closes back
    below it (a failed breakout / stop-hunt above), and the current candle
    closes above resistance (reclaim).

    PE (bearish): the previous candle wicks below support but closes back above
    it (a failed breakdown / stop-hunt below), and the current candle closes
    below support (breakdown).

    direction=None evaluates the bullish case (kept for backward compatibility).
    """

    if len(df) < window + 2:
        return False

    prev_high = df["high"].iloc[-2]
    prev_low = df["low"].iloc[-2]
    prev_close = df["close"].iloc[-2]
    current_close = df["close"].iloc[-1]

    if direction == "PE":
        support = df["low"].iloc[-(window+2):-2].min()
        sweep = prev_low < support and prev_close > support
        breakdown = current_close < support
        return sweep and breakdown

    # Bullish (CE) or unspecified
    resistance = df["high"].iloc[-(window+2):-2].max()
    sweep = prev_high > resistance and prev_close < resistance
    breakout = current_close > resistance

    return sweep and breakout    