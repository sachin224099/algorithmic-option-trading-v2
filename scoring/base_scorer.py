from typing import Dict


class BaseScorer:

    def __init__(self, config, strategy_name="breakout"):
        self.config = config
        self.strategy_name = strategy_name
        self.weights = config.get_scoring_weights(strategy_name)

    def score_volume(self, volume_spike_ratio: float) -> float:
        w = self.weights["volume"]

        if volume_spike_ratio >= 5:
            return w
        if volume_spike_ratio >= 3:
            return w * 0.8
        if volume_spike_ratio >= 2:
            return w * 0.6
        if volume_spike_ratio >= 1.5:
            return w * 0.4
        return w * 0.2

    def score_oi_structure(self, oi_structure: str, signal: str) -> float:
        w = self.weights["oi_structure"]

        bullish = ["LONG_BUILDUP", "SHORT_COVERING"]
        bearish = ["SHORT_BUILDUP", "LONG_UNWINDING"]

        if signal == "CE" and oi_structure in bullish:
            return w
        if signal == "PE" and oi_structure in bearish:
            return w
        if oi_structure == "NEUTRAL":
            return w * 0.3
        # OI structure contradicts trade direction: no credit
        return 0

    def score_price_momentum(self, price_change_pct: float) -> float:
        w = self.weights["price_momentum"]
        pct = abs(price_change_pct)

        if pct >= 0.8:
            return w
        if pct >= 0.5:
            return w * 0.8
        if pct >= 0.3:
            return w * 0.6
        if pct >= 0.15:
            return w * 0.4
        return w * 0.2

    def score_atr(self, signal: Dict) -> float:
        w = self.weights["atr"]

        if signal.get("atr_expanding_3_candles"):
            return w
        if signal.get("atr_expanding_2_candles"):
            return w * 0.6
        return w * 0.2

    def score_compression(self, signal: Dict) -> float:
        w = self.weights["compression"]
        atr_comp = signal.get("is_compression", False)
        bb_comp = signal.get("is_bollinger_compression", False)

        if atr_comp and bb_comp:
            return w
        if atr_comp or bb_comp:
            return w * 0.6
        return 0

    def score_liquidity_sweep(self, signal: Dict) -> float:
        w = self.weights["liquidity_sweep"]
        return w if signal.get("is_liquidity_sweep_breakout") else 0

    def score_vwap(self, signal: Dict) -> float:
        w = self.weights["vwap"]
        duration = signal.get("above_vwap_duration_min", 0)
        slope_rising = signal.get("is_vwap_slope_rising", False)
        signal_type = signal.get("signal")

        if signal_type == "CE":
            if duration > 60 and slope_rising:
                return w
            if duration > 30:
                return w * 0.7
        else:
            if duration == 0 and not slope_rising:
                return w
            if duration < 10:
                return w * 0.7

        return w * 0.2

    def score_oi_trend(self, oi_trend: str) -> float:
        w = self.weights["oi_trend"]

        if oi_trend == "OI_RISING":
            return w
        if oi_trend == "OI_FLAT":
            return w * 0.6
        if oi_trend == "OI_FALLING":
            return w * 0.3
        return 0

    def score_range_expansion(self, signal: Dict) -> float:
        w = self.weights["range_expansion"]
        ratio = signal.get("range_ratio", 0)

        if ratio > 0.012:
            return w
        if ratio > 0.009:
            return w * 0.7
        if ratio > 0.006:
            return w * 0.4
        return 0

    def score_option_volume(self, signal: Dict) -> float:
        w = self.weights["option_volume_spike_ratio"]
        options = signal.get("options")
        if not options:
            return 0
        volume = options["volume_spike"]

        if volume >= 5:
            return w
        if volume >= 3:
            return w * 0.8
        if volume >= 2:
            return w * 0.6
        return w * 0.3

    def score_category(self, score: float) -> str:
        if score >= 85:
            return "STRONG"
        if score >= 70:
            return "GOOD"
        if score >= 55:
            return "MODERATE"
        return "WEAK"

    def calculate_signal_score(self, signal: Dict) -> float:
        raise NotImplementedError
