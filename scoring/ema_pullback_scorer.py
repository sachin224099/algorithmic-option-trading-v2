from typing import Dict

from scoring.base_scorer import BaseScorer


class EmaPullbackScorer(BaseScorer):

    def __init__(self, config):
        super().__init__(config, "ema_pullback_trend")

    def score_ema_trend_alignment(self, signal: Dict) -> float:
        w = self.weights["atr"]

        if not signal.get("ema_trend_aligned"):
            return 0

        gap_pct = abs(signal.get("ema_gap_pct") or 0)
        fast_slope_pct = abs(signal.get("ema_fast_slope_pct") or 0)

        if gap_pct >= 0.5 and fast_slope_pct >= 0.08:
            return w
        if gap_pct >= 0.3 and fast_slope_pct >= 0.05:
            return w * 0.75
        if gap_pct >= 0.15:
            return w * 0.5
        return w * 0.3

    def score_ema_pullback_quality(self, signal: Dict) -> float:
        w = self.weights["compression"]

        if not signal.get("ema_pullback_valid"):
            return 0

        distance_pct = signal.get("ema_pullback_distance_pct")
        if distance_pct is None:
            return 0
        if distance_pct <= 0.1:
            return w
        if distance_pct <= 0.2:
            return w * 0.8
        if distance_pct <= 0.35:
            return w * 0.6
        return w * 0.2

    def score_ema_resumption(self, signal: Dict) -> float:
        w = self.weights["range_expansion"]
        strength = signal.get("ema_resumption_strength")

        if strength is None:
            return 0
        if strength >= 0.8:
            return w
        if strength >= 0.7:
            return w * 0.8
        if strength >= 0.6:
            return w * 0.6
        return w * 0.2

    def calculate_signal_score(self, signal: Dict) -> float:
        score = 0
        max_possible = 0

        score += self.score_ema_trend_alignment(signal)
        max_possible += self.weights["atr"]

        score += self.score_ema_pullback_quality(signal)
        max_possible += self.weights["compression"]

        score += self.score_ema_resumption(signal)
        max_possible += self.weights["range_expansion"]

        score += self.score_volume(signal["volume_spike_ratio"])
        max_possible += self.weights["volume"]

        score += self.score_oi_structure(signal["oi_structure"], signal["signal"])
        max_possible += self.weights["oi_structure"]

        score += self.score_oi_trend(signal["oi_trend"])
        max_possible += self.weights["oi_trend"]

        score += self.score_vwap(signal)
        max_possible += self.weights["vwap"]

        normalized_score = (score / max_possible) * 100 if max_possible else 0
        return round(normalized_score, 2)
