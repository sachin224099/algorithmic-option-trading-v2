from typing import Dict

from scoring.base_scorer import BaseScorer


class OpeningRangeBreakoutScorer(BaseScorer):

    def __init__(self, config):
        super().__init__(config, "opening_range_breakout")

    def score_orb_range_quality(self, signal: Dict) -> float:
        w = self.weights["compression"]
        range_pct = signal.get("orb_range_pct")

        if range_pct is None:
            return 0
        if 0.5 <= range_pct <= 1.5:
            return w
        if 0.3 <= range_pct <= 2.0:
            return w * 0.7
        return w * 0.3

    def score_orb_timing(self, signal: Dict) -> float:
        w = self.weights["liquidity_sweep"]
        if not signal.get("orb_window_valid"):
            return 0

        minutes_from_range_end = signal.get("orb_signal_minutes_from_range_end")
        if minutes_from_range_end is None:
            return 0
        if minutes_from_range_end <= 15:
            return w
        if minutes_from_range_end <= 30:
            return w * 0.7
        return w * 0.4

    def score_orb_breakout_strength(self, signal: Dict) -> float:
        w = self.weights["range_expansion"]
        strength = signal.get("orb_breakout_strength")

        if strength is None:
            return 0
        if strength >= 0.3:
            return w
        if strength >= 0.2:
            return w * 0.75
        if strength >= 0.1:
            return w * 0.5
        return w * 0.2

    def calculate_signal_score(self, signal: Dict) -> float:
        score = 0
        max_possible = 0

        score += self.score_orb_range_quality(signal)
        max_possible += self.weights["compression"]

        score += self.score_orb_timing(signal)
        max_possible += self.weights["liquidity_sweep"]

        score += self.score_orb_breakout_strength(signal)
        max_possible += self.weights["range_expansion"]

        score += self.score_volume(signal["volume_spike_ratio"])
        max_possible += self.weights["volume"]

        score += self.score_oi_structure(signal["oi_structure"], signal["signal"])
        max_possible += self.weights["oi_structure"]

        score += self.score_oi_trend(signal["oi_trend"])
        max_possible += self.weights["oi_trend"]

        score += self.score_vwap(signal)
        max_possible += self.weights["vwap"]

        score += self.score_atr(signal)
        max_possible += self.weights["atr"]

        normalized_score = (score / max_possible) * 100 if max_possible else 0
        return round(normalized_score, 2)
