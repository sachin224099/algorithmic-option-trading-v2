from typing import Dict

from scoring.base_scorer import BaseScorer


class BreakoutScorer(BaseScorer):

    def __init__(self, config):
        super().__init__(config, "breakout")

    def calculate_signal_score(self, signal: Dict) -> float:
        score = 0

        score += self.score_volume(signal["volume_spike_ratio"])
        score += self.score_oi_structure(signal["oi_structure"], signal["signal"])
        score += self.score_price_momentum(signal["price_change_pct"])
        score += self.score_atr(signal)
        score += self.score_compression(signal)
        score += self.score_liquidity_sweep(signal)
        score += self.score_vwap(signal)
        score += self.score_oi_trend(signal["oi_trend"])
        score += self.score_range_expansion(signal)
        score += self.score_option_volume(signal)

        max_possible = sum(self.weights.values())
        normalized_score = (score / max_possible) * 100 if max_possible else 0
        return round(normalized_score, 2)
