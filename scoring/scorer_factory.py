from scoring.breakout_scorer import BreakoutScorer
from scoring.ema_pullback_scorer import EmaPullbackScorer
from scoring.opening_range_breakout_scorer import OpeningRangeBreakoutScorer


class ScorerFactory:

    def __init__(self, config):
        self.config = config
        self._scorers = {
            "breakout": BreakoutScorer(config),
            "opening_range_breakout": OpeningRangeBreakoutScorer(config),
            "ema_pullback_trend": EmaPullbackScorer(config),
        }

    def get_scorer(self, strategy: str):
        return self._scorers.get(strategy, self._scorers["breakout"])
