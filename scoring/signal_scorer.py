from typing import Dict, List

from scoring.scorer_factory import ScorerFactory


class SignalScorer:

    def __init__(self, config):
        self.config = config
        self.scorer_factory = ScorerFactory(config)

    def calculate_signal_score(self, signal: Dict) -> float:
        strategy = signal.get("strategy", "breakout")
        scorer = self.scorer_factory.get_scorer(strategy)
        return scorer.calculate_signal_score(signal)

    def score_category(self, score: float) -> str:
        return self.scorer_factory.get_scorer("breakout").score_category(score)

    def rank_signals(self, signals: List[Dict]) -> List[Dict]:
        for signal in signals:
            score = self.calculate_signal_score(signal)
            signal["score"] = score
            signal["score_category"] = self.score_category(score)

        signals.sort(key=lambda x: x["score"], reverse=True)
        return signals
