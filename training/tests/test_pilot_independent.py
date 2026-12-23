"""Independent oracle tests for the pilot intake evaluator.

The fixtures here are synthetic and deliberately do not use any pilot dataset.
"""

import unittest

from training.src.data import pilot_intake
from training.src.data.m3_inputs import TRAIN
from training.src.data.silver_stats import summarize


MODELS = ("Brain", "Worker", "Tester")
LIVES = TRAIN


def synthetic_fixture():
    """Build 50 deterministic rows, ten for each synthetic training live."""
    labels = {}
    hints = {}
    for live_number, live_id in enumerate(LIVES):
        for segment_idx in range(10):
            key = (live_id, segment_idx)
            row_number = live_number * 10 + segment_idx
            gold = ("uncertain" if row_number % 9 == 0 else
                    "positive" if row_number % 2 == 0 else "negative")
            labels[key] = gold
            # Rotate unanimous and split votes; every row has three valid votes.
            case = row_number % 3
            if case == 0:
                votes = (gold, gold, gold)
            elif case == 1:
                votes = ("positive", "positive", "negative")
            else:
                votes = ("negative", "negative", "positive")
            decision = next((vote for vote in ("positive", "negative")
                             if votes.count(vote) >= 2), "uncertain")
            hints[key] = {
                "votes": dict(zip(MODELS, votes)),
                "decision": decision,
                "annotation_source": "ai_suggested",
                "segment_idx": segment_idx,
            }
    return labels, hints


def independent_stats(labels, hints, group):
    """Compute a group oracle from source labels and votes, not evaluator output."""
    pairs = []
    for key, gold_label in labels.items():
        if gold_label == "uncertain":
            continue
        votes = tuple(hints[key]["votes"][name] for name in MODELS)
        majority = next((vote for vote in ("positive", "negative")
                         if votes.count(vote) >= 2), "uncertain")
        unanimous = votes[0] == votes[1] == votes[2]
        two_of_three = not unanimous
        include = (group == "consensus" or
                   group == "unanimous" and unanimous or
                   group == "two_of_three" and two_of_three)
        pairs.append((int(gold_label == "positive"),
                      majority if group == "consensus" or include else "uncertain"))
    return summarize(pairs)


class PilotIndependentOracleTests(unittest.TestCase):
    def test_fifty_synthetic_rows_match_independent_oracle(self):
        labels, hints = synthetic_fixture()
        result = pilot_intake.evaluate(labels, hints)

        self.assertEqual(len(labels), 50)
        self.assertEqual({live: sum(key[0] == live for key in labels) for live in LIVES},
                         {live: 10 for live in LIVES})
        self.assertEqual(result["total"], 50)
        self.assertEqual(result["resolved"], sum(label != "uncertain" for label in labels.values()))
        self.assertEqual(result["uncertain"], sum(label == "uncertain" for label in labels.values()))
        self.assertIs(result["training_eligible"], False)
        self.assertEqual(set(result["groups"]), {"consensus", "unanimous", "two_of_three"})
        for group in ("consensus", "unanimous", "two_of_three"):
            with self.subTest(group=group):
                self.assertEqual(result["groups"][group],
                                 independent_stats(labels, hints, group))

    def test_rejects_missing_hint_key(self):
        labels, hints = synthetic_fixture()
        del hints[next(iter(labels))]
        with self.assertRaises(ValueError):
            pilot_intake.evaluate(labels, hints)

    def test_rejects_extra_hint_key(self):
        labels, hints = synthetic_fixture()
        hints[("not-a-training-live", 0)] = {
            "votes": dict.fromkeys(MODELS, "positive"),
            "decision": "positive",
            "annotation_source": "ai_suggested",
            "segment_idx": 0,
        }
        with self.assertRaises(ValueError):
            pilot_intake.evaluate(labels, hints)

    def test_rejects_decision_contradicting_vote_majority(self):
        labels, hints = synthetic_fixture()
        key = next(iter(labels))
        hints[key]["votes"] = dict(zip(MODELS, ("positive", "positive", "negative")))
        hints[key]["decision"] = "negative"
        with self.assertRaises(ValueError):
            pilot_intake.evaluate(labels, hints)


if __name__ == "__main__":
    unittest.main()
