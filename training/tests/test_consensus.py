import itertools
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

from training.src.data import consensus
from training.src.data.brain_suggestions import build
import unittest

from training.src.data.consensus import combine, MODELS


class ConsensusTests(unittest.TestCase):
    def test_all_vote_combinations(self):
        labels = ('positive', 'negative', 'uncertain')
        for votes in itertools.product(labels, repeat=3):
            for legacy in (False, True):
                with self.subTest(votes=votes, legacy=legacy):
                    row = dict(segment_idx=7, legacy_positive=legacy)
                    inputs = {name: dict(decision=label, reason=name) for name, label in zip(MODELS, votes)}
                    result = combine(row, inputs)
                    expected = next((x for x in labels if votes.count(x) >= 2), 'uncertain')
                    self.assertEqual(expected, result['decision'])
                    self.assertEqual(result['annotation_source'], 'ai_suggested')
                    self.assertEqual(result['priority'], not (votes == ('positive',) * 3 or
                                                               (votes == ('negative',) * 3 and not legacy)))
                    self.assertEqual(tuple(result['votes'].values()), votes)

    def test_rejects_tampered_published_votes_before_any_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            packets = {}
            for live in ('first', 'second'):
                packet = dict(live_id=live, manifest_sha256='v1',
                              rows=[dict(segment_idx=5, legacy_positive=False)])
                packets[live] = packet
                for model in MODELS:
                    folder = root / f'Data_{model.lower()}_suggestions'
                    for sub in ('drafts', 'v1'):
                        (folder / sub).mkdir(parents=True, exist_ok=True)
                    (folder / 'drafts' / f'{live}.json').write_text('[[5,5,"negative","reason"]]')
                    doc = build(folder, packet)
                    doc['model'] = '9router/' + model
                    path = folder / 'v1' / f'{live}.json'
                    path.write_text(json.dumps(doc))
            with patch.object(consensus, 'load_release', return_value=packets):
                path.write_text(json.dumps(dict(doc, manifest_sha256='stale')))
                with self.assertRaises(ValueError):
                    consensus.generate(root)
                self.assertFalse((root / 'Data_consensus_suggestions').exists())
                path.write_text(json.dumps(doc))
                self.assertEqual(consensus.generate(root)['negative'], 2)
                self.assertFalse(consensus.generate(root)['training_eligible'])

    def test_missing_model(self):
        with self.assertRaises(ValueError):
            combine({}, {'Brain': {}, 'Worker': {}})
