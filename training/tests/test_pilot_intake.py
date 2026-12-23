import json
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from training.src.data import pilot_intake as pi


class PilotFlow(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        reports = self.root/'Data_reports'
        reports.mkdir()
        self.export = reports/'pilot-blind-123.json'
        source = self.root/'Data_consensus_suggestions/v1'
        source.mkdir(parents=True)
        rows, decisions, hashes = [], [], {}
        for live in pi.TRAIN:
            hints = []
            for i in range(10):
                key = dict(live_id=live, segment_idx=i)
                rows.append(dict(**key,text='synthetic',before='',after=''))
                decisions.append(dict(**key, decision='uncertain' if i == 9 else 'negative'))
                answer = 'positive' if i < 2 else 'negative'
                hints.append(dict(segment_idx=i,decision=answer,annotation_source='ai_suggested',
                                  votes=dict.fromkeys(('Brain','Worker','Tester'),answer)))
            raw = json.dumps(dict(live_id=live,suggestions=hints,training_eligible=False)).encode()
            hashes[live] = sha256(raw).hexdigest()
            self.hint = source/f'{live}.json'
            self.hint.write_bytes(raw)
        audit = json.dumps(dict(suggestion_sha256=hashes)).encode()
        (reports/'silver-audit-v2.json').write_bytes(audit)
        sample = sha256(json.dumps(rows,sort_keys=True).encode()).hexdigest()
        data = dict(rows=rows,sample=sample,snapshot=pi.SNAPSHOT)
        self.doc = dict(sample=sample,snapshot=pi.SNAPSHOT,review_mode='blind',
                        training_eligible=False, decisions=decisions[::-1])
        for p in (patch.object(pi,'packet',return_value=data),patch.object(pi,'SAMPLE',sample),
                  patch.object(pi,'AUDIT',sha256(audit).hexdigest())):
            p.start()
            self.addCleanup(p.stop)

    def test_read_only_flow(self):
        self.assertEqual(pi.intake(self.root)['status'],'waiting_for_review')
        raw = json.dumps(self.doc).encode()
        self.export.write_bytes(raw)
        r = pi.intake(self.root)
        self.assertEqual(r['export_sha256'],sha256(raw).hexdigest())
        self.assertEqual((r['resolved'],r['uncertain']),(45,5))
        self.assertFalse(r['training_eligible'])
        self.assertEqual(r['groups']['unanimous']['fp'],10)
        self.assertEqual(r['groups']['consensus']['tn'],35)
        self.assertIsNone(r['groups']['two_of_three']['accuracy'])
        self.assertEqual(self.export.read_bytes(),raw)
        self.hint.write_bytes(b'{}')
        with self.assertRaisesRegex(ValueError,'Changed'):
            pi.intake(self.root)

    def test_multiple_and_partial(self):
        self.doc['decisions'].pop()
        self.export.write_bytes(json.dumps(self.doc).encode())
        with self.assertRaisesRegex(ValueError,'fifty decisions'):
            pi.intake(self.root)
        (self.export.parent/'pilot-blind-2.json').write_bytes(b'{}')
        with self.assertRaisesRegex(ValueError,'exactly one'):
            pi.intake(self.root)
