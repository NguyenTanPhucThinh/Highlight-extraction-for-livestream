import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from training.src.data import blind_test_audit as b


class TestIntake(unittest.TestCase):
    def test_changed_lock(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/'Data_reports').mkdir()
            (root/'Data_reports/m4-lock-v1.json').write_text('{}')
            with self.assertRaisesRegex(ValueError, 'lock changed'):
                b.verify_lock(root, root)

    def test_only_resolved_blind_counts_without_class_breakdown(self):
        packet = {'rows': [{'segment_idx': i} for i in range(82)]}
        identity = {'live_id': b.LIVE}
        decisions = {i: {'decision': 'positive'} for i in range(82)}
        with TemporaryDirectory() as tmp, patch.object(b, 'verify_lock'), patch.object(b, 'load_release', return_value={b.LIVE: packet}), \
             patch.object(b, 'collect_progress', return_value={'lives': [identity]}), \
             patch.object(b, '_human_decisions', return_value={b.LIVE: decisions}), \
             patch.object(Path, 'read_bytes', return_value=b'fixture'), \
             patch.object(b, '_blind', side_effect=lambda d,*args: not d.get('assisted')):
            self.assertTrue(b.audit(Path(tmp), Path(tmp))['ready'])
            decisions[0]['assisted'] = True
            decisions[1]['decision'] = 'uncertain'
            del decisions[2]
            self.assertEqual(b.audit(Path(tmp), Path(tmp)), dict(live_id=b.LIVE, locked=True,
                             missing=1, invalid=1, uncertain=1, resolved=79, ready=False))
