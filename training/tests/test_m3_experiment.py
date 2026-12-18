import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from training.src.data import m3_experiment as m3


class ExperimentTests(unittest.TestCase):
    def test_byte_mapping_retains_boundaries_and_reserves_padding(self):
        ids = m3.tiny_ids('á' * 100)
        self.assertEqual(len(ids), 128)
        self.assertEqual((ids[0], ids[-1]), (0, 2))
        self.assertTrue(all(4 <= i < 260 for i in ids[1:-1]))
        self.assertEqual(ids, m3.tiny_ids('á' * 100))

    def test_invalid_local_checkpoint_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            raw = b'fixture'
            (folder / 'config.json').write_bytes(raw)
            with self.assertRaises(ValueError):
                m3.verify(folder)
            digest = hashlib.sha1(b'blob 7\0fixture').hexdigest()
            with patch.object(m3, 'BLOBS', {'config.json': digest}):
                (folder / 'pytorch_model.bin').write_bytes(raw)
                with self.assertRaisesRegex(ValueError, 'checkpoint hash'):
                    m3.verify(folder)
                with patch.object(m3, 'WEIGHTS', hashlib.sha256(raw).hexdigest()):
                    m3.verify(folder)
