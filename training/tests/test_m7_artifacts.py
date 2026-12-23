import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from training.src.data import m7_artifacts as a


class PinTests(unittest.TestCase):
    def test_expected_inventory_and_hash(self):
        hashes = {n:hashlib.sha256(n.encode()).hexdigest() for n in a.SHA256}
        with TemporaryDirectory() as tmp, patch.object(a,'SHA256',hashes):
            folder = Path(tmp).resolve()
            for name in hashes:
                (folder/name).write_bytes(name.encode())
            a.verify(folder)
            extra = folder/'adapter_config.json'
            extra.write_text('{}')
            with self.assertRaises(ValueError):
                a.verify(folder)
            extra.unlink()
            weights = folder/'model.safetensors'
            weights.write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError,'SHA256'):
                a.verify(folder)
            weights.unlink()
            with self.assertRaises(ValueError):
                a.verify(folder)
