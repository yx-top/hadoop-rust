"""The checksum gate must reject corrupted or missing JARs before Java is loaded."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import fetch


class ChecksumTests(unittest.TestCase):
    def fixture(self, directory):
        directory=Path(directory)
        data=b"reference fixture"
        jar=directory/"reference.jar";jar.write_bytes(data)
        lock=directory/"lock.json"
        lock.write_text(json.dumps(dict(artifacts=[dict(file=jar.name,bytes=len(data),sha256=hashlib.sha256(data).hexdigest())])),encoding="utf-8")
        return jar,lock

    def test_exact_checksum_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            jar,lock=self.fixture(directory)
            with patch.object(fetch,"LOCK",lock): self.assertEqual(fetch.verify(Path(directory)),[jar])

    def test_tampered_checksum_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            jar,lock=self.fixture(directory);jar.write_bytes(b"tampered fixture!")
            with patch.object(fetch,"LOCK",lock):
                with self.assertRaises(RuntimeError): fetch.verify(Path(directory))

    def test_missing_artifact_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            jar,lock=self.fixture(directory);jar.unlink()
            with patch.object(fetch,"LOCK",lock):
                with self.assertRaises(FileNotFoundError): fetch.verify(Path(directory))


if __name__=="__main__": unittest.main()
