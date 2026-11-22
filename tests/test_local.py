import hashlib
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

from factorypulse.generator import generate
from factorypulse.validation import validate


class LocalPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temp.name)
        cls.first = cls.root / "first"
        generate(cls.first, date(2025, 1, 15))

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def test_contracts_and_reconciliation(self):
        result = validate(self.first)
        self.assertEqual(result["unique_telemetry_events"], 64800)
        self.assertEqual(result["production_records"], 135)
        self.assertEqual(result["source_rows"]["maintenance"], 9)
        self.assertGreater(result["telemetry_duplicate_rows"], 0)
        self.assertGreater(result["telemetry_late_arrival_rows"], 0)

    def test_reproducible_files(self):
        second = self.root / "second"
        generate(second, date(2025, 1, 15))
        first_manifest = (self.first / "manifest.json").read_bytes()
        second_manifest = (second / "manifest.json").read_bytes()
        self.assertEqual(hashlib.sha256(first_manifest).digest(),
                         hashlib.sha256(second_manifest).digest())
        self.assertEqual(validate(second), validate(self.first))

    def test_tampered_file_rejected(self):
        manifest = json.loads((self.first / "manifest.json").read_text())
        path = self.first / manifest["files"][0]["path"]
        original = path.read_bytes()
        try:
            path.write_bytes(original + b"x")
            with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
                validate(self.first)
        finally:
            path.write_bytes(original)

    def test_existing_output_rejected(self):
        with self.assertRaises(FileExistsError):
            generate(self.first, date(2025, 1, 15))


if __name__ == "__main__":
    unittest.main()
