"""Storage and publication invariants that don't need a running TITAN binary."""
from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import phase3_backup as backup


class BackupFiles(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="titan-archive-files-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "blocks").mkdir()

    def test_refuse_newly_occupied_empty_destination(self):
        staged, destination = self.root / "staging", self.root / "published"
        staged.mkdir()
        (staged / "marker").write_bytes(b"private")
        destination.mkdir()
        with self.assertRaises(FileExistsError):
            backup.publish(staged, destination)
        self.assertEqual(list(destination.iterdir()), [])
        self.assertTrue((staged / "marker").exists())

    def test_refuse_alias_and_path_traversal(self):
        original, alias = self.root / "test", self.root / "hardlink"
        original.touch()
        os.link(original, alias)
        with self.assertRaises(ValueError):
            backup.plain(alias)
        for path in ("../escape", "/absolute", "bad", "engine/titan.meta/..", "raft/../bad",
                     "engine\\titan.pages", "engine/titan.pages:stream", "raft/snapshot-0-0-bad.bin"):
            self.assertFalse(backup.valid_name(path), path)
        with self.assertRaises(ValueError):
            backup.read_block(self.root, "../test")

    def test_locked_fence_cannot_be_reopened(self):
        path = self.root / "titan.meta"
        path.write_bytes(b"a" * 4096)
        with backup.locked(path) as f:
            self.assertEqual(f.read(4096), b"a" * 4096)
            with self.assertRaises(RuntimeError):
                with backup.locked(path):
                    self.fail("overlapping lock succeeded")
        with backup.locked(path):
            pass

    def test_incremental_reuses_only_identical_blocks_and_rechecks_bytes(self):
        source = self.root / "source"
        source.write_bytes(b"a" * backup.BLOCK + b"b" * backup.BLOCK + b"a" * backup.BLOCK)
        with source.open("rb") as f:
            first, count = backup.capture(self.root, f)
        self.assertEqual(count, 2 * backup.BLOCK)
        with source.open("ab") as f:
            f.write(b"x" * 7)
        with source.open("rb") as f:
            second, count = backup.capture(self.root, f)
        self.assertEqual(count, 7)
        self.assertEqual(first["blocks"], second["blocks"][:-1])
        (self.root / "blocks" / first["blocks"][0]).write_bytes(b"bad")
        with source.open("rb") as f, self.assertRaises(ValueError):
            backup.capture(self.root, f)

    def test_file_publish_is_exclusive(self):
        dest = self.root / "marker"
        backup.write_new(dest, b"one")
        with self.assertRaises(FileExistsError):
            backup.write_new(dest, b"two")
        self.assertEqual(dest.read_bytes(), b"one")
        self.assertEqual(list(self.root.glob(".staging-*")), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
