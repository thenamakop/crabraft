"""The test of compare_hashes.py: two equal lists, one difference, one missing
line, two empty lists, a line twice. Runnable as
`python .github/scripts/test_compare_hashes.py`.
"""

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

# The gates re-run this file, so keep it from leaving bytecode behind.
sys.dont_write_bytecode = True

import compare_hashes


def make_folder(folder: Path, lines: dict[int, list[str]]) -> None:
    """Write the lines into part files, one folder per system."""
    for part in range(4):
        part_lines = [
            f"{seed} {line}"
            for seed, lines in lines.items()
            if seed % 4 == part
            for line in lines
        ]
        (folder / f"sweep_{part}.txt").write_text("\n".join(part_lines))


class CompareTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="crabraft-hashes-"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.a = self.root / "a"
        self.b = self.root / "b"
        self.a.mkdir()
        self.b.mkdir()
        self.lines = {
            seed: [f"0x{seed:016x} none 0"] for seed in range(12)
        }

    def test_two_equal_lists(self) -> None:
        make_folder(self.a, self.lines)
        make_folder(self.b, self.lines)
        ok, problems = compare_hashes.compare(self.a, self.b, 0, 12)
        self.assertTrue(ok, problems)

    def test_one_difference(self) -> None:
        make_folder(self.a, self.lines)
        make_folder(self.b, {**self.lines, 4: [self.lines[4][0] + " 1"]})
        ok, problems = compare_hashes.compare(self.a, self.b, 0, 12)
        self.assertFalse(ok)
        self.assertIn("seed 4 differs", "\n".join(problems))

    def test_one_missing_line(self) -> None:
        make_folder(self.a, self.lines)
        make_folder(self.b, {0: self.lines[0], 4: self.lines[4]})
        ok, problems = compare_hashes.compare(self.a, self.b, 0, 12)
        self.assertFalse(ok)
        self.assertIn("seed 8: 0 lines", "\n".join(problems))

    def test_two_empty_lists(self) -> None:
        ok, problems = compare_hashes.compare(self.a, self.b, 0, 0)
        self.assertTrue(ok, problems)

    def test_a_line_twice(self) -> None:
        make_folder(self.a, {**self.lines, 0: self.lines[0] + [self.lines[0][0]]})
        make_folder(self.b, self.lines)
        ok, problems = compare_hashes.compare(self.a, self.b, 0, 12)
        self.assertFalse(ok)
        self.assertIn("seed 0: 2 lines", "\n".join(problems))


if __name__ == "__main__":
    unittest.main()
