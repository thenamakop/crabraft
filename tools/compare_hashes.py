#!/usr/bin/env python3
"""
Compare hash files from two CI systems (Windows and Linux).

Usage: compare_hashes.py <seed_count> <part_count> <hash_dir1> <hash_dir2>

The script expects N seeds split into PARTS parts. Each part writes a file
with lines: seed, hash, verdict, steps.

The script:
1. Reads all part files from both directories
2. Sorts lines by seed
3. Compares them
4. Prints the first 10 differing seeds on difference
5. Exits with 0 if equal, 1 if different
"""

import sys
import os
import re
from pathlib import Path


def read_hash_file(path: Path) -> list[tuple[int, str, str, str]]:
    """Read a hash file and return list of (seed, hash, verdict, steps) tuples."""
    entries = []
    with open(path, 'r') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            parts = line.split(', ')
            if len(parts) != 4:
                raise ValueError(f"Invalid line format: {line}")
            seed = int(parts[0])
            hash_val = parts[1]
            verdict = parts[2]
            steps = parts[3]
            entries.append((seed, hash_val, verdict, steps))
    return entries


def compare_hash_files(dir1: Path, dir2: Path, part_count: int) -> tuple[bool, list[tuple[int, int, str, str]]]:
    """Compare all part files from two directories.

    Returns (are_equal, differences) where differences is list of
    (seed, expected_hash, actual_hash, verdict) for first 10 differences.
    """
    all_differences = []

    for part in range(part_count):
        file1 = dir1 / f"part-{part}.txt"
        file2 = dir2 / f"part-{part}.txt"

        if not file1.exists():
            raise FileNotFoundError(f"Missing hash file: {file1}")
        if not file2.exists():
            raise FileNotFoundError(f"Missing hash file: {file2}")

        entries1 = read_hash_file(file1)
        entries2 = read_hash_file(file2)

        if len(entries1) != len(entries2):
            raise ValueError(f"Part {part}: different number of entries ({len(entries1)} vs {len(entries2)})")

        for (seed1, hash1, verdict1, steps1), (seed2, hash2, verdict2, steps2) in zip(entries1, entries2):
            if seed1 != seed2:
                raise ValueError(f"Part {part}: seed mismatch ({seed1} vs {seed2})")

            if hash1 != hash2:
                all_differences.append((seed1, hash1, hash2, verdict1))
                if len(all_differences) >= 10:
                    return False, all_differences

    return len(all_differences) == 0, all_differences


def main():
    if len(sys.argv) != 5:
        print("Usage: compare_hashes.py <seed_count> <part_count> <hash_dir1> <hash_dir2>", file=sys.stderr)
        sys.exit(1)

    seed_count = int(sys.argv[1])
    part_count = int(sys.argv[2])
    dir1 = Path(sys.argv[3])
    dir2 = Path(sys.argv[4])

    if not dir1.is_dir():
        print(f"Error: {dir1} is not a directory", file=sys.stderr)
        sys.exit(1)
    if not dir2.is_dir():
        print(f"Error: {dir2} is not a directory", file=sys.stderr)
        sys.exit(1)

    try:
        equal, differences = compare_hash_files(dir1, dir2, part_count)

        if equal:
            print("Hash files are identical")
            sys.exit(0)
        else:
            print("Hash files differ:")
            for seed, hash1, hash2, verdict in differences:
                print(f"  seed {seed}: {hash1} != {hash2} (verdict: {verdict})")
            sys.exit(1)

    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()