"""Compare the hash files of two systems, for a range of seeds.

Usage: compare_hashes.py <folder A> <folder B> <first seed> <number of seeds>

Each folder holds the part files sweep_0.txt to sweep_3.txt of CRAB_HASHES,
one line per seed: <seed> <hash> <verdict> <steps>, separated by one space.

The script checks that each of the two folders has exactly one line for each
of the seeds, and that the two lists are the same. On a difference it prints
the first 10 seeds that differ, and exits with 1.
"""

import sys
from pathlib import Path


def collect(folder: Path) -> dict[int, list[str]]:
    """Every seed of the folder, and the lines that name it, in file order."""
    seeds: dict[int, list[str]] = {}
    for file in sorted(folder.glob("sweep_*.txt")):
        for line in file.read_text().splitlines():
            if not line.strip():
                continue
            seed = int(line.split(" ", 1)[0])
            seeds.setdefault(seed, []).append(line)
    return seeds


def compare(a: Path, b: Path, first: int, count: int) -> tuple[bool, list[str]]:
    """Are the two lists the same for the seeds from first, count of them?"""
    seeds_a = collect(a)
    seeds_b = collect(b)
    problems: list[str] = []
    for seed in range(first, first + count):
        for folder, seeds in ((a, seeds_a), (b, seeds_b)):
            if len(seeds.get(seed, [])) != 1:
                problems.append(
                    f"seed {seed}: {len(seeds.get(seed, []))} lines in {folder}"
                )
    differing = [
        seed
        for seed in sorted(set(seeds_a) | set(seeds_b))
        if seeds_a.get(seed, []) != seeds_b.get(seed, [])
    ]
    for seed in differing[:10]:
        lines_a = " | ".join(seeds_a.get(seed, [])) or "(none)"
        lines_b = " | ".join(seeds_b.get(seed, [])) or "(none)"
        problems.append(f"seed {seed} differs: A has {lines_a}, B has {lines_b}")
    if len(differing) > 10:
        problems.append(f"and {len(differing) - 10} more seeds differ")
    return not problems, problems


def main() -> int:
    if len(sys.argv) != 5:
        print(
            "usage: compare_hashes.py <folder A> <folder B> <first seed> <number of seeds>",
            file=sys.stderr,
        )
        return 1
    try:
        first, count = int(sys.argv[3]), int(sys.argv[4])
    except ValueError:
        print("the first seed and the number of seeds must be numbers", file=sys.stderr)
        return 1
    ok, problems = compare(Path(sys.argv[1]), Path(sys.argv[2]), first, count)
    if ok:
        print(f"{count} seeds compared, the lists are the same")
        return 0
    for problem in problems:
        print(problem)
    return 1


if __name__ == "__main__":
    sys.exit(main())
