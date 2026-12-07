# /// script
# requires-python = ">=3.10"
# ///
"""Report the lines and branches that one coverage report covers and another does not.

Compares a baseline report with a current report, line by line. A percentage can
stay the same while different lines are covered, so this compares the covered
lines themselves. Reads JaCoCo XML (jacoco.xml), Cobertura XML (the coverage.xml
that pytest-cov writes) and LCOV (the lcov.info that Vitest writes).

Exit status:
    0  nothing that the baseline covers has been lost
    1  lines or branches have been lost
    2  the reports instrument different lines, so the source code differs
       between them and they cannot be compared

Usage:
    uv run coverage_diff.py BASELINE CURRENT

Author: John Grimes
"""

import argparse
import re
import sys
from pathlib import Path
from xml.etree import ElementTree

# The coverage of a file: line number to (units covered, branches covered). A unit is a bytecode
# instruction in JaCoCo, which counts those covered on each line, and the whole line elsewhere.
FileCoverage = dict[int, tuple[int, int]]
Coverage = dict[str, FileCoverage]

CONDITION_COVERAGE = re.compile(r"\((\d+)/\d+\)")


def read_jacoco(root: ElementTree.Element) -> Coverage:
    """Read a JaCoCo XML report, including the groups of an aggregate report."""
    coverage: Coverage = {}

    def visit(element: ElementTree.Element, prefix: str) -> None:
        for group in element.findall("group"):
            visit(group, f"{prefix}{group.get('name')}/")
        for package in element.findall("package"):
            for source in package.findall("sourcefile"):
                name = f"{prefix}{package.get('name')}/{source.get('name')}"
                coverage[name] = {
                    int(line.get("nr")): (int(line.get("ci")), int(line.get("cb")))
                    for line in source.findall("line")
                }

    visit(root, "")
    return coverage


def read_cobertura(root: ElementTree.Element) -> Coverage:
    """Read a Cobertura XML report."""
    coverage: Coverage = {}
    for file in root.iter("class"):
        lines = coverage.setdefault(file.get("filename"), {})
        for line in file.iter("line"):
            condition = CONDITION_COVERAGE.search(line.get("condition-coverage", ""))
            lines[int(line.get("number"))] = (
                int(int(line.get("hits")) > 0),
                int(condition.group(1)) if condition else 0,
            )
    return coverage


def read_lcov(text: str) -> Coverage:
    """Read an LCOV tracefile."""
    coverage: Coverage = {}
    lines: FileCoverage = {}
    for record in text.splitlines():
        kind, _, value = record.partition(":")
        if kind == "SF":
            lines = coverage.setdefault(value, {})
        elif kind == "DA":
            number, hits = value.split(",")[:2]
            lines[int(number)] = (int(int(hits) > 0), lines.get(int(number), (0, 0))[1])
        elif kind == "BRDA":
            number, _, _, taken = value.split(",")
            covered, branches = lines.get(int(number), (0, 0))
            lines[int(number)] = (
                covered,
                branches + (taken not in ("-", "0")),
            )
    return coverage


def read_coverage(path: Path) -> Coverage:
    """Read a coverage report, detecting its format from its content."""
    text = path.read_text()
    if not text.lstrip().startswith("<"):
        return read_lcov(text)
    # JaCoCo reports declare a DTD, which the parser reads past without fetching.
    root = ElementTree.fromstring(text)
    if root.tag == "report":
        return read_jacoco(root)
    if root.tag == "coverage":
        return read_cobertura(root)
    sys.exit(f"{path}: unrecognised coverage report with root element <{root.tag}>")


def ranges(numbers: list[int]) -> str:
    """Format sorted line numbers compactly, for example `3-5, 9`."""
    parts: list[str] = []
    start = previous = numbers[0]
    for number in numbers[1:] + [None]:
        if number is not None and number == previous + 1:
            previous = number
            continue
        parts.append(str(start) if start == previous else f"{start}-{previous}")
        start = previous = number
    return ", ".join(parts)


def totals(coverage: Coverage) -> str:
    """Summarise a report as covered lines, total lines and covered branches."""
    lines = [line for file in coverage.values() for line in file.values()]
    covered = sum(1 for units, _ in lines if units)
    branches = sum(count for _, count in lines)
    return f"{covered}/{len(lines)} lines, {branches} branches covered"


def main() -> None:
    """Compare the two reports and exit with the status described above."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("baseline", type=Path)
    parser.add_argument("current", type=Path)
    args = parser.parse_args()

    baseline = read_coverage(args.baseline)
    current = read_coverage(args.current)
    print(f"Baseline: {totals(baseline)}")
    print(f"Current:  {totals(current)}")

    # Unchanged source code is instrumented at the same lines in both reports.
    changed = sorted(
        name
        for name in baseline.keys() | current.keys()
        if baseline.get(name, {}).keys() != current.get(name, {}).keys()
    )
    if changed:
        print(f"\nNot comparable: {len(changed)} files are instrumented differently.")
        for name in changed:
            print(f"  {name}")
        sys.exit(2)

    lost = False
    gained = 0
    for name in sorted(baseline):
        before, after = baseline[name], current[name]
        lines = [nr for nr in sorted(before) if after[nr][0] < before[nr][0]]
        branches = [
            f"{nr} ({before[nr][1]} to {after[nr][1]})"
            for nr in sorted(before)
            if after[nr][1] < before[nr][1]
        ]
        gained += sum(1 for nr in before if after[nr][0] and not before[nr][0])
        if not lines and not branches:
            continue
        if not lost:
            print("\nLost coverage")
        lost = True
        print(f"  {name}")
        if lines:
            print(f"    lines: {ranges(lines)}")
        if branches:
            print(f"    branches at line: {', '.join(branches)}")
    if gained:
        print(f"\n{gained} lines are newly covered.")
    if lost:
        sys.exit(1)
    print("\nNo coverage lost.")


if __name__ == "__main__":
    main()
