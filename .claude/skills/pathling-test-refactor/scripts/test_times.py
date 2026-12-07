# /// script
# requires-python = ">=3.10"
# ///
"""Rank test classes and methods by execution time.

Reads Surefire and Failsafe XML reports (TEST-*.xml), a Maven log, or both. A
directory is searched recursively for reports. Any other path is read as a Maven
log, such as the output of `gh run view <run-id> --log`.

XML reports give per-method times and the fixture time of each class. A log
gives per-class times only, but when its lines carry timestamps it also gives
the wall-clock time of each Maven plugin execution, which shows how the class
times translate into build time.

With --baseline, the results are also compared with those of an earlier run, and
every test that the earlier run has and this one does not is listed.

Usage:
    uv run test_times.py [--top N] [--forks N] [--baseline PATH] PATH...

Author: John Grimes
"""

import argparse
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from xml.etree import ElementTree

TIMESTAMP = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.\d+)?Z ")
PLUGIN = re.compile(r"\[INFO\] --- ([^:\s]+):[^:\s]+:(\S+) \(([^)]*)\) @ (\S+) ---")
BUILD_RESULT = re.compile(r"\[INFO\] BUILD (?:SUCCESS|FAILURE)")
CLASS_RESULT = re.compile(
    r"Tests run: (\d+),.*Time elapsed: ([\d.]+) s(?: <<< \w+!)? -- in (\S+)"
)
INVOCATION_SUFFIX = re.compile(r"(\(.*\))?(\[\d+\])?$")


@dataclass
class ClassTime:
    """The time taken by a top-level test class, including its nested classes."""

    # The time reported for the top-level class, which includes its nested classes.
    own: float = 0.0
    # The sum of the times reported for the nested classes.
    nested: float = 0.0
    tests: int = 0
    # The time spent inside test methods, known only from XML reports.
    in_tests: float | None = None

    def add(self, name: str, seconds: float, tests: int) -> None:
        """Add the result reported for the class or for one of its nested classes."""
        if "$" in name:
            self.nested += seconds
        else:
            self.own += seconds
        self.tests += tests

    @property
    def seconds(self) -> float:
        """The time taken by the class, counting its nested classes once."""
        return max(self.own, self.nested)

    @property
    def fixture(self) -> float | None:
        """The time spent outside test methods: class-level setup and teardown."""
        if self.in_tests is None:
            return None
        return max(0.0, self.seconds - self.in_tests)


@dataclass
class Phase:
    """A Maven plugin execution, with the test classes that reported during it."""

    job: str
    label: str
    start: datetime | None
    end: datetime | None = None
    classes: dict[str, ClassTime] = field(
        default_factory=lambda: defaultdict(ClassTime)
    )
    # The time of each run of each class that ran tests, nested classes included.
    runs: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))

    @property
    def wall(self) -> float | None:
        """The wall-clock duration, known only when the log carries timestamps."""
        if self.start is None or self.end is None:
            return None
        return (self.end - self.start).total_seconds()

    @property
    def class_seconds(self) -> float:
        """The time taken by all of the classes that reported during the execution."""
        return sum(entry.seconds for entry in self.classes.values())


@dataclass
class Timings:
    """Everything collected from the reports and logs."""

    classes: dict[str, ClassTime] = field(
        default_factory=lambda: defaultdict(ClassTime)
    )
    methods: dict[tuple[str, str], list[float]] = field(
        default_factory=lambda: defaultdict(list)
    )
    phases: list[Phase] = field(default_factory=list)


def outer_class(name: str) -> str:
    """Return the top-level class of a possibly nested test class name.

    Surefire allocates a top-level class and all of its nested classes to the
    same fork, so the top-level class is the unit that matters for build time.
    """
    return name.split("$")[0]


def read_report(path: Path, timings: Timings) -> None:
    """Add the contents of one Surefire or Failsafe XML report."""
    suite = ElementTree.parse(path).getroot()
    name = suite.get("name", path.stem)
    entry = timings.classes[outer_class(name)]
    entry.add(name, float(suite.get("time") or 0), int(suite.get("tests") or 0))
    entry.in_tests = entry.in_tests or 0.0
    for case in suite.iter("testcase"):
        seconds = float(case.get("time") or 0)
        entry.in_tests += seconds
        # Invocations of a parameterised or dynamic test are grouped under the method.
        method = INVOCATION_SUFFIX.sub("", case.get("name", ""))
        class_name = outer_class(case.get("classname", ""))
        timings.methods[(class_name, method)].append(seconds)


def read_log(path: Path, timings: Timings) -> None:
    """Add the per-class results and plugin executions found in a Maven log.

    A plugin execution ends at the next execution in the same job, at the build
    result, or at the end of its step, so that later steps such as uploads and
    cache saves are not counted in its wall-clock time.
    """
    current: dict[str, Phase] = {}
    current_step: dict[str, str] = {}
    last_seen: dict[str, datetime] = {}
    with path.open(errors="replace") as lines:
        for line in lines:
            # The GitHub CLI prefixes each line with the job and step names.
            fields = line.split("\t", 2)
            job, step = (fields[0], fields[1]) if len(fields) == 3 else ("", "")
            stamp = TIMESTAMP.search(line)
            moment = (
                datetime.strptime(stamp.group(1), "%Y-%m-%dT%H:%M:%S")
                if stamp
                else None
            )
            # The last line of the previous step is the last line of the execution.
            if job in current and step != current_step.get(job):
                current.pop(job).end = last_seen.get(job)
            current_step[job] = step
            if moment:
                last_seen[job] = moment
            if plugin := PLUGIN.search(line):
                name, goal, execution, module = plugin.groups()
                if job in current:
                    current[job].end = moment
                phase = Phase(job, f"{name}:{goal} ({execution}) @ {module}", moment)
                current[job] = phase
                timings.phases.append(phase)
            elif BUILD_RESULT.search(line):
                if job in current:
                    current.pop(job).end = moment
            elif result := CLASS_RESULT.search(line):
                tests, seconds, name = result.groups()
                timings.classes[outer_class(name)].add(name, float(seconds), int(tests))
                if job in current:
                    phase = current[job]
                    phase.classes[outer_class(name)].add(
                        name, float(seconds), int(tests)
                    )
                    if int(tests):
                        phase.runs[name].append(float(seconds))
    # A log that stops mid-execution, such as one from a cancelled run.
    for job, phase in current.items():
        phase.end = last_seen.get(job)


def print_summary(timings: Timings, forks: int | None) -> None:
    """Print the totals, and the lower bound on suite time for a fork count."""
    total = sum(entry.seconds for entry in timings.classes.values())
    slowest = max((entry.seconds for entry in timings.classes.values()), default=0.0)
    tests = sum(entry.tests for entry in timings.classes.values())
    print(
        f"{len(timings.classes)} classes, {tests} tests, {total:.1f} s of class time, "
        f"slowest class {slowest:.1f} s"
    )
    if forks:
        share = total / forks
        bound = "the slowest class" if slowest > share else "the total work"
        print(
            f"With {forks} forks the suite cannot finish in under "
            f"{max(slowest, share):.1f} s, set by {bound} "
            f"(total / forks = {share:.1f} s)"
        )


def print_phases(timings: Timings, top: int) -> None:
    """Print the plugin executions that took the most wall-clock time."""
    timed = [phase for phase in timings.phases if phase.wall is not None]
    if not timed:
        return
    print("\nMaven plugin executions by wall-clock time")
    print(f"{'wall s':>8} {'classes':>8} {'class s':>9} {'parallel':>9}  execution")
    for phase in sorted(timed, key=lambda phase: -phase.wall)[:top]:
        parallel = (
            f"{phase.class_seconds / phase.wall:.1f}"
            if phase.classes and phase.wall
            else "-"
        )
        label = f"{phase.label} [{phase.job}]" if phase.job else phase.label
        print(
            f"{phase.wall:>8.0f} {len(phase.classes):>8} {phase.class_seconds:>9.1f} "
            f"{parallel:>9}  {label}"
        )


def print_repeats(timings: Timings) -> None:
    """Print the classes that ran more than once within one plugin execution."""
    repeats = [
        (name, runs)
        for phase in timings.phases
        for name, runs in phase.runs.items()
        if len(runs) > 1
    ]
    if not repeats:
        return
    wasted = sum(sum(runs) - max(runs) for _, runs in repeats)
    print(
        f"\nClasses that ran more than once in one plugin execution "
        f"({len(repeats)}, {wasted:.1f} s repeated)"
    )
    print(f"{'seconds':>8} {'runs':>6}  class")
    for name, runs in sorted(repeats, key=lambda item: -sum(item[1])):
        print(f"{sum(runs):>8.1f} {len(runs):>6}  {name}")


def print_classes(timings: Timings, top: int) -> None:
    """Print the slowest test classes."""
    total = sum(entry.seconds for entry in timings.classes.values()) or 1.0
    print("\nSlowest classes")
    print(f"{'seconds':>8} {'share':>6} {'tests':>6} {'fixture s':>10}  class")
    ranked = sorted(timings.classes.items(), key=lambda item: -item[1].seconds)
    for name, entry in ranked[:top]:
        fixture = "-" if entry.fixture is None else f"{entry.fixture:.1f}"
        print(
            f"{entry.seconds:>8.1f} {entry.seconds / total:>6.1%} {entry.tests:>6} "
            f"{fixture:>10}  {name}"
        )


def print_methods(timings: Timings, top: int) -> None:
    """Print the slowest test methods, with their invocations added together."""
    if not timings.methods:
        return
    print("\nSlowest methods")
    print(f"{'seconds':>8} {'runs':>6} {'slowest':>8}  method")
    ranked = sorted(timings.methods.items(), key=lambda item: -sum(item[1]))
    for (class_name, method), runs in ranked[:top]:
        print(
            f"{sum(runs):>8.1f} {len(runs):>6} {max(runs):>8.1f}  {class_name}.{method}"
        )


def print_comparison(baseline: Timings, current: Timings) -> None:
    """Print the totals of both runs, and the tests that only one of them has."""

    def totals(timings: Timings) -> tuple[int, int, float, float]:
        entries = timings.classes.values()
        return (
            len(entries),
            sum(entry.tests for entry in entries),
            sum(entry.seconds for entry in entries),
            max((entry.seconds for entry in entries), default=0.0),
        )

    print("\nCompared with the baseline")
    print(f"{'':<16} {'baseline':>10} {'current':>10}")
    rows = zip(
        ("classes", "tests", "class time s", "slowest class s"),
        totals(baseline),
        totals(current),
        strict=True,
    )
    for label, before, after in rows:
        style = ".1f" if isinstance(before, float) else "d"
        print(f"{label:<16} {before:>10{style}} {after:>10{style}}")

    # A log carries no method names, so the comparison falls back to classes.
    if baseline.methods and current.methods:
        before = {f"{c}.{m}": len(runs) for (c, m), runs in baseline.methods.items()}
        after = {f"{c}.{m}": len(runs) for (c, m), runs in current.methods.items()}
    else:
        before = {name: entry.tests for name, entry in baseline.classes.items()}
        after = {name: entry.tests for name, entry in current.classes.items()}

    removed = sorted(before.keys() - after.keys())
    reduced = sorted(
        name for name in before.keys() & after.keys() if after[name] < before[name]
    )
    added = sorted(after.keys() - before.keys())
    print(f"\nIn the baseline only ({len(removed)})")
    for name in removed:
        print(f"  {before[name]:>5} runs  {name}")
    print(f"\nFewer runs than the baseline ({len(reduced)})")
    for name in reduced:
        print(f"  {before[name]:>5} to {after[name]:<5}  {name}")
    print(f"\nNot in the baseline ({len(added)})")
    for name in added:
        print(f"  {after[name]:>5} runs  {name}")


def read_paths(paths: list[Path]) -> Timings:
    """Read the reports under each directory, and each other path as a log."""
    timings = Timings()
    for path in paths:
        if path.is_dir():
            for report in sorted(path.rglob("TEST-*.xml")):
                read_report(report, timings)
        else:
            read_log(path, timings)
    return timings


def main() -> None:
    """Parse the arguments, read the inputs and print the rankings."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("paths", nargs="+", type=Path, metavar="PATH")
    parser.add_argument("--top", type=int, default=20, help="rows per table")
    parser.add_argument(
        "--forks", type=int, help="fork count, to report the lower bound on suite time"
    )
    parser.add_argument(
        "--baseline", type=Path, help="reports or log of an earlier run to compare with"
    )
    args = parser.parse_args()

    timings = read_paths(args.paths)
    if not timings.classes:
        parser.exit(1, "No test results found.\n")

    print_summary(timings, args.forks)
    print_phases(timings, args.top)
    print_repeats(timings)
    print_classes(timings, args.top)
    print_methods(timings, args.top)
    if args.baseline:
        print_comparison(read_paths([args.baseline]), timings)


if __name__ == "__main__":
    main()
