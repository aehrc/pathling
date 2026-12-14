#!/usr/bin/env python3
#
# Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
# Organisation (CSIRO) ABN 41 687 119 230.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Checks the consistency of Pathling's norms, as docs/README.md describes them.

Run it from anywhere in the repository: python3 scripts/check-norms.py
It prints each problem found and exits with status 1 if there is any.
"""

import os
import re
import sys
from pathlib import Path

DOCS = Path("docs")
ADR_DIR = DOCS / "adr"
DEVIATIONS = DOCS / "deviations.md"
RULINGS = DOCS / "rulings.md"


def slug(heading: str) -> str:
    """Returns the anchor GitHub gives a heading."""
    return re.sub(r"[^\w\- ]", "", heading.strip().lower()).replace(" ", "-")


def entries(path: Path, prefix: str) -> dict[str, str]:
    """Returns each entry of a register by its id, such as DEV-3, with its text."""
    parts = re.split(rf"^## ({prefix}-\d+)\. ", path.read_text(), flags=re.M)
    return {parts[i]: parts[i + 1] for i in range(1, len(parts), 2)}


def main() -> int:
    # The paths are relative to the repository root, where this script's directory sits.
    os.chdir(Path(__file__).resolve().parent.parent)
    problems = []
    deviations = entries(DEVIATIONS, "DEV")

    # An id names one entry, and is not reused.
    for register, prefix in ((DEVIATIONS, "DEV"), (RULINGS, "RUL")):
        ids = re.findall(rf"^## ({prefix}-\d+)\. ", register.read_text(), flags=re.M)
        for duplicate in sorted({i for i in ids if ids.count(i) > 1}):
            problems.append(f"{register}: {duplicate} heads more than one entry")
    adrs = {
        re.match(r"\d{4}", p.name).group(): p for p in sorted(ADR_DIR.glob("[0-9]*.md"))
    }

    # Every link to an entry of a register resolves.
    anchors = {
        target.name: {
            slug(line[3:])
            for line in target.read_text().splitlines()
            if line.startswith("## ")
        }
        for target in (DEVIATIONS, RULINGS)
    }
    for doc in list(DOCS.rglob("*.md")) + list(Path("specs").rglob("*.md")):
        text = doc.read_text()
        for name in anchors:
            for anchor in re.findall(rf"{re.escape(name)}#([\w\-]+)", text):
                if anchor not in anchors[name]:
                    problems.append(f"{doc}: broken link to {name}#{anchor}")
        if doc.name in anchors:
            for anchor in re.findall(r"\]\(#([\w\-]+)\)", text):
                if anchor not in anchors[doc.name]:
                    problems.append(f"{doc}: broken link to #{anchor}")

    # Each deviation has its parts, and is either a cost of an ADR or accepted on its own. Its
    # issue is where reports and demand collect, and one accepted on its own says when to revisit
    # it, as an ADR does for its costs.
    costs: dict[str, set[str]] = {number: set() for number in adrs}
    for dev, text in deviations.items():
        for part in ("**Departs from:**", "**Example:**"):
            if part not in text:
                problems.append(f"{dev}: no {part}")
        if not re.search(
            r"\*\*Issue:\*\* \[#\d+\]\(https://github\.com/aehrc/pathling/issues/\d+\)",
            text,
        ):
            problems.append(f"{dev}: no **Issue:** linking its issue")
        if "**Tracked by:**" in text:
            problems.append(f"{dev}: **Tracked by:** is replaced by **Issue:**")
        if ("**Why:**" in text) != ("**Revisit when:**" in text):
            problems.append(
                f"{dev}: **Revisit when:** goes with **Why:**; a cost's triggers are its ADR's"
            )
        cost = re.search(r"\*\*Cost of:\*\* \[ADR-(\d{4})\]", text)
        if bool(cost) == ("**Why:**" in text):
            problems.append(
                f"{dev}: needs either **Cost of:** naming an ADR or **Why:**, not both"
            )
        if cost:
            if cost.group(1) not in adrs:
                problems.append(
                    f"{dev}: cost of ADR-{cost.group(1)}, which does not exist"
                )
            else:
                costs[cost.group(1)].add(dev)

    # An ADR cites no requirement of a spec, mentions a deviation only as one of its costs, and says
    # when to revisit it if it has any.
    for number, path in adrs.items():
        text = path.read_text()
        if costs[number] and not re.search(r"^## Revisit when$", text, flags=re.M):
            problems.append(f"{path}: has costs but no Revisit when section")
        if re.search(r"\bFR-\d", text):
            problems.append(f"{path}: cites a spec requirement")
        cited = set(re.findall(r"\bDEV-\d+\b", text))
        for dev in sorted(cited - costs[number]):
            problems.append(f"{path}: mentions {dev}, which is not one of its costs")
        for dev in sorted(costs[number] - cited):
            problems.append(f"{path}: does not list its cost {dev}")

    # Principles and conformance levels mention no exception.
    for path in (DOCS / "principles.md", DOCS / "conformance.md"):
        for ref in sorted(set(re.findall(r"\b(?:DEV|RUL)-\d+\b", path.read_text()))):
            problems.append(f"{path}: mentions {ref}")

    for problem in problems:
        print(problem)
    print(f"{len(problems)} problem(s)" if problems else "Norms are consistent.")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
