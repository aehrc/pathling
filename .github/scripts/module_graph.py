#!/usr/bin/env python3
#  Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
#  Organisation (CSIRO) ABN 41 687 119 230.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""Print the module dependency graph of the Maven reactor, read from the POMs alone.

Each output line names a module directory followed by the directories of every module
it depends upon, directly or transitively. The graph errs towards too many dependencies
rather than too few, because a missing edge would skip a test suite that a change can
affect, while an extra edge only runs one more suite than necessary. To that end, a
dependency counts wherever it is declared, including in a profile, as a plugin
dependency, or in the parent POM, and it is recognised by its artifactId alone. Only
dependency management is ignored, because it sets versions without adding dependencies.
"""

import sys
import xml.etree.ElementTree as ET
from pathlib import Path

NS = "{http://maven.apache.org/POM/4.0.0}"


def declared_artifact_ids(pom: ET.Element) -> set[str]:
    """Return the artifactIds of the dependencies a POM declares outside management."""
    managed = {
        id(dependency)
        for management in pom.iter(f"{NS}dependencyManagement")
        for dependency in management.iter(f"{NS}dependency")
    }
    return {
        dependency.findtext(f"{NS}artifactId")
        for dependency in pom.iter(f"{NS}dependency")
        if id(dependency) not in managed
    }


def upstream(module: str, direct: dict[str, set[str]]) -> set[str]:
    """Return every module that a module depends upon, directly or transitively."""
    found: set[str] = set()
    pending = [module]
    while pending:
        for dependency in direct[pending.pop()] - found:
            found.add(dependency)
            pending.append(dependency)
    return found


def read_pom(path: Path) -> ET.Element:
    """Return the root element of a POM, which must be in the namespace that is searched."""
    pom = ET.parse(path).getroot()
    # A POM in any other namespace would yield no dependencies, and so silently lose its edges.
    if pom.tag != f"{NS}project":
        sys.exit(f"{path} is not a POM in the namespace {NS[1:-1]}.")
    return pom


def main(root: Path) -> None:
    """Print the graph of the reactor whose root POM is in the given directory."""
    parent = read_pom(root / "pom.xml")
    modules = [module.text for module in parent.iter(f"{NS}module")]
    poms = {module: read_pom(root / module / "pom.xml") for module in modules}
    directory_of = {
        pom.findtext(f"{NS}artifactId"): module for module, pom in poms.items()
    }

    # The dependencies of the parent POM are inherited by every module.
    inherited = declared_artifact_ids(parent)
    direct = {
        module: {
            directory_of[artifact_id]
            for artifact_id in declared_artifact_ids(pom) | inherited
            if artifact_id in directory_of and directory_of[artifact_id] != module
        }
        for module, pom in poms.items()
    }

    for module in modules:
        dependencies = upstream(module, direct)
        print(
            " ".join([module] + [other for other in modules if other in dependencies])
        )


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else "."))
