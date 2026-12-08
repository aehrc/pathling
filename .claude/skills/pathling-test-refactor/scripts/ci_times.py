# /// script
# requires-python = ">=3.10"
# ///
"""Report how long each job and step of a GitHub Actions workflow takes.

Takes the most recent successful runs of a workflow and prints the median,
minimum and maximum duration of each job, with the steps that take 30 seconds or
more. A job that is skipped in a run, because the run did not touch its paths,
is left out of that run. The spread between the minimum and maximum is the
run-to-run noise that any claimed improvement has to exceed. Each job is printed
with the IDs of the most recent run it ran in and of the job within that run, for
`gh run view --job <job-id> --log` and `gh run download <run-id>`.

Requires the GitHub CLI, run from within the repository.

Usage:
    uv run ci_times.py [--workflow test.yml] [--limit 10] [--branch BRANCH]

Author: John Grimes
"""

import argparse
import json
import subprocess
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from statistics import median

MIN_STEP_SECONDS = 30


def gh(*args: str) -> object:
    """Run a GitHub CLI command and return its parsed JSON output."""
    result = subprocess.run(["gh", *args], check=True, capture_output=True, text=True)
    return json.loads(result.stdout)


def seconds(item: dict) -> float | None:
    """Return the duration of a job or step, or None if it did not complete."""
    if not item.get("startedAt") or not item.get("completedAt"):
        return None
    start = datetime.fromisoformat(item["startedAt"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(item["completedAt"].replace("Z", "+00:00"))
    return (end - start).total_seconds()


def spread(durations: list[float]) -> str:
    """Format the median, minimum, maximum and count of some durations."""
    return (
        f"{median(durations):>8.0f} {min(durations):>6.0f} {max(durations):>6.0f} "
        f"{len(durations):>5}"
    )


def main() -> None:
    """Fetch the runs and print the duration of each job and step."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--workflow", default="test.yml")
    parser.add_argument("--limit", type=int, default=10, help="runs to sample")
    parser.add_argument("--branch", help="only runs of this branch")
    args = parser.parse_args()

    query = ["run", "list", "--workflow", args.workflow, "--status", "success"]
    query += ["--limit", str(args.limit), "--json", "databaseId"]
    if args.branch:
        query += ["--branch", args.branch]
    run_ids = [str(run["databaseId"]) for run in gh(*query)]
    if not run_ids:
        parser.exit(1, "No successful runs found.\n")

    with ThreadPoolExecutor(max_workers=8) as pool:
        runs = pool.map(
            lambda run_id: gh("run", "view", run_id, "--json", "jobs"), run_ids
        )

    jobs: dict[str, list[float]] = defaultdict(list)
    steps: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    # The runs are listed newest first, so the first sighting of a job is its latest.
    latest: dict[str, str] = {}
    for run_id, run in zip(run_ids, runs, strict=True):
        for job in run["jobs"]:
            duration = seconds(job)
            if job.get("conclusion") != "success" or duration is None:
                continue
            jobs[job["name"]].append(duration)
            latest.setdefault(job["name"], f"run {run_id}, job {job['databaseId']}")
            for step in job.get("steps", []):
                step_duration = seconds(step)
                if step_duration is not None:
                    steps[job["name"]][step["name"]].append(step_duration)

    print(f"Runs sampled: {', '.join(run_ids)}")
    print(f"\n{'median s':>8} {'min':>6} {'max':>6} {'runs':>5}  job / step")
    for name, durations in sorted(jobs.items(), key=lambda item: -median(item[1])):
        print(f"{spread(durations)}  {name} (latest: {latest[name]})")
        for step, step_durations in steps[name].items():
            if median(step_durations) >= MIN_STEP_SECONDS:
                print(f"{spread(step_durations)}    {step}")


if __name__ == "__main__":
    main()
