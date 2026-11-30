"""Queue a run of the pipeline for one month or a range of months (picked up by the Dagster daemon).

python -m taxi_pipeline.launch                    # every partition, in ONE run
python -m taxi_pipeline.launch 2023-02            # one month
python -m taxi_pipeline.launch 2023-01 2023-02    # a range
python -m taxi_pipeline.launch --demo             # every month, capped at 100k rows (~3 min)
"""

from __future__ import annotations

import argparse
import json
import subprocess

from taxi_pipeline.partitions import MONTHLY

JOB = "taxi_trips_pipeline"


def run_tags(start: str, end: str) -> dict[str, str]:
    """Tags making a single run cover the partitions [start, end] (both inclusive)."""
    keys = MONTHLY.get_partition_keys()
    for key in (start, end):
        if key not in keys:
            raise SystemExit(f"unknown partition {key!r}, available: {keys}")
    if keys.index(start) > keys.index(end):
        raise SystemExit(f"start {start} is after end {end}")
    return {"dagster/asset_partition_range_start": start, "dagster/asset_partition_range_end": end}


def demo_config() -> dict:
    return {"ops": {"bronze_taxi_trips": {"config": {"max_rows_per_month": 100_000}}}}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("start", nargs="?", help="first month (YYYY-MM), default: first partition")
    parser.add_argument("end", nargs="?", help="last month (YYYY-MM), default: start (or last partition)")
    parser.add_argument("--demo", action="store_true", help="cap each month at 100k rows")
    args = parser.parse_args()

    keys = MONTHLY.get_partition_keys()
    start = args.start or keys[0]
    end = args.end or (args.start or keys[-1])
    cmd = ["dagster", "job", "launch", "-j", JOB, "--tags", json.dumps(run_tags(start, end))]
    if args.demo:
        cmd += ["--config-json", json.dumps(demo_config())]
    print(f"Queueing {JOB} for {start} -> {end}{' (demo: 100k rows/month)' if args.demo else ''}")
    subprocess.run(cmd, check=True)
    print("Follow the run at http://localhost:3000/runs")


if __name__ == "__main__":
    main()
