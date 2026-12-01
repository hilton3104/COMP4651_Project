"""Summarise Spark event logs: tasks per stage.

Evidence for the E3 claim that the plan collapses to few tasks. Run the probe
with SPARK_EVENTLOG_DIR set, then:

    python bench/pandasVsSpark/eventlog_summary.py <dir> [<dir> ...]
"""

import glob
import json
import os
import sys


def summary(path):
    events = [json.loads(line) for line in open(path)]
    stages = [e for e in events if e["Event"] == "SparkListenerStageCompleted"]
    env = [e for e in events if e["Event"] == "SparkListenerEnvironmentUpdate"]
    props = env[0]["Spark Properties"] if env else {}
    print(f"\n{os.path.basename(path)}")
    print(f"  spark.master            {props.get('spark.master')}")
    print(f"  adaptive.enabled        {props.get('spark.sql.adaptive.enabled', '(default true)')}")
    print(f"  shuffle.partitions      {props.get('spark.sql.shuffle.partitions')}")
    for stage in stages:
        info = stage["Stage Info"]
        dur = (info["Completion Time"] - info["Submission Time"]) / 1000
        print(f"  {dur:6.2f}s  tasks={info['Number of Tasks']:3}  {info['Stage Name'][:60]}")


def main():
    roots = sys.argv[1:]
    if not roots:
        roots = [os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results", "eventlogs")]
    for root in roots:
        for path in sorted(glob.glob(os.path.join(root, "**", "local-*"), recursive=True)):
            summary(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
