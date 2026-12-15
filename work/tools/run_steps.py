"""
run_steps.py - run several pipeline jobs one after another inside ONE Spark session.

Used by run_pipeline.sh:  spark-submit run_steps.py "02_build_curated.py --month 2026-03" "04_apply_corrections.py --month 2026-03" ...

Each spark-submit starts a new Java process, loads Spark and Iceberg and opens a new session,
about 15-20 s each time, plus the time to shut it down. Running the jobs in one session pays
that once. The jobs themselves are unchanged and can still be run on their own: their
spark.stop() is skipped here and the session is stopped once at the end.
A job that fails (or ends with SystemExit, like a failed reconciliation) stops the run.
"""
import os
import runpy
import shlex
import sys

JOBS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
sys.path.insert(0, JOBS)                       # so every job's "import common as C" works

from pyspark.sql import SparkSession           # noqa: E402

real_stop = SparkSession.stop
SparkSession.stop = lambda self: None          # jobs call spark.stop(); keep the session for the next job

try:
    for step in sys.argv[1:]:
        script, *args = shlex.split(step)      # "04_apply_corrections.py --month 2026-03"
        sys.argv = [script, *args]             # what the job's argparse will read
        print(f"=== {step}", flush=True)
        runpy.run_path(os.path.join(JOBS, script), run_name="__main__")
finally:
    active = SparkSession.getActiveSession()
    if active is not None:
        real_stop(active)                      # one clean shutdown at the very end
