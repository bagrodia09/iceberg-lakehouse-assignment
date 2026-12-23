#!/usr/bin/env bash
# Runs the POC inside WSL Ubuntu. Add --auto to run without pauses.
# Spark's own log chatter goes to ~/iceberg-demo/last_run.log so the screen stays clean.
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG="$HOME/iceberg-demo/last_run.log"
export SPARK_LOCAL_IP=127.0.0.1

"$HOME/iceberg-demo/.venv/bin/python" "$HERE/iceberg_lakehouse_poc.py" "$@" 2>"$LOG"
status=$?
if [ $status -ne 0 ]; then
  echo
  echo "The demo stopped with an error. Last lines of $LOG:"
  tail -n 15 "$LOG"
fi
exit $status
