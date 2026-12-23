#!/usr/bin/env bash
# One-time setup inside WSL Ubuntu: a Python virtual environment with PySpark.
# Java 17 must already be installed (sudo apt-get install -y openjdk-17-jre-headless python3-venv).
set -euo pipefail

DEMO_HOME="$HOME/iceberg-demo"
mkdir -p "$DEMO_HOME"

if [ ! -x "$DEMO_HOME/.venv/bin/python" ]; then
  python3 -m venv "$DEMO_HOME/.venv"
fi

"$DEMO_HOME/.venv/bin/python" -m pip install --quiet --upgrade pip
"$DEMO_HOME/.venv/bin/python" -m pip install --quiet "pyspark==4.1.4"

"$DEMO_HOME/.venv/bin/python" -c "import pyspark; print('pyspark', pyspark.__version__, 'ready')"
java -version 2>&1 | head -1
