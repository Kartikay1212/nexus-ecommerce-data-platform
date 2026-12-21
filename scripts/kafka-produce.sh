#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
PYTHON="${NEXUS_PYTHON:-.venv/bin/python}"
if [[ ! -x "$PYTHON" ]]; then
  echo "Create .venv and install requirements-streaming.txt first." >&2
  exit 1
fi
"$PYTHON" -m nexus.streaming --bootstrap "${NEXUS_KAFKA_BOOTSTRAP:-127.0.0.1:9092}" produce --count "${1:-10}"
