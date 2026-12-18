#!/usr/bin/env bash
# One-time setup for running everything from a local .venv (no Docker for Python/Spark):
#   - .venv with pyspark 3.5.3 + kafka-python (Python 3.9+; 3.9-3.11 recommended for pyspark 3.5)
#   - a project-local Java 17 in .jdk/ (only if no Java is installed) -- nothing is installed system-wide
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python3}"
[ -d .venv ] || "$PY" -m venv .venv
.venv/bin/pip install -q --upgrade pip
.venv/bin/pip install -q -r requirements.txt
if ! /usr/libexec/java_home -v 17 >/dev/null 2>&1 && ! java -version >/dev/null 2>&1 && [ ! -d .jdk ]; then
  arch=$(uname -m); [ "$arch" = arm64 ] && arch=aarch64; [ "$arch" = x86_64 ] && arch=x64
  os=$([ "$(uname)" = Darwin ] && echo mac || echo linux)
  echo "Downloading Temurin JDK 17 ($os/$arch) into .jdk/ ..."
  mkdir -p .jdk
  curl -fsSL "https://api.adoptium.net/v3/binary/latest/17/ga/$os/$arch/jdk/hotspot/normal/eclipse" | tar -xz -C .jdk --strip-components=1
fi
echo "Done. Run things with ./scripts/local.sh <script> [args]"
