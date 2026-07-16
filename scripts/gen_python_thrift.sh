#!/usr/bin/env bash
# Generates Python Thrift bindings from the IDL in thrift/ into both
# producer/ (needs Event) and service/ (needs Event + AnalyticsService).
#
# Requires the `thrift` compiler (v0.18+) on PATH:
#   macOS:  brew install thrift
#   Ubuntu: apt-get install thrift-compiler
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "Generating Python bindings for producer/..."
thrift --gen py -out "$ROOT/producer" "$ROOT/thrift/event.thrift"

echo "Generating Python bindings for service/..."
thrift --gen py -out "$ROOT/service" "$ROOT/thrift/event.thrift"
thrift --gen py -out "$ROOT/service" "$ROOT/thrift/analytics_service.thrift"

echo "Done. Generated packages live under */gen-py, add that to PYTHONPATH"
echo "or move/symlink the 'analytics' package into place as needed."
