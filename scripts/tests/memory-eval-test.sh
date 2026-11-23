#!/usr/bin/env bash
# Unit tests of the memory eval harness (scripts/memory_eval). No network:
# the model gateway and Daimyo are faked.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -m unittest memory_eval.test_memory_eval
