#!/usr/bin/env bash
# Experiment 1 matrix: {normal link, throttled 4 Mbit link} x {async, semisync} x 3 trials
set -euo pipefail
cd "$(dirname "$0")/.."
python3 experiments/exp1_failover.py --modes async,semisync --trials 3 --out results/exp1_normal.json
python3 experiments/exp1_failover.py --modes async,semisync --trials 3 --link-mbit 4 --out results/exp1_throttled.json
