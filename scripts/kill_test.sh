#!/usr/bin/env bash
# Failure test: crash the processor mid-run with SIGKILL (no chance to flush or
# ack), restart it, and prove that every published event landed in BigQuery
# exactly once (after dedup), with none lost.
#
# Runs in Cloud Shell with the subscription in PULL mode (bash deploy/use_pull.sh).
#
#   bash scripts/kill_test.sh
#   COUNT=60000 RATE=500 KILL_AFTER=40 DOWN_FOR=30 bash scripts/kill_test.sh
#
# Free-tier footprint at defaults: 30,000 events, ~0.05 GB of Pub/Sub, a few queries.
set -euo pipefail
cd "$(dirname "$0")/.."

COUNT="${COUNT:-30000}"        # events to publish
RATE="${RATE:-300}"            # events/sec (so the run lasts ~100 s)
KILL_AFTER="${KILL_AFTER:-30}" # seconds into the run to kill -9 the processor
DOWN_FOR="${DOWN_FOR:-20}"     # seconds the processor stays dead (backlog builds up)
RUN_ID="${RUN_ID:-killtest-$(date -u +%Y%m%d-%H%M%S)}"
LOG_DIR="runs/${RUN_ID}"
mkdir -p "$LOG_DIR"

PY="${PYTHON:-python3}"
cleanup() { [[ -n "${P2:-}" ]] && kill -TERM "$P2" 2>/dev/null || true; }
trap cleanup EXIT

echo "== [$RUN_ID] starting processor #1"
$PY -m src.processor.main >"$LOG_DIR/processor-1.log" 2>&1 &
P1=$!
sleep 8
if ! kill -0 "$P1" 2>/dev/null; then
  echo "processor #1 exited early:"; cat "$LOG_DIR/processor-1.log"; exit 1
fi

echo "== publishing $COUNT events at $RATE/s"
$PY -m src.generator.main --count "$COUNT" --rate "$RATE" --run-id "$RUN_ID" --quiet \
  >"$LOG_DIR/generator.log" 2>&1 &
G=$!

sleep "$KILL_AFTER"
echo "== kill -9 processor #1 (pid $P1): buffered, unacked events are abandoned"
kill -9 "$P1"
wait "$P1" 2>/dev/null || true
grep -E "written|rows/s" "$LOG_DIR/processor-1.log" | tail -2 || true

echo "== processor down for ${DOWN_FOR}s (events pile up in the subscription)"
sleep "$DOWN_FOR"

echo "== starting processor #2"
$PY -m src.processor.main >"$LOG_DIR/processor-2.log" 2>&1 &
P2=$!

wait "$G"
echo "== generator finished:"
cat "$LOG_DIR/generator.log" | tail -15

echo "== waiting for the backlog to drain, then checking BigQuery"
$PY scripts/run_report.py --run-id "$RUN_ID" --wait

echo "== stopping processor #2 gracefully (SIGTERM)"
kill -TERM "$P2"; wait "$P2" 2>/dev/null || true; P2=""
tail -1 "$LOG_DIR/processor-2.log"
echo "Logs and report: $LOG_DIR/"
