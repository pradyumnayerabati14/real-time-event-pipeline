"""
Report on one generator run: did every event land exactly once, how fast, how late?

Compares the generator's manifest (runs/<run_id>/: the event IDs Pub/Sub confirmed)
with what is in BigQuery for that run_id, and reports:

  * Accounting  - published vs. landed, raw duplicates, duplicates after dedup, lost.
  * Throughput  - sustained rows/sec (steady-state middle of the run) and peak 1s.
  * Latency     - event_timestamp -> processed_at, p50/p95/p99/max (ms).

Usage:
    python scripts/run_report.py --run-id lt-1000
    python scripts/run_report.py --run-id killtest-1 --wait     # poll until drained

Costs: a handful of small queries, each scanning only the run's day partition.
"""

import argparse
import json
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common import config  # noqa: E402


def load_manifest(run_dir: Path):
    summary_path = run_dir / "summary.json"
    if not summary_path.exists():
        sys.exit(f"No {summary_path}. Did the generator finish (it writes this on exit)?")
    summary = json.loads(summary_path.read_text())
    ids = set()
    for f in sorted(run_dir.glob("published-*.txt")):
        ids.update(line for line in f.read_text().splitlines() if line)
    return summary, ids


def query(bq, sql: str, params: dict):
    from google.cloud import bigquery

    qp = []
    for name, value in params.items():
        if isinstance(value, datetime):
            qp.append(bigquery.ScalarQueryParameter(name, "TIMESTAMP", value))
        elif isinstance(value, float):
            qp.append(bigquery.ScalarQueryParameter(name, "FLOAT64", value))
        else:
            qp.append(bigquery.ScalarQueryParameter(name, "STRING", value))
    job = bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=qp))
    return list(job.result())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--runs-dir", default="runs")
    ap.add_argument("--wait", action="store_true", help="Poll until every published event has landed (or stalls).")
    ap.add_argument("--wait-timeout", type=int, default=600, help="Max seconds to wait with --wait.")
    ap.add_argument("--trim", type=float, default=0.1,
                    help="Fraction of the run window to drop at each end for steady-state stats.")
    args = ap.parse_args()

    from google.cloud import bigquery

    run_dir = Path(args.runs_dir) / args.run_id
    summary, published_ids = load_manifest(run_dir)
    bq = bigquery.Client(project=config.PROJECT_ID)
    table, view = config.table_id(), config.dedup_view_id()

    # Partition pruning window: the run's event times, padded.
    lo = datetime.fromisoformat(summary["started_at"]) - timedelta(minutes=5)
    hi = datetime.fromisoformat(summary["finished_at"]) + timedelta(minutes=5)
    base = {"run_id": args.run_id, "lo": lo, "hi": hi}
    where = "run_id = @run_id AND event_timestamp BETWEEN @lo AND @hi"

    def counts():
        raw = query(bq, f"SELECT COUNT(*) n, COUNT(DISTINCT event_id) d FROM `{table}` WHERE {where}", base)[0]
        ded = query(bq, f"SELECT COUNT(*) n, COUNT(DISTINCT event_id) d FROM `{view}` WHERE {where}", base)[0]
        return raw.n, raw.d, ded.n, ded.d

    expected = len(published_ids)
    raw_rows, raw_distinct, dedup_rows, dedup_distinct = counts()
    if args.wait:
        deadline, last, stalled = time.time() + args.wait_timeout, None, 0
        while raw_distinct < expected and time.time() < deadline and stalled < 12:  # give up after 2 min with no progress
            print(f"  waiting: {raw_distinct}/{expected} events landed...", flush=True)
            time.sleep(10)
            raw_rows, raw_distinct, dedup_rows, dedup_distinct = counts()
            stalled = stalled + 1 if raw_distinct == last else 0
            last = raw_distinct

    missing, unexpected = [], []
    if raw_distinct != expected:
        landed = {r.event_id for r in query(bq, f"SELECT DISTINCT event_id FROM `{table}` WHERE {where}", base)}
        missing = sorted(published_ids - landed)
        unexpected = sorted(landed - published_ids)

    # Throughput: rows per second of processed_at, over the deduped rows.
    per_sec = query(bq, f"""
        SELECT TIMESTAMP_TRUNC(processed_at, SECOND) s, COUNT(*) n
        FROM `{view}` WHERE {where} GROUP BY s ORDER BY s""", base)
    if not per_sec:
        sys.exit("No rows in BigQuery for this run yet.")
    t0, t1 = per_sec[0].s, per_sec[-1].s
    span = max((t1 - t0).total_seconds() + 1, 1)
    s_lo = t0 + timedelta(seconds=span * args.trim)
    s_hi = t1 - timedelta(seconds=span * args.trim)
    steady = [r for r in per_sec if s_lo <= r.s <= s_hi] or per_sec
    steady_span = max((steady[-1].s - steady[0].s).total_seconds() + 1, 1)
    sustained = sum(r.n for r in steady) / steady_span
    peak = max(r.n for r in per_sec)

    lat = query(bq, f"""
        SELECT APPROX_QUANTILES(ms, 1000) q, MAX(ms) mx, COUNT(*) n FROM (
          SELECT TIMESTAMP_DIFF(processed_at, event_timestamp, MILLISECOND) ms
          FROM `{view}` WHERE {where} AND processed_at BETWEEN @s_lo AND @s_hi)""",
        {**base, "s_lo": steady[0].s, "s_hi": steady[-1].s + timedelta(seconds=1)})[0]
    q = lat.q or [0] * 1001

    lost = len(missing)
    report = f"""### Run `{args.run_id}`

| Accounting | |
|---|---|
| Valid events published (confirmed by Pub/Sub) | {expected:,} |
| Invalid events published (should be dead-lettered) | {summary['published_invalid']:,} |
| Publish failures / unconfirmed | {summary['failed']:,} / {summary.get('unconfirmed', 0):,} |
| Rows in raw table | {raw_rows:,} |
| Duplicate rows in raw table (redeliveries) | {raw_rows - raw_distinct:,} |
| Rows in dedup view | {dedup_rows:,} |
| Duplicates in dedup view | {dedup_rows - dedup_distinct:,} |
| **Lost** (published, not in BigQuery) | **{lost:,}** |
| Unexpected IDs (in BigQuery, not in manifest) | {len(unexpected):,} |

| Performance | |
|---|---|
| Generator publish rate (offered load) | {summary.get('publish_rate_per_s') or 0:,} events/s ({summary['processes']} process{'es' if summary['processes'] != 1 else ''}) |
| Sustained processing rate (middle {100 - 200 * args.trim:.0f}% of run) | {sustained:,.0f} rows/s |
| Peak 1-second processing rate | {peak:,} rows/s |
| Processing window | {t0:%H:%M:%S} to {t1:%H:%M:%S} UTC ({span:.0f}s) |
| Latency p50 / p95 / p99 (event_timestamp to processed_at) | {q[500]:,} / {q[950]:,} / {q[990]:,} ms |
| Latency max (steady-state window) | {lat.mx or 0:,} ms |
"""
    if missing:
        report += f"\nFirst missing IDs: {', '.join(missing[:10])}\n"
    print(report)
    (run_dir / "report.md").write_text(report)
    print(f"(saved to {run_dir / 'report.md'})")


if __name__ == "__main__":
    main()
