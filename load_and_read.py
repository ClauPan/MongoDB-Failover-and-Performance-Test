"""
Usage:
  python load_and_read.py [--create] [--freq SECONDS] [--volume N] [--csv PATH]
                          [--write-csv PATH] [--url BASE_URL] [--max-requests N]

  --create       Delete all existing shows and reload ALL records from --csv into MongoDB.
  --freq         Seconds to wait between batches (default: 1.0).
  --volume       Concurrent requests per batch (default: 10).
  --csv          CSV loaded into MongoDB on --create (default: imdb_data_cleaned.csv).
  --write-csv    CSV used as the write pool during the benchmark loop
                 (default: imdb_data_cleaned_2.csv).
  --url          Base URL of the Flask API (default: http://localhost:5000).
  --max-requests Total requests before stopping and generating the report (default: 1000).

~30% of each batch are POST (write) requests drawn from --write-csv; ~70% are GET reads.
After the run, a benchmark HTML chart and raw CSV are written to disk.
"""

import argparse
import csv
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def int_or_none(value):
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


def float_or_none(value):
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def load_csv(path):
    """Return a list of dicts ready to POST to the API."""
    shows = []
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            show = {
                "showid":        row["showid"].strip(),
                "title":         row["title"].strip(),
                "type":          row["type"].strip(),
                "releaseyear":   int_or_none(row.get("releaseyear")),
                "endyear":       int_or_none(row.get("endyear")),
                "duration":      row.get("duration", "").strip() or None,
                "genres":        row.get("genres", "").strip() or None,
                "cast":          row.get("cast", "").strip() or None,
                "imdbrating":    float_or_none(row.get("imdbrating")),
                "numvotes":      int_or_none(row.get("numvotes")),
                "popularityrank": int_or_none(row.get("popularityrank")),
                "isadult":       int_or_none(row.get("isadult")),
                "url":           row.get("url", "").strip() or None,
            }
            # Remove None values so the API doesn't receive null for missing fields
            show = {k: v for k, v in show.items() if v is not None}
            shows.append(show)
    return shows


# ---------------------------------------------------------------------------
# Create flow
# ---------------------------------------------------------------------------

def delete_all_shows(base_url):
    print("Fetching existing shows to delete...")
    try:
        resp = requests.get(f"{base_url}/shows", timeout=30)
        resp.raise_for_status()
    except requests.RequestException as e:
        print(f"  ERROR fetching shows: {e}")
        sys.exit(1)

    shows = resp.json()
    if not shows:
        print("  No existing shows found.")
        return

    print(f"  Deleting {len(shows)} show(s)...")
    deleted = 0
    errors = 0
    for show in shows:
        showid = show.get("showid")
        try:
            d = requests.delete(f"{base_url}/shows/{showid}", timeout=10)
            if d.status_code == 200:
                deleted += 1
            else:
                print(f"  WARN: DELETE {showid} -> {d.status_code} {d.text}")
                errors += 1
        except requests.RequestException as e:
            print(f"  ERROR deleting {showid}: {e}")
            errors += 1

    print(f"  Deleted {deleted} show(s), {errors} error(s).")


def create_shows(base_url, shows):
    total = len(shows)
    print(f"Creating {total} show(s)...")
    created = 0
    errors = 0

    for i, show in enumerate(shows, 1):
        try:
            resp = requests.post(f"{base_url}/shows", json=show, timeout=10)
            if resp.status_code == 201:
                created += 1
            else:
                print(f"  WARN [{i}/{total}] POST {show['showid']} -> {resp.status_code} {resp.text}")
                errors += 1
        except requests.RequestException as e:
            print(f"  ERROR [{i}/{total}] POST {show['showid']}: {e}")
            errors += 1

        if i % 500 == 0:
            print(f"  Progress: {i}/{total} ({created} ok, {errors} errors)")

    print(f"Done. Created {created}/{total}, {errors} error(s).")


# ---------------------------------------------------------------------------
# Continuous read flow
# ---------------------------------------------------------------------------

def single_read(base_url, showid=None):
    """Perform one GET request. Returns (status_code, elapsed_ms)."""
    url = f"{base_url}/shows/{showid}" if showid else f"{base_url}/shows"
    start = time.monotonic()
    try:
        resp = requests.get(url, timeout=10)
        elapsed = (time.monotonic() - start) * 1000
        return resp.status_code, elapsed
    except requests.RequestException:
        elapsed = (time.monotonic() - start) * 1000
        return None, elapsed


def single_write(base_url, show):
    """Perform one POST request. Returns ('W', status_code, elapsed_ms)."""
    start = time.monotonic()
    try:
        resp = requests.post(f"{base_url}/shows", json=show, timeout=10)
        elapsed = (time.monotonic() - start) * 1000
        return resp.status_code, elapsed
    except requests.RequestException:
        elapsed = (time.monotonic() - start) * 1000
        return None, elapsed


# Ratio of write slots per batch (0.0 = all reads, 1.0 = all writes)
_WRITE_RATIO = 0.3


def run_requests(base_url, show_ids, write_pool, freq, volume, max_requests):
    write_label = f", {int(_WRITE_RATIO * 100)}% writes from {len(write_pool)}-item pool" if write_pool else ""
    print(f"\nStarting — {volume} req/batch, {freq}s between batches{write_label}. Stopping after {max_requests} requests.\n")

    batch_num = 0
    total_dispatched = 0
    records = []
    write_iter = iter(write_pool)
    write_pool_exhausted = False

    with ThreadPoolExecutor(max_workers=volume) as executor:
        while total_dispatched < max_requests:
            batch_num += 1
            batch_start = time.monotonic()

            slots = min(volume, max_requests - total_dispatched)
            futures = {}
            for _ in range(slots):
                if not write_pool_exhausted and random.random() < _WRITE_RATIO:
                    show = next(write_iter, None)
                    if show is None:
                        write_pool_exhausted = True
                    else:
                        futures[executor.submit(single_write, base_url, show)] = "W"
                        continue
                showid = random.choice(show_ids) if show_ids and random.random() < 0.8 else None
                futures[executor.submit(single_read, base_url, showid)] = "R"

            total_dispatched += slots

            r_ok = r_fail = w_ok = w_fail = 0
            latencies = []
            for future in as_completed(futures):
                kind = futures[future]
                status, elapsed = future.result()
                latencies.append(elapsed)
                if kind == "R":
                    if status == 200:
                        r_ok += 1
                    else:
                        r_fail += 1
                else:
                    if status == 201:
                        w_ok += 1
                    else:
                        w_fail += 1

            avg_ms = sum(latencies) / len(latencies) if latencies else 0
            batch_elapsed = (time.monotonic() - batch_start) * 1000
            r_total = r_ok + r_fail
            w_total = w_ok + w_fail

            records.append({
                "batch":              batch_num,
                "total_requests":     total_dispatched,
                "avg_latency_ms":     avg_ms,
                "batch_wall_ms":      batch_elapsed,
                "read_success_rate":  r_ok / r_total if r_total else None,
                "write_success_rate": w_ok / w_total if w_total else None,
                "r_ok": r_ok, "r_fail": r_fail,
                "w_ok": w_ok, "w_fail": w_fail,
            })

            print(
                f"Batch {batch_num:>5} ({total_dispatched:>5}/{max_requests}) | "
                f"R {r_ok:>3} ok {r_fail:>3} fail | "
                f"W {w_ok:>3} ok {w_fail:>3} fail | "
                f"avg {avg_ms:>6.1f} ms | "
                f"batch {batch_elapsed:>6.1f} ms"
            )

            if total_dispatched < max_requests:
                sleep_for = max(0.0, freq - (time.monotonic() - batch_start))
                if sleep_for > 0:
                    time.sleep(sleep_for)

    return records


# ---------------------------------------------------------------------------
# Benchmark report
# ---------------------------------------------------------------------------

def _build_chart_html(records):
    """Return a self-contained HTML page with four Chart.js line charts."""
    import json

    batches    = [r["batch"]          for r in records]
    avg_lats   = [round(r["avg_latency_ms"], 2)  for r in records]
    wall_times = [round(r["batch_wall_ms"],  2)  for r in records]
    r_rates    = [round(r["read_success_rate"]  * 100, 1) if r["read_success_rate"]  is not None else None for r in records]
    w_rates    = [round(r["write_success_rate"] * 100, 1) if r["write_success_rate"] is not None else None for r in records]
    total_reqs = records[-1]["total_requests"]

    def chart(canvas_id, label, data, color, y_label, y_max=""):
        y_max_opt = f"max: {y_max}," if y_max != "" else ""
        return f"""
        <div class="chart-wrap">
          <canvas id="{canvas_id}"></canvas>
        </div>
        <script>
        new Chart(document.getElementById("{canvas_id}"), {{
          type: "line",
          data: {{
            labels: {json.dumps(batches)},
            datasets: [{{
              label: {json.dumps(label)},
              data: {json.dumps(data)},
              borderColor: "{color}",
              backgroundColor: "{color}22",
              pointRadius: 3,
              borderWidth: 1.5,
              spanGaps: true
            }}]
          }},
          options: {{
            responsive: true,
            plugins: {{ legend: {{ display: false }}, title: {{ display: true, text: {json.dumps(label)} }} }},
            scales: {{
              x: {{ title: {{ display: true, text: "Batch" }} }},
              y: {{ title: {{ display: true, text: {json.dumps(y_label)} }}, {y_max_opt} beginAtZero: true }}
            }}
          }}
        }});
        </script>"""

    body = (
        chart("c1", "Avg Request Latency",  avg_lats,   "#4e79a7", "ms")
        + chart("c2", "Batch Wall-Clock Time", wall_times, "#f28e2b", "ms")
        + chart("c3", "Read Success Rate",    r_rates,    "#59a14f", "%", 100)
        + chart("c4", "Write Success Rate",   w_rates,    "#e15759", "%", 100)
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Benchmark — {total_reqs} requests</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body {{ font-family: sans-serif; margin: 24px; background: #fafafa; }}
  h1   {{ font-size: 1.2rem; margin-bottom: 16px; }}
  .grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 24px; }}
  .chart-wrap {{ background: #fff; border: 1px solid #ddd; border-radius: 6px; padding: 16px; }}
</style>
</head>
<body>
<h1>Benchmark &mdash; {total_reqs} requests across {len(records)} batches</h1>
<div class="grid">
{body}
</div>
</body>
</html>"""


def generate_report(records):
    if not records:
        print("No data to report.")
        return

    total_r_ok   = sum(r["r_ok"]   for r in records)
    total_r_fail = sum(r["r_fail"] for r in records)
    total_w_ok   = sum(r["w_ok"]   for r in records)
    total_w_fail = sum(r["w_fail"] for r in records)
    total_reqs   = records[-1]["total_requests"]
    r_denom      = total_r_ok + total_r_fail
    w_denom      = total_w_ok + total_w_fail
    avg_lats     = [r["avg_latency_ms"] for r in records]
    wall_times   = [r["batch_wall_ms"]  for r in records]

    overall_r_rate   = total_r_ok / r_denom * 100 if r_denom else float("nan")
    overall_w_rate   = total_w_ok / w_denom * 100 if w_denom else float("nan")
    overall_avg_lat  = sum(avg_lats)   / len(avg_lats)
    overall_avg_wall = sum(wall_times) / len(wall_times)

    # --- Summary ---
    print("\n" + "=" * 68)
    print("BENCHMARK SUMMARY")
    print("=" * 68)
    print(f"  Total requests       : {total_reqs}")
    print(f"  Batches              : {len(records)}")
    print(f"  Avg request latency  : {overall_avg_lat:.1f} ms")
    print(f"  Avg batch wall-clock : {overall_avg_wall:.1f} ms")
    print(f"  Read  success rate   : {overall_r_rate:.1f}%  ({total_r_ok} ok / {r_denom} total)")
    print(f"  Write success rate   : {overall_w_rate:.1f}%  ({total_w_ok} ok / {w_denom} total)")
    print("=" * 68)

    # --- Per-batch table ---
    print(f"\n{'Batch':>6}  {'Req#':>6}  {'AvgLat(ms)':>10}  {'Wall(ms)':>8}  {'R%':>6}  {'W%':>6}")
    print("-" * 52)
    for r in records:
        r_pct = f"{r['read_success_rate']*100:5.1f}" if r["read_success_rate"] is not None else "  N/A"
        w_pct = f"{r['write_success_rate']*100:5.1f}" if r["write_success_rate"] is not None else "  N/A"
        print(f"{r['batch']:>6}  {r['total_requests']:>6}  {r['avg_latency_ms']:>10.1f}  {r['batch_wall_ms']:>8.1f}  {r_pct}  {w_pct}")

    timestamp = time.strftime("%Y%m%d_%H%M%S")

    # --- Raw CSV ---
    csv_path = f"benchmark_{timestamp}.csv"
    fieldnames = ["batch", "total_requests", "avg_latency_ms", "batch_wall_ms",
                  "read_success_rate", "write_success_rate", "r_ok", "r_fail", "w_ok", "w_fail"]
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)
    print(f"\nRaw data CSV: {csv_path}")

    # --- HTML charts ---
    html_path = f"benchmark_{timestamp}.html"
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(_build_chart_html(records))
    print(f"Charts HTML : {html_path}")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(description="IMDB dataset loader and benchmark tester.")
    parser.add_argument("--create", action="store_true",
                        help="Delete all existing shows and reload the first half of the CSV.")
    parser.add_argument("--freq", type=float, default=1.0,
                        help="Seconds between batches (default: 1.0).")
    parser.add_argument("--volume", type=int, default=10,
                        help="Concurrent requests per batch (default: 10).")
    parser.add_argument("--max-requests", type=int, default=1000,
                        help="Stop after this many total requests and generate report (default: 1000).")
    parser.add_argument("--csv", default="imdb_data_cleaned.csv",
                        help="CSV loaded into MongoDB on --create (default: imdb_data_cleaned.csv).")
    parser.add_argument("--write-csv", default="imdb_data_cleaned_2.csv",
                        help="CSV used as write pool during the benchmark loop (default: imdb_data_cleaned_2.csv).")
    parser.add_argument("--url", default="http://localhost:5000",
                        help="Base URL of the Flask API.")
    return parser.parse_args()


def main():
    args = parse_args()
    base_url = args.url.rstrip("/")

    write_pool = load_csv(args.write_csv)
    print(f"Write pool : {len(write_pool)} records from {args.write_csv}")

    show_ids = []

    if args.create:
        create_shows_list = load_csv(args.csv)
        print(f"Create set : {len(create_shows_list)} records from {args.csv}")
        show_ids = [s["showid"] for s in create_shows_list]
        delete_all_shows(base_url)
        create_shows(base_url, create_shows_list)
    else:
        # Discover existing show IDs from the API for targeted reads.
        print("Fetching show IDs for read targeting...")
        try:
            resp = requests.get(f"{base_url}/shows", timeout=30)
            resp.raise_for_status()
            show_ids = [s["showid"] for s in resp.json()]
            print(f"  Found {len(show_ids)} show(s).")
        except requests.RequestException as e:
            print(f"  WARN: Could not fetch show list ({e}). Will use list-all reads only.")

    try:
        records = run_requests(base_url, show_ids, write_pool, args.freq, args.volume, args.max_requests)
    except KeyboardInterrupt:
        print("\nStopped early.")
        records = []

    generate_report(records)


if __name__ == "__main__":
    main()

