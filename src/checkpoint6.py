"""Run Checkpoint 6 acceptance checks on the TLC pipeline and one raw snapshot."""
import argparse
import csv
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from src.checkpoint5 import run as pipeline
from src.pipeline_tlc import DEFAULT_MANIFEST, DEFAULT_ZONES, ROOT, validate_manifest


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def fixture(path):
    path.mkdir(parents=True)
    raw = path / "yellow_tripdata_2025-01.parquet"
    pq.write_table(pa.table({
        "tpep_pickup_datetime": pa.array([datetime.fromisoformat(value) if value else None for value in
                                             ("2025-01-01 00:00:00", "2025-01-01 00:00:00",
                                              "2025-01-01 01:00:00", "2025-02-01 00:00:00", None)],
                                             type=pa.timestamp("us")),
        "tpep_dropoff_datetime": pa.array([datetime(2025, 1, 1, 0, 10)] * 5, type=pa.timestamp("us")),
        "PULocationID": [1, 1, 999, 1, 1],
        "trip_distance": [1.0] * 5,
        "total_amount": [10.0, 10.0, -2.0, 10.0, 10.0],
    }), raw)
    from src.pipeline_tlc import sha256
    manifest = path / "manifest.json"
    manifest.write_text(json.dumps({"dataset": "nyc_tlc_yellow", "status": "success",
                                    "destination": str(raw), "bytes": raw.stat().st_size,
                                    "sha256": sha256(raw)}), encoding="utf-8")
    zones = path / "zones.csv"
    zones.write_text("LocationID,Borough,Zone,service_zone\n1,Queens,Fixture,Fixture\n", encoding="utf-8")
    return manifest, zones


def record(rows, test_id, expected, actual, passed, evidence):
    rows.append({"test_id": test_id, "expected": expected, "actual": actual,
                 "status": "PASS" if passed else "FAIL", "evidence": str(evidence)})


def run(manifest, zones, evidence_root, output_root):
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
    dirty = bool(subprocess.run(["git", "status", "--porcelain"], cwd=ROOT, capture_output=True, text=True, check=True).stdout)
    evidence = evidence_root / run_id
    evidence.mkdir(parents=True)
    output = output_root / run_id
    output.mkdir(parents=True)
    log_path = evidence / "run-log.jsonl"
    rows = []

    def logged(label, fn):
        started = time.perf_counter()
        try:
            result = fn()
        except Exception as exc:
            event = {"run_id": run_id, "timestamp_utc": utc_now(), "stage": label,
                     "commit": commit, "working_tree_dirty": dirty, "status": "FAILED",
                     "elapsed_seconds": round(time.perf_counter() - started, 3),
                     "error": f"{type(exc).__name__}: {exc}"}
            with log_path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(event, ensure_ascii=False) + "\n")
            raise
        event = {"run_id": run_id, "timestamp_utc": utc_now(), "stage": label,
                 "commit": commit, "working_tree_dirty": dirty, "status": "SUCCESS",
                 "elapsed_seconds": round(time.perf_counter() - started, 3),
                 "snapshot_sha256": result.get("raw_sha256"), "input_rows": result.get("raw_input_rows"),
                 "silver_rows": result.get("silver_rows"), "gold_rows": result.get("gold_rows")}
        with log_path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(event, ensure_ascii=False) + "\n")
        return result

    fixture_manifest, fixture_zones = fixture(output / "fixture")
    first = logged("fixture_run1", lambda: pipeline(fixture_manifest, fixture_zones, output / "fixture_outputs"))
    first_output = next((output / "fixture_outputs").rglob("quality.json")).parent
    (evidence / "fixture-run1.json").write_bytes((first_output / "quality.json").read_bytes())
    (evidence / "fixture-serving.json").write_bytes((first_output / "serving.json").read_bytes())
    silver = pq.read_table(first_output / "silver/part-00000.parquet").to_pylist()
    gold = pq.read_table(first_output / "gold/part-00000.parquet").to_pylist()
    serving = json.loads((first_output / "serving.json").read_text(encoding="utf-8"))["rows"]
    record(rows, "T01", "Silver 3; Gold 2 groups; serving Queens 2, Unknown 1",
           f"Silver {len(silver)}; Gold {len(gold)}; serving {serving}",
           len(silver) == 3 and len(gold) == 2 and
           sorted((r["pickup_borough"], r["trip_count"]) for r in serving) ==
           [("Queens", 2), ("Unknown (unmatched key)", 1)], "fixture-serving.json")
    record(rows, "T02", "One negative optional amount flagged, unmatched zone retained; one null and one out-of-scope pickup excluded",
           f"flags {sum(bool(r['invalid_amount']) for r in silver)}; unmatched {sum(r['zone_status'] == 'unmatched' for r in silver)}; null {first['invalid_pickup_rows']}; outside {first['out_of_scope_rows']}",
           sum(bool(r["invalid_amount"]) for r in silver) == 1 and
           sum(r["zone_status"] == "unmatched" for r in silver) == 1 and
           first["invalid_pickup_rows"] == first["out_of_scope_rows"] == 1,
           "fixture-run1.json")
    record(rows, "T03", "5 raw = 1 null + 1 outside + 3 Silver = sum Gold; unique Gold grain",
           f"raw {first['raw_input_rows']}; Silver {first['silver_rows']}; sum Gold {sum(r['trip_count'] for r in gold)}",
           first["raw_input_rows"] == 5 and first["silver_rows"] == 3 and
           sum(r["trip_count"] for r in gold) == 3 and len({(r["pickup_date"], r["pickup_hour"], r["pickup_borough"]) for r in gold}) == 2,
           "fixture-run1.json")
    record(rows, "T04", "Silver and Gold logical equality on second build",
           f"Silver {first['silver_rerun_equal']}; Gold {first['gold_rerun_equal']}",
           first["silver_rerun_equal"] and first["gold_rerun_equal"], "fixture-run1.json")
    missing = output / "missing" / "manifest.json"
    try:
        logged("fault_missing_manifest", lambda: pipeline(missing, fixture_zones, output / "fault_output"))
        fault = False
    except FileNotFoundError:
        fault = not (output / "fault_output").exists()
    record(rows, "T05", "Missing manifest fails clearly; no new output", f"error logged; no output={fault}", fault, "run-log.jsonl")
    second = logged("fixture_recovery", lambda: pipeline(fixture_manifest, fixture_zones, output / "recovery_outputs"))
    second_output = next((output / "recovery_outputs").rglob("quality.json")).parent
    (evidence / "fixture-recovery.json").write_bytes((second_output / "quality.json").read_bytes())
    recovered = pq.read_table(second_output / "gold/part-00000.parquet").to_pylist()
    record(rows, "T06", "Recovered Gold equals T01 by grain/key/value", f"equal={sorted(map(str, gold)) == sorted(map(str, recovered))}",
           sorted(map(str, gold)) == sorted(map(str, recovered)) and second["serving_equal"], "fixture-recovery.json")

    full = logged("full_snapshot", lambda: pipeline(manifest, zones, output / "full_outputs"))
    full_output = next((output / "full_outputs").rglob("quality.json")).parent
    full_ok = (full["raw_input_rows"] == 3475226 and full["silver_rows"] == 3475204 and
               full["gold_rows"] == 4652 and full["gold_trip_count"] == 3475204 and
               full["silver_rerun_equal"] and full["gold_rerun_equal"] and full["serving_equal"])
    (evidence / "full-run.json").write_text(json.dumps({"run_id": run_id, "commit": commit,
        "working_tree_dirty": dirty, "input_manifest": str(Path(manifest).resolve()),
        "output": str(full_output), "quality": full, "matches_checkpoint3_full_counts": full_ok,
        "timestamp_utc": utc_now()}, indent=2, ensure_ascii=False), encoding="utf-8")
    (evidence / "benchmark.csv").write_bytes((full_output / "benchmark.csv").read_bytes())
    (evidence / "serving.json").write_bytes((full_output / "serving.json").read_bytes())
    with (evidence / "test-results.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=["test_id", "expected", "actual", "status", "evidence"])
        writer.writeheader()
        writer.writerows(rows)
    summary = {"run_id": run_id, "tests": {r["test_id"]: r["status"] for r in rows},
               "full_snapshot_matches_prior_evidence": full_ok, "evidence": str(evidence)}
    print(json.dumps(summary, ensure_ascii=False))
    if not all(r["status"] == "PASS" for r in rows) or not full_ok:
        raise SystemExit(1)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--zones", type=Path, default=DEFAULT_ZONES)
    parser.add_argument("--evidence", type=Path, default=ROOT / "evidence/checkpoint6")
    parser.add_argument("--output", type=Path, default=ROOT / "data/processed/checkpoint6")
    args = parser.parse_args()
    run(args.manifest, args.zones, args.evidence, args.output)
