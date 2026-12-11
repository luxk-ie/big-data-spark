"""Checkpoint 5 storage and serving for one verified TLC snapshot."""
import argparse
import csv
import json
import platform
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

from src.pipeline_tlc import ROOT, demand, transformed, validate_manifest, validate_zones


def files(path):
    parts = [p for p in path.rglob("part-*") if p.is_file() and not p.name.endswith(".crc")]
    return {"bytes": sum(p.stat().st_size for p in parts), "files": len(parts)}


def same(left, right):
    return (not left.exceptAll(right).limit(1).count()
            and not right.exceptAll(left).limit(1).count())


def write_parquet(frame, path):
    path.mkdir()
    writer = None
    batch = []
    try:
        for row in frame.toLocalIterator():
            batch.append(row.asDict())
            if len(batch) == 50000:
                table = pa.Table.from_pylist(batch, schema=writer.schema if writer else None)
                if writer is None:
                    writer = pq.ParquetWriter(path / "part-00000.parquet", table.schema, compression="snappy")
                writer.write_table(table)
                batch.clear()
        if batch:
            table = pa.Table.from_pylist(batch, schema=writer.schema if writer else None)
            if writer is None:
                writer = pq.ParquetWriter(path / "part-00000.parquet", table.schema, compression="snappy")
            writer.write_table(table)
    finally:
        if writer:
            writer.close()


def run(manifest_path, zones_path, output_root):
    manifest, raw_path = validate_manifest(manifest_path)
    zones_path, _, zone_hash = validate_zones(zones_path)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output = Path(output_root).resolve() / f"raw_{manifest['sha256'][:12]}_zone_{zone_hash[:12]}" / run_id
    if output.exists():
        raise FileExistsError(output)
    output.mkdir(parents=True)
    spark = SparkSession.builder.master("local[*]").appName("TLC Checkpoint 5").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        raw = spark.read.parquet(str(raw_path))
        facts = transformed(raw)
        zones = (spark.read.option("header", True).option("inferSchema", False).csv(str(zones_path))
                 .select(F.col("LocationID").cast("int").alias("LocationID"), "Borough"))
        joined, _ = demand(facts, zones)
        silver_source = (joined.withColumn("pickup_date", F.to_date("pickup"))
                         .withColumn("pickup_hour", F.hour("pickup"))
                         .select("pickup", "dropoff", "pickup_date", "pickup_hour", "pickup_location_id",
                                 "pickup_borough", "zone_status", "trip_distance", "total_amount",
                                 "invalid_dropoff", "invalid_distance", "invalid_amount"))
        silver_path = output / "silver"
        write_parquet(silver_source, silver_path)
        silver = spark.read.parquet(str(silver_path / "part-00000.parquet"))
        gold_path = output / "gold"
        gold_source = (silver.groupBy("pickup_date", "pickup_hour", "pickup_borough")
                       .agg(F.count("*").alias("trip_count")))
        write_parquet(gold_source, gold_path)
        gold = spark.read.parquet(str(gold_path / "part-00000.parquet"))
        raw_count = raw.count()
        invalid_pickup = facts.filter(F.col("pickup").isNull()).count()
        out_of_scope = facts.filter(F.col("pickup").isNotNull() & ~F.col("in_scope")).count()
        accepted = silver.count()
        assert raw_count == invalid_pickup + out_of_scope + accepted
        assert gold.groupBy("pickup_date", "pickup_hour", "pickup_borough").count().filter("count > 1").limit(1).count() == 0
        assert gold.agg(F.sum("trip_count")).first()[0] == accepted
        assert silver.filter(F.col("pickup_date").isNull() | F.col("pickup_hour").isNull()).limit(1).count() == 0
        gold.createOrReplaceTempView("pickup_demand")
        sql = """SELECT pickup_borough, SUM(trip_count) AS trip_count
                 FROM pickup_demand WHERE pickup_date = DATE '2025-01-01'
                 GROUP BY pickup_borough ORDER BY trip_count DESC, pickup_borough LIMIT 10"""
        served = spark.sql(sql)
        expected = (silver.filter(F.col("pickup_date") == F.lit("2025-01-01").cast("date"))
                    .groupBy("pickup_borough").agg(F.count("*").alias("trip_count"))
                    .orderBy(F.desc("trip_count"), "pickup_borough").limit(10))
        assert served.collect() == expected.collect()
        (output / "serving.json").write_text(json.dumps({"sql": sql, "snapshot_sha256": manifest["sha256"],
            "rows": [r.asDict() for r in served.collect()]}, indent=2), encoding="utf-8")
        # Re-evaluate the transformation from raw into a second Silver snapshot.
        silver_rerun_path = output / "silver_rerun"
        write_parquet(silver_source, silver_rerun_path)
        silver_rerun = spark.read.parquet(str(silver_rerun_path / "part-00000.parquet"))
        assert same(silver, silver_rerun)
        rerun_path = output / "gold_rerun"
        write_parquet(silver_rerun.groupBy("pickup_date", "pickup_hour", "pickup_borough")
                      .agg(F.count("*").alias("trip_count")), rerun_path)
        assert same(gold, spark.read.parquet(str(rerun_path / "part-00000.parquet")))
        csv_path = output / "benchmark_csv"
        parquet_path = output / "benchmark_parquet"
        csv_path.mkdir()
        with (csv_path / "part-00000.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(silver.columns)
            for batch in pq.ParquetFile(silver_path / "part-00000.parquet").iter_batches(batch_size=50000):
                for row in batch.to_pylist():
                    writer.writerow([row[column] for column in silver.columns])
        parquet_path.mkdir()
        shutil.copyfile(silver_path / "part-00000.parquet", parquet_path / "part-00000.parquet")
        schema = silver.schema
        paths = {"csv": csv_path, "parquet": parquet_path}
        def query(kind):
            frame = (spark.read.schema(schema).option("header", True).csv(str(paths[kind] / "part-00000.csv")) if kind == "csv"
                     else spark.read.parquet(str(paths[kind] / "part-00000.parquet")))
            return (frame.filter(F.col("pickup_date") == F.lit("2025-01-01").cast("date"))
                    .groupBy("pickup_borough").agg(F.count("*").alias("trip_count"))
                    .orderBy(F.desc("trip_count"), "pickup_borough").limit(10))
        reference = expected.collect()
        for kind in paths:
            assert query(kind).collect() == reference  # warm-up and correctness
            (output / f"plan_{kind}.txt").write_text(spark._jvm.PythonSQLUtils.explainString(
                query(kind)._jdf.queryExecution(), "formatted"), encoding="utf-8")
        measures = []
        for round_number in range(3):
            for kind in (list(paths) if round_number % 2 == 0 else list(reversed(paths))):
                spark.catalog.clearCache()
                started = time.perf_counter()
                result = query(kind).collect()
                seconds = time.perf_counter() - started
                assert result == reference
                measures.append({"format": kind, "round": round_number + 1, "seconds": round(seconds, 6), **files(paths[kind])})
        with (output / "benchmark.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=measures[0].keys())
            writer.writeheader()
            writer.writerows(measures)
        quality = {"status": "VERIFIED", "manifest": str(Path(manifest_path).resolve()),
                   "raw_sha256": manifest["sha256"], "lookup_sha256": zone_hash,
                   "raw_input_rows": raw_count, "invalid_pickup_rows": invalid_pickup,
                   "out_of_scope_rows": out_of_scope, "silver_rows": accepted,
                   "gold_rows": gold.count(), "gold_trip_count": accepted,
                   "silver_rerun_equal": True, "gold_rerun_equal": True, "serving_equal": True,
                   "silver_schema": schema.jsonValue(), "gold_schema": gold.schema.jsonValue(),
                   "silver_layout": files(silver_path), "gold_layout": files(gold_path),
                   "benchmark": {kind: {**files(path), "median_seconds": median(m["seconds"] for m in measures if m["format"] == kind)}
                                 for kind, path in paths.items()},
                   "environment": {"spark": spark.version, "python": platform.python_version(),
                                   "master": spark.sparkContext.master, "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                                   "csv_codec": "none", "parquet_codec": "snappy", "cache": "clearCache before each action",
                                   "limit": "Local mode; OS cache uncontrolled; codecs differ."}}
        (output / "quality.json").write_text(json.dumps(quality, indent=2), encoding="utf-8")
        print(json.dumps({"output": str(output), "quality": quality}, ensure_ascii=False))
        return quality
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--zones", type=Path, default=ROOT / "data/reference/taxi_zone_lookup.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "data/processed/checkpoint5")
    args = parser.parse_args()
    run(args.manifest, args.zones, args.output)
