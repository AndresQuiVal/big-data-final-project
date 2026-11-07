"""
project.py
Batch pipeline over the Overture Maps buildings theme: measures how complete the
building attributes (use type, class, height, floors, name) are per building subtype
and data source, and persists the cleaned dataset and the summary to S3 as Parquet.
All transformations and actions live in spark_utils_emr.py.

Usage (EMR step / spark-submit):
    spark-submit --deploy-mode cluster \
        --conf spark.sql.files.maxPartitionBytes=536870912 \
        --py-files s3://my-bucket/src/spark_utils_emr.py \
        s3://my-bucket/src/project.py \
        --input  s3://my-bucket/data/project/buildings/ \
        --output s3://my-bucket/output/ \
        --rows 20
"""
import argparse

from spark_utils_emr import SparkUtils


def parse_args():
    parser = argparse.ArgumentParser(description="Overture buildings attribute-coverage pipeline")
    parser.add_argument("--input", required=True, help="Parquet folder with the Overture buildings subset")
    parser.add_argument("--output", required=True, help="Output prefix (s3://... or local path)")
    parser.add_argument("--rows", type=int, default=20, help="Number of sample records in the report")
    parser.add_argument("--count", action="store_true", help="Also count all input rows (full scan, slower)")
    return parser.parse_args()


def main():
    args = parse_args()
    su = SparkUtils("overture-buildings-coverage")

    output = args.output.rstrip("/")
    enriched_path = f"{output}/buildings_enriched"
    summary_path = f"{output}/coverage_summary"
    report_path = f"{output}/reports/run_report.txt"

    try:
        # Input: Overture buildings (GeoParquet)
        raw = su.spark.read.parquet(args.input)

        # Transformations (lazy)
        flat = su.flatten_buildings(raw)
        clean = su.clean_buildings(flat)
        above_ground = su.filter_above_ground(clean)
        features = su.derive_building_features(above_ground)
        enriched = su.join_land_use(features, su.build_land_use_reference())
        summary = su.aggregate_coverage(enriched)

        # Persistence (actions)
        su.write_partitioned_parquet(enriched, enriched_path, "subtype")
        su.write_partitioned_parquet(summary, summary_path, "subtype", one_file_per_partition=True)

        # Results: read the output back and leave a report next to it
        report = su.debug_report(raw, title=f"Input: {args.input}", rows=3, count_rows=args.count)
        report += "\n" + su.validation_report(enriched_path, summary_path, rows=args.rows)
    except Exception as e:
        # Still leave a report behind, so a failed step can be diagnosed from S3
        su.write_text(report_path, f"Input: {args.input}\n\n=== ERROR ===\n{type(e).__name__}: {e}\n")
        su.spark.stop()
        raise

    su.write_text(report_path, report)
    print(report)
    print(f"Report written to {report_path}")
    su.spark.stop()


if __name__ == "__main__":
    main()
