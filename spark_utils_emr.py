from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StringType, IntegerType, LongType, ShortType, DoubleType, FloatType, BooleanType, DateType, FloatType, BooleanType, DateType, TimestampType, BinaryType, StructField, ArrayType
from pyspark.sql.functions import count, when, isnull

class SparkUtils:

    def __init__(self, app_name, master_url=None, spark_jars=None, spark_packages=None):
        spark_builder = (
            SparkSession.builder
            .appName(app_name))

        if master_url is not None:
            spark_builder = spark_builder.master(master_url)

        if spark_jars is not None:
            spark_builder = spark_builder.config("spark.jars", spark_jars)

        if spark_packages is not None:
            spark_builder = spark_builder.config("spark.jars.packages", spark_packages)

        self._spark = spark_builder.getOrCreate()

    @property
    def spark(self):
        return self._spark

    @staticmethod
    def generate_schema(columns_info) -> StructType:
        """
        Generates a list of StructField objects from a list of tuples.

        Args:
            column_info (list of tuples): Each tuple contains (column_name, data_type_string).

        Returns:
            list: A list of StructField objects.
        """
        # Mapping from string type names to PySpark data types
        type_mapping = {
            "string": StringType(),
            "int": IntegerType(),
            "long": LongType(),
            "short": ShortType(),
            "double": DoubleType(),
            "float": FloatType(),
            "boolean": BooleanType(),
            "date": DateType(),
            "timestamp": TimestampType(),
            "binary": BinaryType(),
            "array_int": ArrayType(IntegerType()),
            "array_string": ArrayType(StringType()),
            "struct": StructType()
        }

        struct_fields = []
        for column_info in columns_info:
            col_name  = column_info[0]
            col_type  = column_info[1]

            if col_type == "struct":
                # Expect a third element with the sub-field definitions
                if len(column_info) < 3 or not isinstance(column_info[2], list):
                    raise ValueError(
                        f"Column '{col_name}' is declared as 'struct' but "
                        f"no sub-fields list was provided as the third element."
                    )
                # Recurse to build the nested StructType
                nested_schema = SparkUtils.generate_schema(column_info[2])
                struct_field  = StructField(col_name, nested_schema, True)

            elif col_type not in type_mapping:
                raise ValueError(f"Unsupported data type: '{col_type}' for column '{col_name}'")

            else:
                # Create a StructField for the column
                struct_field = StructField(column_info[0], type_mapping[column_info[1]], True)

            struct_fields.append(struct_field)

        return StructType(struct_fields)

    @staticmethod
    def count_nulls(df):
        return df.select([count(when(isnull(c), c)).alias(c) for c in df.columns])

    # ------------------------------------------------------------------
    # Debugging helpers (useful on EMR, where stdout is buried in logs)
    # ------------------------------------------------------------------

    @staticmethod
    def schema_as_text(df) -> str:
        """Returns the same tree that df.printSchema() prints, as a string."""
        return df._jdf.schema().treeString()

    @staticmethod
    def sample_as_text(df, rows=20, truncate=80, vertical=True) -> str:
        """Returns the same table that df.show() prints, as a string."""
        return df._jdf.showString(rows, truncate, vertical)

    @staticmethod
    def sample_as_json(df, rows=20) -> list:
        """Returns the first rows as JSON strings (keeps nested structs readable)."""
        return df.limit(rows).toJSON().collect()

    def debug_report(self, df, title="", rows=20, count_rows=False) -> str:
        """Builds a text report with input files, schema and a sample of records."""
        sample = df.limit(rows)
        files = df.inputFiles()

        lines = [f"Debug report - {datetime.now(timezone.utc).isoformat()}", title, ""]

        lines.append(f"Files read: {len(files)}")
        for f in files[:10]:
            lines.append(f"  {f}")
        if len(files) > 10:
            lines.append(f"  ... and {len(files) - 10} more")
        lines.append(f"Columns: {len(df.columns)}")
        if count_rows:
            lines.append(f"Row count: {df.count():,}")  # full scan
        lines.append("")

        lines.append("=== SCHEMA ===")
        lines.append(SparkUtils.schema_as_text(df))

        lines.append(f"=== SAMPLE ({rows} rows, vertical) ===")
        lines.append(SparkUtils.sample_as_text(sample, rows))

        lines.append(f"=== SAMPLE ({rows} rows, JSON) ===")
        lines.extend(SparkUtils.sample_as_json(sample, rows))

        return "\n".join(lines) + "\n"

    def write_text(self, path, text):
        """
        Writes a single text file using Hadoop's FileSystem API.
        Works with s3://, hdfs:// and file:// paths (overwrites if it exists).
        """
        jvm = self._spark._jvm
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
        fs = hadoop_path.getFileSystem(self._spark._jsc.hadoopConfiguration())
        stream = fs.create(hadoop_path, True)
        try:
            stream.write(bytearray(text.encode("utf-8")))
        finally:
            stream.close()

    # ------------------------------------------------------------------
    # Final project: Overture Maps buildings - attribute coverage pipeline
    # ------------------------------------------------------------------

    # Reference data for the join: Overture building subtype -> land-use group
    LAND_USE_GROUPS = [
        ("residential", "Housing"),
        ("outbuilding", "Ancillary"),
        ("commercial", "Economic"),
        ("industrial", "Economic"),
        ("agricultural", "Economic"),
        ("civic", "Public services"),
        ("education", "Public services"),
        ("medical", "Public services"),
        ("religious", "Community"),
        ("entertainment", "Community"),
        ("service", "Infrastructure"),
        ("transportation", "Infrastructure"),
        ("military", "Defense"),
        ("unknown", "Unclassified"),
    ]

    @staticmethod
    def flatten_buildings(df):
        """Keeps only the columns the analysis needs and flattens the nested structs and arrays."""
        primary_source = F.col("sources").getItem(0)
        return df.select(
            F.col("id"),
            F.col("names.primary").alias("primary_name"),
            F.col("subtype"),
            F.col("class"),
            F.col("height"),
            F.col("num_floors"),
            F.col("is_underground"),
            F.col("has_parts"),
            primary_source.getField("dataset").alias("primary_source"),
            primary_source.getField("confidence").alias("source_confidence"),
            F.col("bbox.xmin").alias("xmin"),
            F.col("bbox.xmax").alias("xmax"),
            F.col("bbox.ymin").alias("ymin"),
            F.col("bbox.ymax").alias("ymax"),
        )

    @staticmethod
    def clean_buildings(df):
        """Data cleaning: drops malformed records and turns impossible values and nulls into explicit defaults."""
        valid_bbox = (
            (F.col("xmin") <= F.col("xmax")) & (F.col("ymin") <= F.col("ymax"))
            & F.col("xmin").between(-180, 180) & F.col("xmax").between(-180, 180)
            & F.col("ymin").between(-90, 90) & F.col("ymax").between(-90, 90)
        )
        return (df
                .filter(F.col("id").isNotNull())
                .filter(valid_bbox)                     # also drops rows with a null bbox
                .withColumn("height", F.when((F.col("height") > 0) & (F.col("height") <= 1000), F.col("height")))
                .withColumn("num_floors", F.when((F.col("num_floors") > 0) & (F.col("num_floors") <= 200), F.col("num_floors")))
                .fillna({"subtype": "unknown", "class": "unknown", "primary_source": "unknown",
                         "is_underground": False, "has_parts": False}))

    @staticmethod
    def filter_above_ground(df):
        """Filtering: keeps above-ground buildings only (the visible building stock)."""
        return df.filter(~F.col("is_underground"))

    @staticmethod
    def derive_building_features(df):
        """Column derivation: centroid, approximate footprint, height estimate and completeness flags."""
        lat = (F.col("ymin") + F.col("ymax")) / 2
        lon = (F.col("xmin") + F.col("xmax")) / 2
        # bbox size in metres (equirectangular approximation, fine at building scale)
        width_m = (F.col("xmax") - F.col("xmin")) * 111320.0 * F.cos(F.radians(lat))
        depth_m = (F.col("ymax") - F.col("ymin")) * 110540.0
        estimated_height = F.coalesce(F.col("height"), F.col("num_floors") * F.lit(3.0))
        return (df
                .withColumn("centroid_lon", F.round(lon, 6))
                .withColumn("centroid_lat", F.round(lat, 6))
                .withColumn("bbox_area_m2", F.round(width_m * depth_m, 1))
                .withColumn("estimated_height_m", F.round(estimated_height, 1))
                .withColumn("height_source",
                            F.when(F.col("height").isNotNull(), "measured")
                             .when(F.col("num_floors").isNotNull(), "floors_x_3m")
                             .otherwise("missing"))
                .withColumn("height_category",
                            F.when(estimated_height.isNull(), "unknown")
                             .when(estimated_height < 10, "low_rise")
                             .when(estimated_height < 35, "mid_rise")
                             .when(estimated_height < 100, "high_rise")
                             .otherwise("skyscraper"))
                .withColumn("has_subtype", F.col("subtype") != "unknown")
                .withColumn("has_class", F.col("class") != "unknown")
                .withColumn("has_height", F.col("height").isNotNull())
                .withColumn("has_floors", F.col("num_floors").isNotNull())
                .withColumn("has_name", F.col("primary_name").isNotNull())
                .withColumn("completeness_score",
                            (F.col("has_subtype").cast("int") + F.col("has_class").cast("int")
                             + (F.col("has_height") | F.col("has_floors")).cast("int")
                             + F.col("has_name").cast("int")) / F.lit(4.0))
                .drop("xmin", "xmax", "ymin", "ymax"))

    def build_land_use_reference(self):
        """Small reference DataFrame (subtype -> land-use group) used in the join."""
        return self._spark.createDataFrame(SparkUtils.LAND_USE_GROUPS, ["subtype", "land_use_group"])

    @staticmethod
    def join_land_use(df, reference_df):
        """Join: attaches the land-use group of each building (broadcast join, the reference table is tiny)."""
        return (df.join(F.broadcast(reference_df), on="subtype", how="left")
                  .fillna({"land_use_group": "Unclassified"}))

    @staticmethod
    def aggregate_coverage(df):
        """Aggregation: attribute coverage and height profile per subtype and data source."""
        def pct(flag):
            return F.round(100.0 * F.avg(F.col(flag).cast("int")), 2)

        def n_category(category):
            return F.sum(F.when(F.col("height_category") == category, 1).otherwise(0))

        return (df.groupBy("subtype", "land_use_group", "primary_source")
                  .agg(F.count("*").alias("building_count"),
                       pct("has_class").alias("pct_with_class"),
                       pct("has_height").alias("pct_with_height"),
                       pct("has_floors").alias("pct_with_floors"),
                       pct("has_name").alias("pct_with_name"),
                       F.round(F.avg("completeness_score"), 3).alias("avg_completeness"),
                       F.round(F.avg("estimated_height_m"), 2).alias("avg_estimated_height_m"),
                       F.max("estimated_height_m").alias("max_estimated_height_m"),
                       F.percentile_approx("bbox_area_m2", 0.5).alias("median_bbox_area_m2"),
                       n_category("low_rise").alias("low_rise"),
                       n_category("mid_rise").alias("mid_rise"),
                       n_category("high_rise").alias("high_rise"),
                       n_category("skyscraper").alias("skyscraper"),
                       n_category("unknown").alias("height_unknown")))

    @staticmethod
    def sort_summary(df):
        """Sorting: most common building types first."""
        return df.orderBy(F.col("building_count").desc(), "subtype", "primary_source")

    @staticmethod
    def write_partitioned_parquet(df, path, partition_col, one_file_per_partition=False):
        """Persists a DataFrame as Parquet, partitioned by partition_col (overwrites the output path)."""
        if one_file_per_partition:
            df = df.repartition(partition_col)
        df.write.mode("overwrite").partitionBy(partition_col).parquet(path)

    def validation_report(self, enriched_path, summary_path, rows=20) -> str:
        """Reads the persisted output back and builds a text report to confirm it is correct."""
        enriched = self._spark.read.parquet(enriched_path)
        summary = self._spark.read.parquet(summary_path)

        lines = [f"Validation report - {datetime.now(timezone.utc).isoformat()}", ""]
        lines.append(f"Enriched output: {enriched_path}")
        lines.append(f"  Part files: {len(enriched.inputFiles())}")
        lines.append(f"  Rows: {enriched.count():,}")
        lines.append("  Rows per partition:")
        for r in enriched.groupBy("subtype").count().orderBy(F.col("count").desc()).collect():
            lines.append(f"    subtype={r['subtype']:<16} {r['count']:>15,}")
        lines.append("")

        lines.append("=== SCHEMA (enriched output) ===")
        lines.append(SparkUtils.schema_as_text(enriched))

        lines.append(f"=== SAMPLE ({rows} rows, enriched output) ===")
        lines.append(SparkUtils.sample_as_text(enriched.limit(rows), rows, 40, False))

        lines.append(f"Summary output: {summary_path}")
        lines.append("=== COVERAGE SUMMARY (most common building types first) ===")
        lines.append(SparkUtils.sample_as_text(SparkUtils.sort_summary(summary), 200, 0, False))

        return "\n".join(lines) + "\n"
