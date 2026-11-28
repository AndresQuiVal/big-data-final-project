"""
SparkUtils from Lab 04 (src/andresQuiVal/spark_utils.py), copied next to the consumer
so the project runs on its own, as spark_utils_emr.py did in Part I.
"""
import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, when, isnull
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, ShortType, DoubleType, FloatType,
    BooleanType, DateType, TimestampType, BinaryType, ArrayType,
)


class SparkUtils:

    def __init__(self, app_name, master_url=None, spark_jars=None, spark_packages=None):
        spark_builder = SparkSession.builder.appName(app_name)

        if master_url is not None:
            spark_builder = spark_builder.master(master_url)

        if spark_jars is not None:
            spark_builder = spark_builder.config("spark.jars", spark_jars)

        if spark_packages is not None:
            spark_builder = spark_builder.config("spark.jars.packages", spark_packages)

        self._spark = spark_builder.getOrCreate()
        self._spark.conf.set("spark.sql.shuffle.partitions", "5")

    @property
    def spark(self):
        return self._spark

    @staticmethod
    def generate_schema(columns_info):
        """Build a StructType from a list of column definitions."""
        type_mapping = {
            "string": StringType(),
            "int": IntegerType(),
            "integer": IntegerType(),
            "long": LongType(),
            "short": ShortType(),
            "double": DoubleType(),
            "float": FloatType(),
            "boolean": BooleanType(),
            "bool": BooleanType(),
            "date": DateType(),
            "timestamp": TimestampType(),
            "binary": BinaryType(),
            "array_int": ArrayType(IntegerType()),
            "array_string": ArrayType(StringType()),
            "struct": StructType(),
        }

        fields = []
        for column_info in columns_info:
            col_name, col_type = column_info[0], column_info[1].lower()

            if col_type == "struct":
                if len(column_info) < 3 or not isinstance(column_info[2], list):
                    raise ValueError(
                        f"Column '{col_name}' is declared as 'struct' but has no sub-fields list."
                    )
                spark_type = SparkUtils.generate_schema(column_info[2])
            elif col_type in type_mapping:
                spark_type = type_mapping[col_type]
            else:
                raise ValueError(f"Unsupported data type: '{col_type}' for column '{col_name}'")

            fields.append(StructField(col_name, spark_type, True))
        return StructType(fields)

    @staticmethod
    def count_nulls(df):
        """Return a single-row DataFrame with the null count per column."""
        return df.select([count(when(isnull(c), c)).alias(c) for c in df.columns])
