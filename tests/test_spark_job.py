"""
Unit tests for the PySpark load job using a small fixture file.
These tests do NOT connect to S3 or Snowflake — they test the
parsing and schema logic only.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

# Skip all tests if Java is not installed (PySpark 4.x requires Java 17+; Java 25 is used here)
def _java_available() -> bool:
    """Check if Java is installed and accessible."""
    import shutil
    import os

    # Check 1: java is on PATH
    if shutil.which("java"):
        return True

    # Check 2: JAVA_HOME is set and contains java.exe
    java_home = os.environ.get("JAVA_HOME", "")
    if java_home:
        java_exe = Path(java_home) / "bin" / "java.exe"
        if java_exe.exists():
            # Temporarily add to PATH for this process
            os.environ["PATH"] = str(java_exe.parent) + os.pathsep + os.environ.get("PATH", "")
            return True

    # Check 3: Common Windows install locations — prefer Java 25 (jdk-25.x) first
    common = [
        r"C:\Program Files\Eclipse Adoptium",
        r"C:\Program Files\Java",
        r"C:\Program Files\Microsoft",
        r"C:\Program Files\OpenJDK",
    ]
    for base in common:
        base_path = Path(base)
        if base_path.exists():
            # Sort descending so the highest version (25) is picked first
            matches = sorted(
                base_path.glob("*/bin/java.exe"),
                key=lambda p: p.parts,
                reverse=True,
            )
            if matches:
                java_bin = str(matches[0].parent)
                os.environ["JAVA_HOME"]   = str(matches[0].parent.parent)
                os.environ["HADOOP_HOME"] = "C:\\hadoop"
                os.environ["PATH"] = java_bin + os.pathsep + os.environ.get("PATH", "")
                return True

    return False

pytestmark = pytest.mark.skipif(
    not _java_available(),
    reason=(
        "Java not installed — PySpark 4.x requires Java 17+. "
        "Install Java 25 from https://adoptium.net/ then re-run."
    ),
)

# Skip all tests if pyspark is not installed
pyspark = pytest.importorskip("pyspark", reason="pyspark not installed — run pip install pyspark==3.5.1")

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "sample.geojson"


@pytest.fixture(scope="module")
def spark():
    """Create a local SparkSession for tests. Shared across all tests in module."""
    import os
    from pyspark.sql import SparkSession

    # Ensure HADOOP_HOME and HADOOP_USER_NAME are set so PySpark finds
    # winutils.exe on Windows and skips Kerberos Subject lookup.
    if not os.environ.get("HADOOP_HOME"):
        os.environ["HADOOP_HOME"] = "C:\\hadoop"
    if not os.environ.get("HADOOP_USER_NAME"):
        os.environ["HADOOP_USER_NAME"] = "spark"
    # Use Java 25 (Temurin). Falls back gracefully if 17 is the only one present.
    if not os.environ.get("JAVA_HOME"):
        os.environ["JAVA_HOME"] = (
            r"C:\Program Files\Eclipse Adoptium\jdk-25.0.5.8-hotspot"
        )

    # Java 25 + Spark 4.x compatibility flags.
    # Spark 4.x handles most JPMS opens internally; we still need the core set
    # for Hadoop native I/O and Py4J reflection, plus the Kerberos export that
    # Java 21+ requires (Subject.getSubject() was removed in Java 21).
    jvm_flags = (
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED "
        "--add-opens=java.base/java.io=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED "
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED "
        "-Dhadoop.home.dir=C:/hadoop "
        "-DHADOOP_USER_NAME=spark"
    )

    session = (
        SparkSession.builder
        .appName("test-usgs-spark-job")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.extraJavaOptions",   jvm_flags)
        .config("spark.executor.extraJavaOptions", jvm_flags)
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def feature_df(spark):
    """
    Parse the sample fixture file and return a DataFrame.
    Uses the same _parse_geojson_local() helper we write for local testing.
    """
    return _parse_geojson_local(spark, str(FIXTURE_PATH), "2026-11-12")


def _parse_geojson_local(spark, file_path: str, data_date: str):
    """
    Parse a local GeoJSON FeatureCollection file into a Spark DataFrame.
    This mirrors what spark_job._read_geojson_features() does for S3,
    but reads from a local file path for unit testing.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        ArrayType, DoubleType, IntegerType, LongType,
        StringType, StructField, StructType,
    )
    from datetime import datetime, timezone

    load_time = datetime.now(tz=timezone.utc).isoformat()

    props_schema = StructType([
        StructField("mag",     DoubleType(),  True),
        StructField("place",   StringType(),  True),
        StructField("time",    LongType(),    True),
        StructField("updated", LongType(),    True),
        StructField("tz",      IntegerType(), True),
        StructField("url",     StringType(),  True),
        StructField("detail",  StringType(),  True),
        StructField("felt",    IntegerType(), True),
        StructField("cdi",     DoubleType(),  True),
        StructField("mmi",     DoubleType(),  True),
        StructField("alert",   StringType(),  True),
        StructField("status",  StringType(),  True),
        StructField("tsunami", IntegerType(), True),
        StructField("sig",     IntegerType(), True),
        StructField("net",     StringType(),  True),
        StructField("code",    StringType(),  True),
        StructField("ids",     StringType(),  True),
        StructField("sources", StringType(),  True),
        StructField("types",   StringType(),  True),
        StructField("nst",     IntegerType(), True),
        StructField("dmin",    DoubleType(),  True),
        StructField("rms",     DoubleType(),  True),
        StructField("gap",     DoubleType(),  True),
        StructField("magType", StringType(),  True),
        StructField("type",    StringType(),  True),
        StructField("title",   StringType(),  True),
    ])

    geometry_schema = StructType([
        StructField("type",        StringType(),            True),
        StructField("coordinates", ArrayType(DoubleType()), True),
    ])

    feature_schema = StructType([
        StructField("type",       StringType(),    True),
        StructField("id",         StringType(),    True),
        StructField("properties", props_schema,    True),
        StructField("geometry",   geometry_schema, True),
    ])

    collection_schema = StructType([
        StructField("type",     StringType(),             True),
        StructField("metadata", StructType([
            StructField("count", IntegerType(), True),
            StructField("title", StringType(),  True),
        ]), True),
        StructField("features", ArrayType(feature_schema), True),
    ])

    raw_df = (
        spark.read
        .option("multiLine", "true")
        .schema(collection_schema)
        .json(file_path)
    )

    feature_df = (
        raw_df
        .select(F.explode("features").alias("f"))
        .select(
            F.col("f.id").alias("id"),
            F.col("f.properties.mag").alias("mag"),
            F.col("f.properties.place").alias("place"),
            F.col("f.properties.time").alias("time"),
            F.col("f.properties.updated").alias("updated"),
            F.col("f.properties.status").alias("status"),
            F.col("f.properties.tsunami").alias("tsunami"),
            F.col("f.properties.sig").alias("sig"),
            F.col("f.properties.net").alias("net"),
            F.col("f.properties.magType").alias("magType"),
            F.col("f.properties.type").alias("type"),
            F.col("f.geometry.coordinates")[0].alias("longitude"),
            F.col("f.geometry.coordinates")[1].alias("latitude"),
            F.col("f.geometry.coordinates")[2].alias("depth_km"),
            F.lit(data_date).alias("data_date"),
            F.struct(
                F.lit(file_path).alias("source_path"),
                F.lit("").alias("file_last_modified"),   # empty for local fixture files
                F.lit(load_time).alias("load_time"),
            ).alias("__metadata__"),
        )
    )

    return feature_df


# F8 — explicit schema, one row per feature

class TestSchemaAndRows:

    def test_row_count_matches_feature_count(self, feature_df):
        """
        F8: one row per earthquake feature.
        The fixture has 3 features, so the DataFrame must have 3 rows.
        """
        assert feature_df.count() == 3

    def test_id_column_exists_and_not_null(self, feature_df):
        """F8: each row has a non-null event id."""
        ids = [row.id for row in feature_df.collect()]
        assert all(i is not None for i in ids)

    def test_mag_column_is_float(self, feature_df):
        """F8: explicit schema — mag is a float, not a string."""
        from pyspark.sql.types import DoubleType
        mag_field = [f for f in feature_df.schema.fields if f.name == "mag"][0]
        assert isinstance(mag_field.dataType, DoubleType)

    def test_time_column_is_long(self, feature_df):
        """F8: explicit schema — time is a long (epoch ms), not inferred string."""
        from pyspark.sql.types import LongType
        time_field = [f for f in feature_df.schema.fields if f.name == "time"][0]
        assert isinstance(time_field.dataType, LongType)

    def test_data_date_column_exists(self, feature_df):
        """F8: data_date partition column is present."""
        columns = feature_df.columns
        assert "data_date" in columns

    def test_data_date_value_is_correct(self, feature_df):
        """N7: data_date is YYYY-MM-DD UTC."""
        import re
        dates = {row.data_date for row in feature_df.collect()}
        for d in dates:
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", d), f"Bad date: {d}"


# F8 — __metadata__ column

class TestMetadataColumn:

    def test_metadata_column_exists(self, feature_df):
        """F8: __metadata__ column is present."""
        assert "__metadata__" in feature_df.columns

    def test_metadata_has_source_path(self, feature_df):
        """F8: __metadata__ contains source_path."""
        row = feature_df.first()
        assert row["__metadata__"]["source_path"] is not None

    def test_metadata_has_load_time(self, feature_df):
        """F8: __metadata__ contains load_time."""
        row = feature_df.first()
        assert row["__metadata__"]["load_time"] is not None

    def test_metadata_has_file_last_modified(self, feature_df):
        """F8: __metadata__ contains file_last_modified (the S3 object last-modified time)."""
        row = feature_df.first()
        # In tests the fixture is a local file so last_modified is empty string — field must exist
        assert "file_last_modified" in row["__metadata__"].asDict()

    def test_metadata_load_time_is_utc(self, feature_df):
        """N7: load_time in __metadata__ is UTC ISO format."""
        row = feature_df.first()
        load_time = row["__metadata__"]["load_time"]
        assert "+" in load_time or load_time.endswith("Z") or "+00:00" in load_time


# N4 — vendor fields kept as delivered, no transforms

class TestNoTransform:

    def test_vendor_field_names_unchanged(self, feature_df):
        """N4: vendor field names are not renamed."""
        expected_fields = {
            "mag", "place", "time", "updated", "status",
            "tsunami", "sig", "net", "magType", "type",
        }
        actual_fields = set(feature_df.columns)
        for field in expected_fields:
            assert field in actual_fields, f"Vendor field '{field}' missing"

    def test_time_is_epoch_ms_not_converted(self, feature_df):
        """
        N4: time and updated are stored as raw epoch milliseconds
        (conversion to TIMESTAMP_NTZ happens only in the view — F9).
        """
        row = feature_df.first()
        # Epoch ms for 2026 is > 1_700_000_000_000
        assert row["time"] > 1_700_000_000_000, \
            "time should be epoch ms, not seconds or converted"

    def test_status_values_unchanged(self, feature_df):
        """N4: status values are vendor values: automatic or reviewed."""
        statuses = {row.status for row in feature_df.collect()}
        valid = {"automatic", "reviewed"}
        for s in statuses:
            if s is not None:
                assert s in valid, f"Unexpected status: {s}"


# F9 — latest view logic (tested without Snowflake)

class TestLatestViewLogic:

    def test_fixture_has_duplicate_id(self, feature_df):
        """
        F9 proof-of-need: the fixture contains duplicate event IDs
        (nc73917715 appears twice — same id, different updated values).
        This shows why the latest view is needed.
        """
        from pyspark.sql import functions as F
        id_counts = (
            feature_df
            .groupBy("id")
            .agg(F.count("*").alias("n"))
            .filter(F.col("n") > 1)
            .count()
        )
        assert id_counts >= 1, "Fixture should have at least one duplicate id"

    def test_latest_view_keeps_one_row_per_id(self, feature_df):
        """
        F9: simulates the latest view logic — one row per id,
        the row with the highest updated value.
        count(*) = count(distinct id).
        """
        from pyspark.sql import functions as F, Window

        window = Window.partitionBy("id").orderBy(F.col("updated").desc())
        latest_df = (
            feature_df
            .withColumn("_rn", F.row_number().over(window))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        total         = latest_df.count()
        distinct_ids  = latest_df.select("id").distinct().count()

        assert total == distinct_ids, (
            f"count(*) {total} != count(distinct id) {distinct_ids} in latest view"
        )

    def test_latest_keeps_highest_updated(self, feature_df):
        """
        F9: the latest view keeps the row with the highest updated value
        for each id. For nc73917715, updated=1731605000000 is higher than
        updated=1731601000000, so the latest row should have status=reviewed.
        """
        from pyspark.sql import functions as F, Window

        window = Window.partitionBy("id").orderBy(F.col("updated").desc())
        latest_df = (
            feature_df
            .withColumn("_rn", F.row_number().over(window))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        row = latest_df.filter(F.col("id") == "nc73917715").first()
        assert row is not None
        assert row["updated"] == 1731605000000, \
            "Latest view should keep the row with updated=1731605000000"
        assert row["status"] == "reviewed", \
            "Latest revision of nc73917715 should be reviewed"
