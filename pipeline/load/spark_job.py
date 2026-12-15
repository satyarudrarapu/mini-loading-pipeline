from __future__ import annotations

import argparse
import json as pyjson
import logging
import os
import shutil
import sys
import tempfile
from datetime import datetime, timezone

import boto3
import pandas as pd
import snowflake.connector
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    load_pem_private_key,
)
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)
from snowflake.connector.pandas_tools import write_pandas

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

# Environment helpers

def _ensure_env() -> None:
   
    defaults = {
        "HADOOP_HOME": r"C:\hadoop",
        "HADOOP_USER_NAME": "spark",
        "JAVA_HOME": r"C:\Program Files\Eclipse Adoptium\jdk-25.0.5.8-hotspot",
        "PYSPARK_PYTHON": sys.executable,
        "PYSPARK_DRIVER_PYTHON": sys.executable,
    }
    for key, val in defaults.items():
        if not os.environ.get(key):
            os.environ[key] = val

    ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    if ROOT not in sys.path:
        sys.path.insert(0, ROOT)
    from scripts.load_creds import load as _load_aws_creds
    _load_aws_creds()


# SQS load-queue cleanup

def _delete_load_queue_messages(table: str, data_date: str) -> None:

    from pipeline import settings

    queue_url = settings.SQS_LOAD_QUEUE_URL
    if not queue_url:
        logger.info("SQS_LOAD_QUEUE_URL not set — skipping load-queue cleanup")
        return

    sqs = boto3.Session(region_name=settings.AWS_REGION).client("sqs")

    deleted = 0
    empty_polls = 0
    # Track message IDs we have already returned so the loop does not keep
    # re-receiving the same non-matching messages and incrementing their
    # receive count toward the DLQ threshold.
    already_returned: set = set()

    while empty_polls < 3:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=3,
        )
        messages = resp.get("Messages", [])
        if not messages:
            empty_polls += 1
            continue

        # Filter out messages we have already returned this scan
        new_messages = [
            m for m in messages
            if m["MessageId"] not in already_returned
        ]
        if not new_messages:
            # Every message received was one we already processed — queue is drained
            empty_polls += 1
            continue

        empty_polls = 0

        to_delete = []
        to_return = []
        for msg in new_messages:
            try:
                body = pyjson.loads(msg["Body"])
                if body.get("table") == table and body.get("data_date") == data_date:
                    to_delete.append(msg["ReceiptHandle"])
                else:
                    to_return.append((msg["MessageId"], msg["ReceiptHandle"]))
            except Exception:
                to_return.append((msg["MessageId"], msg["ReceiptHandle"]))

        if to_delete:
            entries = [
                {"Id": str(i), "ReceiptHandle": rh}
                for i, rh in enumerate(to_delete)
            ]
            sqs.delete_message_batch(QueueUrl=queue_url, Entries=entries)
            deleted += len(to_delete)

        for msg_id, rh in to_return:
            already_returned.add(msg_id)
            sqs.change_message_visibility(
                QueueUrl=queue_url,
                ReceiptHandle=rh,
                VisibilityTimeout=0,
            )

    if deleted:
        logger.info(pyjson.dumps({
            "event": "load_queue_messages_deleted",
            "table": table,
            "data_date": data_date,
            "deleted": deleted,
        }))
    else:
        logger.info(f"No load-queue messages found for {table}/{data_date}")

# S3 tagging

def _tag_sorted_files(s3_keys: list, data_date: str) -> None:
   
    from pipeline import settings

    if not s3_keys:
        return

    s3 = boto3.Session(region_name=settings.AWS_REGION).client("s3")
    tagged = 0

    for key in s3_keys:
        try:
            existing = s3.get_object_tagging(
                Bucket=settings.BUCKET, Key=key
            ).get("TagSet", [])
            tags = {t["Key"]: t["Value"] for t in existing}
            tags["loaded"] = "true"
            s3.put_object_tagging(
                Bucket=settings.BUCKET,
                Key=key,
                Tagging={"TagSet": [{"Key": k, "Value": v} for k, v in tags.items()]},
            )
            tagged += 1
        except Exception as exc:
            logger.warning(f"  Could not tag {key}: {exc}")

    logger.info(pyjson.dumps({
        "event": "sorted_files_tagged",
        "data_date": data_date,
        "tagged": tagged,
    }))

# Snowflake credentials

def _get_snowflake_credentials() -> dict:
    """Read Snowflake credentials from AWS Secrets Manager."""
    from pipeline import settings
    client = boto3.Session(region_name=settings.AWS_REGION).client("secretsmanager")
    resp = client.get_secret_value(SecretId=settings.SNOWFLAKE_SECRET_NAME)
    return pyjson.loads(resp["SecretString"])

# S3 download

def _download_sorted_files(table: str, data_date: str, local_dir: str) -> list:
    
    from pipeline import settings

    s3 = boto3.Session(region_name=settings.AWS_REGION).client("s3")
    prefix = f"{settings.PREFIX_SORTED}/{table}/{data_date}/"
    paginator = s3.get_paginator("list_objects_v2")
    local_files: list = []

    for page in paginator.paginate(Bucket=settings.BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            filename = key.rsplit("/", 1)[-1]
            if not filename.endswith(".geojson"):
                continue
            local_path = os.path.join(local_dir, filename)
            last_modified = obj["LastModified"].astimezone(timezone.utc).isoformat()
            s3.download_file(settings.BUCKET, key, local_path)
            local_files.append({
                "local_path": local_path,
                "s3_key": key,
                "last_modified": last_modified,
            })
            logger.info(f"  Downloaded: {filename}")

    return local_files

# Parse GeoJSON features using Python 

def _parse_features(local_files: list, data_date: str, load_time: str) -> list:
    
    rows: list = []

    for file_info in local_files:
        if isinstance(file_info, dict):
            local_file = file_info["local_path"]
            last_modified = file_info.get("last_modified", "")
        else:
            local_file = file_info
            last_modified = ""

        with open(local_file, encoding="utf-8") as f:
            collection = pyjson.load(f)

        for feature in collection.get("features", []):
            props = feature.get("properties") or {}
            geom = feature.get("geometry") or {}
            coords = geom.get("coordinates") or []

            def _float(v):
                try:
                    return float(v) if v is not None else None
                except (TypeError, ValueError):
                    return None

            def _int(v):
                try:
                    return int(v) if v is not None else None
                except (TypeError, ValueError):
                    return None

            rows.append({
                "id":            feature.get("id"),
                # Vendor properties 
                "mag":           _float(props.get("mag")),
                "place":         props.get("place"),
                "time":          _int(props.get("time")),
                "updated":       _int(props.get("updated")),
                "tz":            _int(props.get("tz")),
                "url":           props.get("url"),
                "detail":        props.get("detail"),
                "felt":          _int(props.get("felt")),
                "cdi":           _float(props.get("cdi")),
                "mmi":           _float(props.get("mmi")),
                "alert":         props.get("alert"),
                "status":        props.get("status"),
                "tsunami":       _int(props.get("tsunami")),
                "sig":           _int(props.get("sig")),
                "net":           props.get("net"),
                "code":          props.get("code"),
                "ids":           props.get("ids"),
                "sources":       props.get("sources"),
                "types":         props.get("types"),
                "nst":           _int(props.get("nst")),
                "dmin":          _float(props.get("dmin")),
                "rms":           _float(props.get("rms")),
                "gap":           _float(props.get("gap")),
                "magType":       props.get("magType"),
                "type":          props.get("type"),
                "title":         props.get("title"),
                # Geometry
                "geometry_type": geom.get("type"),
                "longitude":     _float(coords[0]) if len(coords) > 0 else None,
                "latitude":      _float(coords[1]) if len(coords) > 1 else None,
                "depth_km":      _float(coords[2]) if len(coords) > 2 else None,
                # Partition column
                "data_date":     data_date,
                # __metadata__ column (F8)
                "__metadata__":  {
                    "source_path":        local_file,
                    "file_last_modified": last_modified,
                    "load_time":          load_time,
                    "data_date":          data_date,
                },
            })

    return rows

# Snowflake write

def _write_to_snowflake(rows: list, sf: dict, data_date: str) -> None:
   
    private_key_obj   = load_pem_private_key(
        sf["private_key"].encode("utf-8"), password=None
    )
    private_key_bytes = private_key_obj.private_bytes(
        encoding=Encoding.DER,
        format=PrivateFormat.PKCS8,
        encryption_algorithm=NoEncryption(),
    )

    conn = snowflake.connector.connect(
        account = sf["account"],
        user = sf["user"],
        private_key = private_key_bytes,   # key-pair auth 
        database = sf["database"],
        schema = sf.get("schema", "usgs"),
        warehouse = sf["warehouse"],
        role = sf.get("role", "ACCOUNTADMIN"),
    )

    try:
        cur = conn.cursor()

        # Delete existing rows for this date — idempotent re-runs (N1)
        cur.execute(
            f"DELETE FROM {sf['database']}.{sf.get('schema','usgs')}.earthquakes "
            f"WHERE data_date = '{data_date}'"
        )
        logger.info(f"  Deleted {cur.rowcount} existing rows for {data_date}")

        # Column list must match table definition order
        col_names = [
            "id", "mag", "place", "time", "updated", "tz", "url", "detail",
            "felt", "cdi", "mmi", "alert", "status", "tsunami", "sig",
            "net", "code", "ids", "sources", "types", "nst", "dmin",
            "rms", "gap", "magType", "type", "title",
            "geometry_type", "longitude", "latitude", "depth_km",
            "data_date", "__metadata__",
        ]

        df = pd.DataFrame(rows, columns=col_names)
        logger.info(f"  Inserting {len(df)} rows via write_pandas...")

        success, nchunks, nrows, _ = write_pandas(
            conn,
            df,
            "EARTHQUAKES",
            database = sf["database"].upper(),
            schema = sf.get("schema", "usgs").upper(),
            auto_create_table = False,
            quote_identifiers = False,
            chunk_size = 500,
        )

        if not success:
            raise RuntimeError(
                f"write_pandas reported failure: {nrows} rows in {nchunks} chunks"
            )

        conn.commit()
        logger.info(f"  Committed {nrows} rows to Snowflake (write_pandas)")

    finally:
        cur.close()
        conn.close()


# Main run function (F8)

def run(table: str, data_date: str) -> int:
   
    _ensure_env()

    from pipeline import settings

    load_time = datetime.now(tz=timezone.utc).isoformat()
    s3_prefix = (
        f"s3://{settings.BUCKET}/"
        f"{settings.PREFIX_SORTED}/{table}/{data_date}/"
    )

    logger.info(pyjson.dumps({
        "event": "spark_load_started",
        "table": table,
        "data_date": data_date,
        "s3_prefix": s3_prefix,
    }))

    # Java 25 + Spark 4.x flags.
    # Spark 4.x bundles most JPMS workarounds internally, but a few opens
    # are still required for Hadoop native I/O and Py4J reflection.
    # Java 21+ removed Subject.getSubject() so we export the Kerberos
    # security package to satisfy any residual Hadoop auth code path.
    jvm_flags = (
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED "
        "--add-opens=java.base/java.io=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED "
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED "
        "-Djava.library.path=C:/hadoop/bin"
    )

    spark = (
        SparkSession.builder
        .appName(f"usgs-load-{table}-{data_date}")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.extraJavaOptions", jvm_flags)
        .config("spark.executor.extraJavaOptions", jvm_flags)
        .config("spark.hadoop.io.nativeio.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    tmp_dir = tempfile.mkdtemp(prefix=f"usgs_spark_{data_date}_")

    try:
        # Step 1: Download sorted files from S3 to local temp dir
        logger.info("Downloading sorted files from S3...")
        local_files = _download_sorted_files(table, data_date, tmp_dir)

        if not local_files:
            logger.warning(pyjson.dumps({
                "event": "spark_load_no_data",
                "table": table,
                "data_date": data_date,
            }))
            return 0

        logger.info(f"Downloaded {len(local_files)} file(s)")

        s3_keys = [f["s3_key"] for f in local_files]

        # Step 2: Parse with Python json — explicit schema (F8)
        rows = _parse_features(local_files, data_date, load_time)
        logger.info(f"Parsed {len(rows)} rows from {len(local_files)} file(s)")

        if not rows:
            return 0

        # Step 3: Create Spark DataFrame with explicit StructType (F8)
        schema = StructType([
            StructField("id",            StringType(),  True),
            StructField("mag",           DoubleType(),  True),
            StructField("place",         StringType(),  True),
            StructField("time",          LongType(),    True),
            StructField("updated",       LongType(),    True),
            StructField("tz",            IntegerType(), True),
            StructField("url",           StringType(),  True),
            StructField("detail",        StringType(),  True),
            StructField("felt",          IntegerType(), True),
            StructField("cdi",           DoubleType(),  True),
            StructField("mmi",           DoubleType(),  True),
            StructField("alert",         StringType(),  True),
            StructField("status",        StringType(),  True),
            StructField("tsunami",       IntegerType(), True),
            StructField("sig",           IntegerType(), True),
            StructField("net",           StringType(),  True),
            StructField("code",          StringType(),  True),
            StructField("ids",           StringType(),  True),
            StructField("sources",       StringType(),  True),
            StructField("types",         StringType(),  True),
            StructField("nst",           IntegerType(), True),
            StructField("dmin",          DoubleType(),  True),
            StructField("rms",           DoubleType(),  True),
            StructField("gap",           DoubleType(),  True),
            StructField("magType",       StringType(),  True),
            StructField("type",          StringType(),  True),
            StructField("title",         StringType(),  True),
            StructField("geometry_type", StringType(),  True),
            StructField("longitude",     DoubleType(),  True),
            StructField("latitude",      DoubleType(),  True),
            StructField("depth_km",      DoubleType(),  True),
            StructField("data_date",     StringType(),  True),
            StructField("__metadata__",  StringType(),  True),
        ])

        feature_df = spark.createDataFrame(rows, schema=schema)
        feature_df.printSchema()
        row_count  = len(rows)
        logger.info(f"Spark DataFrame created with schema: {row_count} rows")

        # Step 4: Write to Snowflake using Python connector
        sf = _get_snowflake_credentials()
        _write_to_snowflake(rows, sf, data_date)

        # Step 5: Delete matching SQS load-queue messages
        _delete_load_queue_messages(table, data_date)

        # Step 6: Tag sorted S3 files with loaded=true
        _tag_sorted_files(s3_keys, data_date)

        # F10 — structured log line
        logger.info(pyjson.dumps({
            "event": "rows_loaded",
            "table": table,
            "data_date": data_date,
            "row_count": row_count,
            "load_time": load_time,
        }))

        return row_count

    finally:
        spark.stop()
        shutil.rmtree(tmp_dir, ignore_errors=True)
        logger.info(f"Cleaned up temp dir: {tmp_dir}")


# CLI entry point

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Run the USGS PySpark load job locally (F8)."
    )
    parser.add_argument("--table", required=True, help="e.g. usgs.earthquakes")
    parser.add_argument("--data-date", required=True, help="YYYY-MM-DD (UTC)")
    args = parser.parse_args()

    try:
        count = run(table=args.table, data_date=args.data_date)
        print(f"\nLoaded {count} rows into {args.table} for {args.data_date}")
        sys.exit(0)
    except Exception as exc:
        logger.error(pyjson.dumps({
            "event": "spark_load_failed",
            "table": args.table,
            "data_date": args.data_date,
            "error": str(exc),
            "error_type": type(exc).__name__,
        }))
        sys.exit(1)
