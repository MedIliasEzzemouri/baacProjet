"""Vrais tests d'environnement. Aucun resultat du projet n'est fabrique."""
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import time
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
import duckdb
from pyspark.sql import SparkSession


def main():
    report = {
        "environment": "LOCAL_DOCKER",
        "author_label": os.environ.get("PROJECT_AUTHOR", "unspecified"),
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "versions": {p: importlib.metadata.version(p) for p in
                     ["pyspark", "duckdb", "boto3", "pandas", "pyarrow"]},
    }
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"],
                      config=Config(signature_version="s3v4",
                                    s3={"addressing_style": "path"},
                                    connect_timeout=2, read_timeout=3,
                                    retries={"max_attempts": 0}))
    bucket = os.environ["S3_BUCKET"]
    for attempt in range(60):
        try:
            s3.head_bucket(Bucket=bucket)
            break
        except (BotoCoreError, ClientError):
            if attempt == 59:
                raise RuntimeError("Stockage S3 local inaccessible apres attente.") from None
            time.sleep(1)
    key = "environment-check/" + uuid.uuid4().hex + ".txt"
    payload = b"ECE local environment check\n"
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=payload)
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
        try:
            assert body.read() == payload, "Contenu S3 different du contenu ecrit."
        finally:
            body.close()
        report["s3"] = {"status": "PASS", "bucket": bucket,
                        "sha256": hashlib.sha256(payload).hexdigest()}
    finally:
        s3.delete_object(Bucket=bucket, Key=key)

    # Donnees de diagnostic uniquement : elles ne constituent pas le dataset du projet.
    spark = (SparkSession.builder.master("local[2]")
             .appName("ece-local-environment-check")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        spark_sum = spark.range(1, 101).selectExpr("sum(id) AS total").first()[0]
    finally:
        spark.stop()
    with duckdb.connect() as con:
        duckdb_sum = con.execute("SELECT sum(i) FROM range(1, 101) t(i)").fetchone()[0]
    assert spark_sum == duckdb_sum == 5050, "Desaccord Spark / DuckDB."
    report["independent_engine_check"] = {
        "spark": spark_sum, "duckdb": duckdb_sum, "status": "PASS"}
    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    evidence = Path("evidence/local-environment")
    evidence.mkdir(parents=True, exist_ok=True)
    filename = evidence / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                           + "-" + uuid.uuid4().hex[:8] + ".json")
    filename.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2), flush=True)
    print("LOCAL_ENVIRONMENT_CHECK_PASS", filename, flush=True)


if __name__ == "__main__":
    main()
