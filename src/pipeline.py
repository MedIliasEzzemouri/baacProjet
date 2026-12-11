"""Pipeline BAAC local inspire de reference_baac.pq; sorties immuables par execution."""
import csv
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import tempfile
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = {
    "usagers": ["Num_Acc", "id_usager", "id_vehicule", "catu", "grav", "sexe", "an_nais"],
    "caract": ["Num_Acc", "jour", "mois", "an", "hrmn", "lum", "dep", "com", "agg", "int", "atm", "col", "lat", "long"],
    "lieux": ["Num_Acc", "catr", "surf", "vma"],
    "vehicules": ["Num_Acc", "id_vehicule", "catv"],
}
LABELS = {
    "Gravite": ("grav", {1: "Indemne", 2: "Tue", 3: "Blesse hospitalise", 4: "Blesse leger"}),
    "Sexe_libelle": ("sexe", {1: "Masculin", 2: "Feminin"}),
    "Meteo": ("atm", {1: "Normale", 2: "Pluie legere", 3: "Pluie forte", 4: "Neige ou grele", 5: "Brouillard ou fumee", 6: "Vent fort ou tempete", 7: "Temps eblouissant", 8: "Temps couvert", 9: "Autre"}),
    "Route": ("catr", {0: "Plusieurs categories ou inconnue", 1: "Autoroute", 2: "Route nationale", 3: "Route departementale", 4: "Voie communale", 5: "Hors reseau public", 6: "Parc de stationnement", 7: "Route metropolitaine", 9: "Autre"}),
    "Luminosite": ("lum", {1: "Plein jour", 2: "Crepuscule ou aube", 3: "Nuit sans eclairage public", 4: "Nuit eclairage public eteint", 5: "Nuit eclairage public allume"}),
}


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def s3_client():
    return boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"],
                        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                                      connect_timeout=5, read_timeout=60))


def put_verified(client, bucket, key, payload):
    """Les cles de run sont uniques; les cles raw sont adressees par contenu."""
    try:
        client.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
            raise
    else:
        stream = client.get_object(Bucket=bucket, Key=key)["Body"]
        try:
            existing = stream.read()
        finally:
            stream.close()
        if existing != payload:
            raise RuntimeError(f"Objet S3 existant different, conserve : {key}")
        return existing
    client.put_object(Bucket=bucket, Key=key, Body=payload, Metadata={"sha256": sha256(payload)})
    stream = client.get_object(Bucket=bucket, Key=key)["Body"]
    try:
        recovered = stream.read()
    finally:
        stream.close()
    if recovered != payload:
        raise RuntimeError(f"Contenu S3 altere : {key}")
    return recovered


def read_table(spark, path, kind, quality):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle, delimiter=";")
        names = ["".join(c for c in value if ord(c) >= 32).strip().replace("\ufeff", "") for value in next(reader)]
        names = ["Num_Acc" if name == "Accident_Id" else name for name in names]
        if len(set(names)) != len(names):
            raise RuntimeError(f"Colonnes en double : {path}")
        required = {"Num_Acc", "id_vehicule"} if kind in {"usagers", "vehicules"} else {"Num_Acc"}
        if not required.issubset(names):
            raise RuntimeError(f"Identifiants absents : {path}")
        seen, records, duplicate_examples = set(), [], []
        count = 0
        for line, row in enumerate(reader, 1):
            count += 1
            if len(row) != len(names):
                raise RuntimeError(f"CSV mal forme : {path}:{line}")
            raw = tuple(row)
            if raw in seen:
                if len(duplicate_examples) < 3:
                    duplicate_examples.append({"record": line, "Num_Acc": row[names.index("Num_Acc")]})
                continue
            seen.add(raw)
            values = dict(zip(names, row))
            if not values["Num_Acc"].strip():
                raise RuntimeError(f"Identifiant accident vide : {path}:{line}")
            selected = [values.get(name) or None for name in COLUMNS[kind]]
            if kind == "usagers":
                selected.extend([len(records) + 1, path.name])
            records.append(selected)
    schema = [T.StructField(name, T.StringType(), True) for name in COLUMNS[kind]]
    if kind == "usagers":
        schema += [T.StructField("Ligne_source", T.LongType(), False), T.StructField("Fichier_source", T.StringType(), False)]
    quality[kind] = {"raw_rows": count, "rows_after_exact_dedup": len(records),
                     "exact_duplicates_removed": count - len(records), "examples": duplicate_examples,
                     "missing_optional_columns": sorted(set(COLUMNS[kind]) - set(names))}
    return spark.createDataFrame(records, T.StructType(schema))


def unique(table, keys):
    bad = table.groupBy(*keys).count().where(F.col("count") > 1).limit(3).collect()
    if bad:
        raise RuntimeError(f"Cle non unique {keys}: {[row.asDict() for row in bad]}")
    return table


def issue(table, condition):
    affected = table.where(condition)
    return {"rows": affected.count(),
            "examples": [row.asDict() for row in affected.orderBy("Usager_ID").select("Usager_ID", "Num_Acc", "an", "an_nais", "hrmn", "lat", "long", "grav", "sexe", "_raw_lat", "_raw_long", "_raw_an_nais", "_raw_hrmn").limit(3).collect()]}


def transform(spark, paths, report):
    tables = {kind: read_table(spark, paths[kind], kind, report["quality"]) for kind in COLUMNS}
    users = tables["usagers"]
    n = users.count()
    caract = unique(tables["caract"], ["Num_Acc"]).withColumn("_caract_match", F.lit(True))
    vehicles = unique(tables["vehicules"], ["Num_Acc", "id_vehicule"]).withColumn("_vehicule_match", F.lit(True))
    locations = tables["lieux"].groupBy("Num_Acc").agg(
        *[F.collect_set(name).alias("_" + name) for name in ["catr", "surf", "vma"]],
        F.count("*").alias("Nb_lieux_source"))
    conflicts = {}
    for name in ["catr", "surf", "vma"]:
        affected = locations.where(F.size("_" + name) > 1)
        conflicts[name] = {"accidents": affected.count(),
                           "fallback": None if name == "vma" else "0",
                           "examples": [row.asDict() for row in affected.orderBy("Num_Acc").select("Num_Acc", F.sort_array("_" + name).alias("source_values"), "Nb_lieux_source").limit(3).collect()]}
    report["quality"]["lieux"]["conflicting_values"] = conflicts
    for name in ["catr", "surf", "vma"]:
        locations = locations.withColumn(name, F.when(F.size("_" + name) == 1, F.element_at("_" + name, 1)).otherwise(F.lit(None if name == "vma" else "0")))
    locations = locations.drop("_catr", "_surf", "_vma").withColumn("_lieux_match", F.lit(True))
    report["quality"]["lieux"]["accidents_with_multiple_rows"] = locations.where(F.col("Nb_lieux_source") > 1).count()
    table = users
    joins = []
    for name, right, keys in [("caract", caract, ["Num_Acc"]), ("lieux", locations, ["Num_Acc"]), ("vehicules", vehicles, ["Num_Acc", "id_vehicule"])]:
        table = table.join(right, keys, "left")
        joined_count = table.count()
        if joined_count != n:
            raise RuntimeError(f"Multiplication des usagers apres jointure {name}: {n} -> {joined_count}")
        joins.append({"table": name, "before": n, "after": joined_count})
    table = table.withColumn("Usager_ID", F.concat_ws("/", "Fichier_source", F.col("Ligne_source").cast("string")))
    for name in ["lat", "long", "an_nais", "hrmn"]:
        table = table.withColumn("_raw_" + name, F.col(name))
    # try_cast assure que les codes absents ou invalides restent nuls avec Spark ANSI.
    for name in ["jour", "mois", "an", "grav", "sexe", "an_nais", "lum", "atm", "catr", "catu", "catv"]:
        table = table.withColumn(name, F.expr(f"try_cast(`{name}` as bigint)"))
    table = table.withColumn("Date", F.expr("try_cast(concat(an, '-', mois, '-', jour) as date)"))
    age = F.col("an") - F.col("an_nais")
    table = table.withColumn("Age", F.when(age.between(0, 120), age))
    groups = F.when(F.col("Age").isNull(), "Inconnu")
    for threshold, label in [(18, "00-17 ans"), (25, "18-24 ans"), (35, "25-34 ans"), (45, "35-44 ans"), (55, "45-54 ans"), (65, "55-64 ans"), (75, "65-74 ans")]:
        groups = groups.when(F.col("Age") < threshold, label)
    table = table.withColumn("Tranche_age", groups.otherwise("75 ans et plus"))
    time_text = F.lpad(F.regexp_replace(F.trim("hrmn"), ":", ""), 4, "0")
    hour = F.substring(time_text, 1, 2).try_cast("bigint")
    minute = F.substring(time_text, 3, 2).try_cast("bigint")
    # Plus strict que la requete d'origine : les minutes invalides sont rejetees aussi.
    valid_time = (F.length(F.regexp_replace(F.trim("hrmn"), ":", "")) <= 4) & time_text.rlike("^[0-9]{4}$") & hour.between(0, 23) & minute.between(0, 59)
    table = table.withColumn("Heure", F.when(valid_time, hour))
    table = table.withColumn("Tranche_horaire", F.when(F.col("Heure").isNull(), "Inconnu").when(F.col("Heure") < 6, "00h-05h").when(F.col("Heure") < 12, "06h-11h").when(F.col("Heure") < 18, "12h-17h").otherwise("18h-23h"))
    for name, limit in [("lat", 90), ("long", 180)]:
        value = F.regexp_replace(F.col(name), ",", ".").try_cast("double")
        table = table.withColumn(name, F.when(value.between(-limit, limit) & (value != 0) & ~F.isnan(value), value))
    for target, (source, labels) in LABELS.items():
        mapping = F.create_map(*[F.lit(value) for pair in labels.items() for value in pair])
        table = table.withColumn(target, F.coalesce(mapping[F.col(source)], F.lit("Inconnu")))
    table = table.cache()
    report["joins"] = joins
    report["quality"]["transformed"] = {
        name: issue(table, condition) for name, condition in {
            "missing_caract_match": F.col("_caract_match").isNull(),
            "missing_lieux_match": F.col("_lieux_match").isNull(),
            "missing_vehicule_match": F.col("_vehicule_match").isNull(),
            "invalid_or_missing_age": F.col("Age").isNull(),
            "invalid_or_missing_date": F.col("Date").isNull(),
            "invalid_or_missing_time": F.col("Heure").isNull(),
            "invalid_or_missing_coordinates": F.col("lat").isNull() | F.col("long").isNull(),
            "unknown_gravity": F.col("Gravite") == "Inconnu",
            "unknown_sex": F.col("Sexe_libelle") == "Inconnu",
            "unknown_weather": F.col("Meteo") == "Inconnu",
            "unknown_luminosity": F.col("Luminosite") == "Inconnu",
            "unknown_road": F.col("Route") == "Inconnu",
        }.items()}
    unique(table, ["Usager_ID"])
    report["usagers_rows"] = n
    report["accidents"] = table.select("Num_Acc").distinct().count()
    return table.drop("_caract_match", "_lieux_match", "_vehicule_match", "_raw_lat", "_raw_long", "_raw_an_nais", "_raw_hrmn")


def main():
    start = datetime.now(timezone.utc)
    run_id = start.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    manifest_path = ROOT / "data/raw/baac-2025/manifest.json"
    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes)
    raw_bytes = sum(info["bytes"] for info in manifest["files"].values())
    if not 1_000_000 <= raw_bytes <= 5_000_000:
        raise RuntimeError("Donnees brutes hors limite 1-5 Mo")
    raw_version = sha256(manifest_bytes)[:16]
    bucket = os.environ["S3_BUCKET"]
    client = s3_client()
    raw_prefix = f"baac/2025/raw/{raw_version}"
    processed_prefix = f"baac/2025/processed/{run_id}"
    report = {"environment": "LOCAL_DOCKER", "run_id": run_id, "started_at_utc": start.isoformat(),
              "versions": {name: importlib.metadata.version(name) for name in ["pyspark", "duckdb", "boto3", "pyarrow"]},
              "raw_csv_bytes": raw_bytes, "raw_prefix": f"s3://{bucket}/{raw_prefix}",
              "processed_prefix": f"s3://{bucket}/{processed_prefix}", "quality": {},
              "s3_raw_objects": [], "s3_processed_objects": [],
              "scope": "Extrait deterministe BAAC 2025; execution locale, aucune preuve Onyxia."}
    output = ROOT / "data/processed" / run_id
    output.mkdir(parents=True, exist_ok=False)
    evidence = ROOT / "evidence/local-pipeline" / run_id
    evidence.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(prefix="baac-s3-") as temp:
        paths = {}
        for kind, info in manifest["files"].items():
            source = manifest_path.parent / info["filename"]
            payload = source.read_bytes()
            if len(payload) != info["bytes"] or sha256(payload) != info["sha256"]:
                raise RuntimeError(f"Source brute modifiee : {source}")
            key = raw_prefix + "/" + info["filename"]
            recovered = put_verified(client, bucket, key, payload)
            path = Path(temp) / info["filename"]
            path.write_bytes(recovered)
            paths[kind] = path
            report["s3_raw_objects"].append({"key": key, "bytes": len(payload), "sha256": sha256(payload)})
        put_verified(client, bucket, raw_prefix + "/manifest.json", manifest_bytes)
        spark = (SparkSession.builder.master("local[2]").appName("baac-local-pipeline")
                 .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "4").getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            table = transform(spark, paths, report)
            table.write.mode("errorifexists").parquet(str(output / "usagers_enrichis"))
            dimensions = ["Tranche_age", "Luminosite", "Route", "Gravite"]
            summary = table.groupBy(*dimensions).agg(F.count("*").alias("Nb_usagers"), F.countDistinct("Num_Acc").alias("Nb_accidents"))
            # L'export est borne par le nombre de combinaisons de categories.
            rows = [row.asDict() for row in summary.orderBy(*dimensions).collect()]
            with (output / "synthese.csv").open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=dimensions + ["Nb_usagers", "Nb_accidents"])
                writer.writeheader()
                writer.writerows(rows)
            report["summary_groups"] = len(rows)
        finally:
            spark.stop()
    # Verification autonome depuis les CSV bruts, sans importer les transformations Spark.
    from verify_baac import verify
    report["independent_verification"] = verify(manifest_path.parent, output)
    for path in sorted(output.rglob("*")):
        if path.is_file() and not path.name.startswith("."):
            payload = path.read_bytes()
            key = processed_prefix + "/" + str(path.relative_to(output))
            put_verified(client, bucket, key, payload)
            report["s3_processed_objects"].append({"key": key, "bytes": len(payload), "sha256": sha256(payload)})
    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    report["status"] = "PASS"
    encoded = (json.dumps(report, ensure_ascii=False, indent=2) + "\n").encode()
    (evidence / "run.json").write_bytes(encoded)
    put_verified(client, bucket, processed_prefix + "/run.json", encoded)
    print(json.dumps({key: report[key] for key in ["run_id", "status", "accidents", "usagers_rows", "raw_csv_bytes", "raw_prefix", "processed_prefix", "independent_verification"]}, ensure_ascii=False, indent=2), flush=True)
    print("BAAC_PIPELINE_PASS", evidence / "run.json", flush=True)


if __name__ == "__main__":
    main()
