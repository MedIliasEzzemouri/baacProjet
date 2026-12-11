"""Extrait des accidents complets, sans modifier les valeurs CSV sources."""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def prepare(cache, count):
    catalogue = json.loads((ROOT / "src/baac_sources.json").read_text())
    year = catalogue["year"]
    destination = ROOT / "data/raw" / f"baac-{year}"
    manifest_path = destination / "manifest.json"
    if destination.exists():
        if not manifest_path.exists():
            raise RuntimeError(f"Dossier existant incomplet, conserve : {destination}")
        manifest = json.loads(manifest_path.read_text())
        if manifest["sample_accidents"] != count:
            raise RuntimeError("Extrait existant avec une autre taille : aucun ecrasement.")
        for info in manifest["files"].values():
            path = destination / info["filename"]
            if sha256(path) != info["sha256"]:
                raise RuntimeError(f"Extrait existant modifie : {path}")
        print("BAAC_SAMPLE_REUSED", manifest_path, flush=True)
        return
    cache.mkdir(parents=True, exist_ok=True)
    tables = {}
    for kind, resource in catalogue["resources"].items():
        path = cache / resource["title"]
        if not path.exists():
            temporary = path.with_suffix(".download")
            print("DOWNLOAD", resource["title"], flush=True)
            with urllib.request.urlopen(resource["url"], timeout=120) as response:
                with temporary.open("xb") as output:
                    while chunk := response.read(1024 * 1024):
                        output.write(chunk)
            temporary.rename(path)
        if sha256(path) != resource["sha256"]:
            raise RuntimeError(f"Source differente de la version figee : {path}")
        with path.open(encoding="utf-8-sig", newline="") as handle:
            dialect = csv.Sniffer().sniff(handle.read(8192), delimiters=";,")
            handle.seek(0)
            reader = csv.reader(handle, delimiter=dialect.delimiter)
            header = next(reader)
            names = [name.strip().replace("\ufeff", "") for name in header]
            key = names.index("Num_Acc" if "Num_Acc" in names else "Accident_Id")
            source_records = list(reader)
            blank_records = sum(not row for row in source_records)
            rows = [row for row in source_records if row]
            if any(len(row) != len(header) for row in rows):
                raise RuntimeError(f"Nombre de colonnes invalide : {path}")
            if any(not row[key].strip() for row in rows):
                raise RuntimeError(f"Identifiant accident vide dans la source : {path}")
            tables[kind] = (header, key, rows, blank_records)
    _, key, rows, _ = tables["caract"]
    accidents = {row[key] for row in rows if row[key].strip()}
    if count > len(accidents):
        raise ValueError("Taille demandee superieure au nombre d'accidents disponibles.")
    rank = lambda value: (hashlib.sha256(f"baac-local-{year}:{value}".encode()).hexdigest(), value)
    selected = set(sorted(accidents, key=rank)[:count])
    destination.parent.mkdir(parents=True, exist_ok=True)
    # Publication atomique du dossier complet : aucun fichier utilisateur remplace.
    with tempfile.TemporaryDirectory(prefix=".baac-", dir=destination.parent) as temp:
        staging = Path(temp) / destination.name
        staging.mkdir()
        files = {}
        for kind, (header, key, rows, blank_records) in tables.items():
            subset = [row for row in rows if row[key] in selected]
            filename = f"{kind}_{year}.csv"
            path = staging / filename
            with path.open("w", encoding="utf-8", newline="") as output:
                writer = csv.writer(output, delimiter=";", lineterminator="\n")
                writer.writerow(header)
                writer.writerows(subset)
            files[kind] = {"filename": filename, "rows": len(subset),
                           "bytes": path.stat().st_size, "sha256": sha256(path),
                           "annual_source_rows": len(rows), "annual_blank_records_ignored": blank_records}
        total = sum(info["bytes"] for info in files.values())
        if not 1_000_000 <= total <= 5_000_000:
            raise RuntimeError(f"Extrait hors limite 1-5 Mo : {total} octets. Ajuster --accidents.")
        manifest = {"environment": "LOCAL_DOCKER", "prepared_at_utc": datetime.now(timezone.utc).isoformat(),
                    "year": year, "sample_accidents": count,
                    "selection": f"{count} plus petits SHA256('baac-local-{year}:' + Num_Acc); toutes les lignes associees, ordre source conserve",
                    "limitation": "Extrait deterministe, aucune inference causale ni estimation nationale.",
                    "raw_csv_bytes": total,
                    "selected_accident_ids_sha256": hashlib.sha256("\n".join(sorted(selected)).encode()).hexdigest(),
                    "sources": catalogue, "files": files}
        (staging / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
        staging.rename(destination)
    print(json.dumps({"raw_csv_bytes": total, "sample_accidents": count, "files": files}, indent=2), flush=True)
    print("BAAC_SAMPLE_READY", manifest_path, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", type=Path, help="Cache optionnel des CSV annuels (hors donnees brutes du projet).")
    parser.add_argument("--accidents", type=int, default=5000)
    args = parser.parse_args()
    if args.accidents <= 0:
        parser.error("--accidents doit etre positif")
    if args.cache_dir:
        prepare(args.cache_dir, args.accidents)
    else:
        with tempfile.TemporaryDirectory(prefix="baac-source-") as temp:
            prepare(Path(temp), args.accidents)
