"""Verification SQL autonome DuckDB, relisant les quatre CSV bruts."""
import argparse
import json
from pathlib import Path

import duckdb


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def verify(raw_dir, processed_dir):
    manifest = json.loads((raw_dir / "manifest.json").read_text())
    with duckdb.connect() as con:
        for kind, info in manifest["files"].items():
            path = literal(raw_dir / info["filename"])
            con.execute(f"CREATE VIEW {kind} AS SELECT DISTINCT * FROM read_csv({path}, delim=';', header=true, all_varchar=true)")
        for kind, keys in [("caract", "Num_Acc"), ("vehicules", "Num_Acc, id_vehicule")]:
            duplicates = con.execute(f"SELECT count(*) FROM (SELECT {keys} FROM {kind} GROUP BY {keys} HAVING count(*) > 1)").fetchone()[0]
            if duplicates:
                raise RuntimeError(f"DuckDB : cles en double dans {kind}")
        con.execute("""
            CREATE VIEW locations AS
            SELECT Num_Acc,
              CASE WHEN count(DISTINCT nullif(catr, '')) = 1 THEN min(nullif(catr, '')) ELSE '0' END AS catr
            FROM lieux GROUP BY Num_Acc;
            CREATE VIEW joined AS
            SELECT u.Num_Acc, u.id_usager, u.id_vehicule,
                   try_cast(c.an AS BIGINT) - try_cast(u.an_nais AS BIGINT) AS raw_age,
                   try_cast(c.lum AS INTEGER) AS lum, try_cast(l.catr AS INTEGER) AS catr,
                   try_cast(u.grav AS INTEGER) AS grav
            FROM usagers u
            LEFT JOIN caract c ON u.Num_Acc = c.Num_Acc
            LEFT JOIN locations l ON u.Num_Acc = l.Num_Acc
            LEFT JOIN vehicules v ON u.Num_Acc = v.Num_Acc AND u.id_vehicule = v.id_vehicule;
            CREATE VIEW classified AS
            SELECT *,
              CASE WHEN raw_age IS NULL OR raw_age < 0 OR raw_age > 120 THEN 'Inconnu'
                WHEN raw_age < 18 THEN '00-17 ans' WHEN raw_age < 25 THEN '18-24 ans'
                WHEN raw_age < 35 THEN '25-34 ans' WHEN raw_age < 45 THEN '35-44 ans'
                WHEN raw_age < 55 THEN '45-54 ans' WHEN raw_age < 65 THEN '55-64 ans'
                WHEN raw_age < 75 THEN '65-74 ans' ELSE '75 ans et plus' END AS Tranche_age,
              CASE lum WHEN 1 THEN 'Plein jour' WHEN 2 THEN 'Crepuscule ou aube'
                WHEN 3 THEN 'Nuit sans eclairage public' WHEN 4 THEN 'Nuit eclairage public eteint'
                WHEN 5 THEN 'Nuit eclairage public allume' ELSE 'Inconnu' END AS Luminosite,
              CASE catr WHEN 0 THEN 'Plusieurs categories ou inconnue' WHEN 1 THEN 'Autoroute'
                WHEN 2 THEN 'Route nationale' WHEN 3 THEN 'Route departementale'
                WHEN 4 THEN 'Voie communale' WHEN 5 THEN 'Hors reseau public'
                WHEN 6 THEN 'Parc de stationnement' WHEN 7 THEN 'Route metropolitaine'
                WHEN 9 THEN 'Autre' ELSE 'Inconnu' END AS Route,
              CASE grav WHEN 1 THEN 'Indemne' WHEN 2 THEN 'Tue' WHEN 3 THEN 'Blesse hospitalise'
                WHEN 4 THEN 'Blesse leger' ELSE 'Inconnu' END AS Gravite
            FROM joined;
            CREATE VIEW expected AS
            SELECT Tranche_age, Luminosite, Route, Gravite,
                   count(*) AS Nb_usagers, count(DISTINCT Num_Acc) AS Nb_accidents
            FROM classified GROUP BY ALL;
        """)
        con.execute(f"CREATE VIEW actual AS SELECT * FROM read_csv({literal(processed_dir / 'synthese.csv')}, header=true)")
        con.execute(f"CREATE VIEW enriched AS SELECT * FROM read_parquet({literal(processed_dir / 'usagers_enrichis/*.parquet')})")
        rows = con.execute("SELECT count(*) FROM usagers").fetchone()[0]
        accidents = con.execute("SELECT count(DISTINCT Num_Acc) FROM usagers").fetchone()[0]
        enriched_rows, unique_ids = con.execute("SELECT count(*), count(DISTINCT Usager_ID) FROM enriched").fetchone()
        if enriched_rows != rows or unique_ids != rows:
            raise RuntimeError("DuckDB : cardinalite ou identifiant usager incorrect")
        differences = con.execute("""
            SELECT count(*) FROM (
                (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
                UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))
        """).fetchone()[0]
        # Compare aussi les dimensions par usager (multiensemble), pas seulement les totaux.
        row_differences = con.execute("""
            SELECT count(*) FROM (
              (SELECT Num_Acc,id_usager,id_vehicule,Tranche_age,Luminosite,Route,Gravite FROM classified
               EXCEPT ALL SELECT Num_Acc,id_usager,id_vehicule,Tranche_age,Luminosite,Route,Gravite FROM enriched)
              UNION ALL
              (SELECT Num_Acc,id_usager,id_vehicule,Tranche_age,Luminosite,Route,Gravite FROM enriched
               EXCEPT ALL SELECT Num_Acc,id_usager,id_vehicule,Tranche_age,Luminosite,Route,Gravite FROM classified))
        """).fetchone()[0]
        if differences or row_differences:
            raise RuntimeError(f"Desaccord Spark / DuckDB : {differences} groupes, {row_differences} lignes")
        groups = con.execute("SELECT count(*) FROM expected").fetchone()[0]
        # Les nombres d'accidents sont distincts DANS chaque groupe, donc non additifs.
        gravity = dict(con.execute("SELECT Gravite, count(*) FROM classified GROUP BY Gravite ORDER BY Gravite").fetchall())
        return {"status": "PASS", "engine": "DuckDB", "source": "quatre CSV bruts, transformations SQL independantes",
                "usagers": rows, "accidents": accidents, "summary_groups_checked": groups,
                "summary_differences": differences, "enriched_row_differences": row_differences,
                "gravity_counts": gravity}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("processed_dir", type=Path)
    parser.add_argument("--raw-dir", type=Path, default=Path(__file__).resolve().parents[1] / "data/raw/baac-2025")
    args = parser.parse_args()
    print(json.dumps(verify(args.raw_dir, args.processed_dir), ensure_ascii=False, indent=2))
