# BAAC 2025 — pipeline local

**Auteurs :** noms et prenoms des deux membres a renseigner ; aucune contribution inventee.

**Prerequis :** Docker Desktop demarre (Linux ARM64/AMD64), Compose et Python 3 pour le bootstrap. Dependances verrouillees dans `local-dev/uv.lock` ; Java/Python 3.12 restent dans Docker.

**Dataset :** extrait deterministe des quatre CSV BAAC 2025, Ministere de l'Interieur/ONISR, [data.gouv.fr](https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025), licence ouverte `fr-lo`. Telechargement : 11 decembre 2026 ; 5 000 accidents, **2 197 091 octets** de CSV bruts (2,20 Mo). URLs, empreintes SHA256, date UTC, tailles et selection sont consignees dans `data/raw/baac-2025/manifest.json` ; les quatre fichiers annuels de 34,3 Mo sont telecharges temporairement pour regenerer l'extrait, sans etre integres au jeu brut du projet.

**Problematique :** comment se repartissent les usagers impliques et leur gravite selon l'age, la luminosite et la categorie de route dans cet extrait ? Selection : 5 000 plus petits SHA256 de `baac-local-2025:Num_Acc`, avec tous leurs lieux, vehicules et usagers. Ces proportions ne mesurent ni un risque d'accident ni une relation causale et ne sont pas des estimations nationales.

**Chemins S3 :** bucket local `bigdata-project-local`, bruts `baac/2025/raw/<empreinte-manifeste>/`, traites `baac/2025/processed/<run_id>/`. Chaque execution indique ses chemins exacts dans `evidence/local-pipeline/<run_id>/run.json`. Endpoint Mac `http://127.0.0.1:8333`, conteneur `http://s3:8333` ; boto3 assure les transferts et leur verification, Spark traite les objets relus depuis S3 sur disque temporaire (aucun connecteur Hadoop S3A necessaire).

**Reproduction :** depuis `local-dev/` :

```bash
python3 bootstrap.py
docker compose build app
docker compose up -d s3
docker compose run --rm app
docker compose run --rm app python src/prepare_baac.py
docker compose run --rm app python src/pipeline.py
# Verification autonome : remplacer RUN_ID par celui affiche.
docker compose run --rm app python src/verify_baac.py data/processed/RUN_ID
# Arret ; le volume S3 persiste. Relancer avec up -d s3.
docker compose down
```

Sorties : Parquet `usagers_enrichis/`, `synthese.csv` (age/luminosite/route/gravite), rapport de qualite avec exemples reels et verification SQL DuckDB depuis les CSV bruts. `Nb_accidents` est distinct par groupe, donc non additif. Les cles non uniques et la multiplication des usagers arretent le pipeline ; dates/ages/coordonnees invalides deviennent nuls et les codes inconnus sont libelles. La regle GPS zero → null vient de la requete originale ; les heures sont controlees aussi sur les minutes. `src/reference_baac.pq` conserve votre requete originale ; son catalogue Power Query n'etait pas fourni. Les fichiers `local-dev/` existants sont conserves. Preuves **LOCAL_DOCKER** uniquement ; le rendu Onyxia, les auteurs, l'historique Git reel et le rapport final restent a completer selon les consignes.
