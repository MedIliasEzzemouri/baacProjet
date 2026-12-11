# BAAC 2023 - pipeline Onyxia

**Auteurs :** Ezzemouri Mohamed Ilias - Gendron Leo.

**Formation :** Framework Big Data | Groupe 6 | Promotion AI et Data.

**Prerequis :** Onyxia Jupyter-PySpark, Python 3.13, Java 21, Spark 4.1.1,
DuckDB 1.5.5, boto3 1.44.23. Copier le profil S3 personnel depuis Onyxia dans
le terminal ; le profil AWS `default` est prioritaire. Aucun secret dans Git.

**Dataset :** BAAC 2023, ONISR / Ministere de l'Interieur,
[data.gouv.fr](https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025),
Licence Ouverte. Telecharge le 11/12/2026 ; 2 CSV bruts, **2 499 665 octets**.
Extrait deterministe SHA256 d'environ 1/6 des accidents : 9 182 accidents et
tous leurs 21 192 usagers. Colonnes originales conservees. URLs exactes,
selection, effectifs et empreintes des sources/extraits : `manifest.json`.

**Problematique :** Comment varie la part d'usagers tues parmi ceux de gravite
connue selon la luminosite ? Comparaison complementaire en/hors agglomeration ;
les resultats de cet extrait ne sont ni causaux ni des estimations nationales.

**S3 verifie :** bucket `user-mi-ezzemouri-ece`, prefixes
`bigdata_project/baac2023/raw/` et `bigdata_project/baac2023/processed/` ;
endpoint `https://s3.seaweedfs.adm.adaltas.cloud`. Execution complete le
11/12/2026 a 17:05 UTC ; bruts relus et verifies SHA256, CSV/Parquet controles.

**Reproduction / reprise :** depuis `bigdata_project/` dans Jupyter :

```bash
uv venv --system-site-packages .venv
uv pip install --python .venv/bin/python boto3==1.44.23
export SPARK_LOCAL_IP=127.0.0.1
# Generer les CSV apres clone Git (deja inclus dans l'archive) :
.venv/bin/python src/prepare.py
set -o pipefail
.venv/bin/python -u src/pipeline.py 2>&1 | tee evidence/pipeline-s3.log
.venv/bin/python src/verify.py results/results.json
.venv/bin/python src/verify_s3.py
.venv/bin/python src/demo.py verify
```

Relancer les memes commandes pour reprendre ; elles remplacent les sorties et
prefixes dedies. Sorties : Parquet usagers, `gold_light.csv`, JSON de qualite,
mesures dans `benchmark/`, captures dans `evidence/` et `screenshot/`, PDF dans
`deliverables/`. Spark `local[2]` dans le pod ; aucun nouveau service Kubernetes.
`--offline` permet un diagnostic sans S3 et ne prouve pas le stockage objet.

**Depot Git public :** https://github.com/MedIliasEzzemouri/baacProjet

Ce depot contient uniquement la version BAAC 2023 executee sur Onyxia.
Les dix commits sur plusieurs jours et les contributions Git des deux membres
restent a etablir ; aucun commit ne sera antidate.
