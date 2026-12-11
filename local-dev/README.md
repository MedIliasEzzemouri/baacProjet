# Environnement local - MacBook

Ce kit se place dans `/Users/iliasezzemouri/Documents/projetbigdata/local-dev`.
Il prepare les dependances sans choisir ni remplacer le sujet ou le dataset existant.
Le prerequis sur le Mac est Docker Desktop, demarre et configure pour les conteneurs Linux,
ainsi que Python 3 pour generer la configuration locale. Java et les dependances du pipeline
sont installes dans l'image Docker, pas directement sur macOS.

## Demarrage

Depuis un terminal du Mac :

```bash
cd /Users/iliasezzemouri/Documents/projetbigdata/local-dev
python3 bootstrap.py
docker compose build app
docker compose up -d s3
docker compose run --rm app
```

Le premier build telecharge les images et les bibliotheques, dont PySpark.
Le test attend S3, ecrit puis relit un objet de diagnostic, et compare un calcul
Spark avec un calcul DuckDB. Le marqueur final est `LOCAL_ENVIRONMENT_CHECK_PASS`.
Un journal JSON date et explicitement marque **LOCAL_DOCKER** est ecrit dans
`../evidence/local-environment/`. Il s'agit d'un diagnostic, pas de resultats du projet.

## Executer le code du projet

Le dossier parent est monte dans `/workspace`. Par exemple, une fois que le projet
contient effectivement le fichier `src/pipeline.py` :

```bash
docker compose run --rm app python src/pipeline.py
docker compose logs s3
docker compose down
```

`docker compose down` conserve le volume S3. Un redemarrage `up -d s3` reutilise
les donnees. Le port S3 du Mac est `http://127.0.0.1:8333` ; depuis l'application
en conteneur, utiliser `http://s3:8333`. Le client Python doit demander l'adressage
S3 par chemin. Ne pas reutiliser les anciens mots de passe Onyxia dans ce kit.

## Dependances et extensions

- Python 3.12, Java 17, PySpark 4.1.0, DuckDB, boto3, pandas et PyArrow.
- SeaweedFS 4.57 fournit le stockage S3 local, avec un volume persistant.
- Les versions Python resolues sont consignees dans `uv.lock`.
- Les trois images Docker sont figees par digest ; leurs manifests declares Linux ARM64 et AMD64 ont ete verifies.
- `dbt`, `trino` et `report` sont des extras facultatifs du pyproject ; leurs serveurs
  et leurs configurations ne sont pas inclus. Ne les activer qu'apres inspection du
  vrai projet. Le montage S3 Hadoop de Spark (s3a://) et les JAR Iceberg ne sont pas
  configures automatiquement : adapter au pipeline existant et tester les connecteurs.

## Conformite du rendu

Lire `Framework_Big_Data_project.md`. Le sujet demande un dataset different des labs,
de 1 a 5 Mo, une verification independante d'un resultat, un depot public avec
au moins 10 commits reels sur plusieurs jours et les contributions de deux auteurs,
et un rapport PDF de quatre pages maximum. Ne pas antidater ni inventer de commits.
Les consignes exigent S3 **Onyxia** et des preuves sur le cluster : une execution locale
doit rester identifiee comme telle et necessite l'accord de l'enseignante pour remplacer
cette exigence. Ne pas presenter ce diagnostic local comme une execution Onyxia.

## Sources techniques

- https://github.com/seaweedfs/seaweedfs/wiki/Quick-Start-with-weed-mini
- https://github.com/seaweedfs/seaweedfs/releases/tag/4.57
- https://spark.apache.org/docs/4.1.0/api/python/getting_started/install.html
- https://docs.astral.sh/uv/guides/integration/docker/
