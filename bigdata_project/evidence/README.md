# Preuves - execution Onyxia S3 du 11 decembre 2026

- 01_environment.jpg : namespace, UTC, versions, tailles et SHA256 des CSV.
- 02_quality.jpg : compteurs Spark, grain des jointures et exemples reels.
- 03_results_tests.jpg : cinq groupes de luminosite, concordance DuckDB,
  benchmark, verification autonome Python et detection d'un resultat altere.
- 04_s3_status.jpg : contenus raw et processed du vrai bucket S3, empreintes
  des bruts relus, egalite octet par octet du CSV Gold et verification des
  Parquet publies avec DuckDB.

Les quatre images sont des captures du navigateur Jupyter reel. Le namespace
et l'horodatage UTC restent visibles. Les composants ont ete executes dans le
pod jupyter-pyspark-650024-0 ; Spark fonctionne en local[2], pas en cluster
Spark distribue. Les journaux pipeline-s3.log et python-verify-s3.log et le
fichier results/results.json contiennent les mesures de reference.

Les diagnostics anterieurs offline/403 sont conserves dans l'archive comme
historique et ne constituent pas les preuves de l'execution S3 finale.
Aucune cle ni aucun jeton ne doit etre ajoute dans ces fichiers.

Les images mentionnees sont conservees dans le workspace Onyxia.
