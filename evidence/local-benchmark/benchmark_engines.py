"""Mesure locale indicative : meme aggregation, memes Parquet, 3 repetitions."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics
import time

import duckdb
from pyspark.sql import SparkSession

root = Path('/workspace')
run_path = root / 'evidence/local-pipeline/20261211T003040Z-da3f5b6b/run.json'
run = json.loads(run_path.read_text())
parquet = root / 'data/processed' / run['run_id'] / 'usagers_enrichis'
query = '''SELECT Tranche_age, Luminosite, Route, Gravite,
           count(*) AS Nb_usagers, count(DISTINCT Num_Acc) AS Nb_accidents
           FROM input GROUP BY Tranche_age,Luminosite,Route,Gravite'''
report = {'environment':'LOCAL_DOCKER','started_at_utc':datetime.now(timezone.utc).isoformat(),
          'input_run':run['run_id'],'query':query,'repetitions':3,
          'input_parquet_bytes':sum(p.stat().st_size for p in parquet.glob('*.parquet')),
          'protocol':'Meme aggregation sur les memes Parquet locaux; session unique par moteur; pas de cache applicatif explicite; caches OS et JIT non controles; Spark puis DuckDB; 2 threads par moteur. Chronometre perf_counter, collecte incluse, demarrage separe. Ce microbenchmark ne compare pas les pipelines complets.',
          'engines':{}}
all_results = {}
start = time.perf_counter()
spark = (SparkSession.builder.master('local[2]').appName('baac-measured-alternative')
         .config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','4').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
report['engines']['spark'] = {'version':spark.version,'startup_s':time.perf_counter()-start,'iterations_s':[]}
try:
    for iteration in range(3):
        start = time.perf_counter()
        spark.read.parquet(str(parquet)).createOrReplaceTempView('input')
        rows = sorted(tuple(row) for row in spark.sql(query).collect())
        elapsed = time.perf_counter()-start
        report['engines']['spark']['iterations_s'].append(elapsed)
        all_results['spark'] = rows
        print('SPARK_ITERATION',iteration+1,elapsed,flush=True)
finally:
    spark.stop()
start = time.perf_counter()
con = duckdb.connect()
con.execute('SET threads=2')
report['engines']['duckdb'] = {'version':duckdb.__version__,'startup_s':time.perf_counter()-start,'iterations_s':[]}
try:
    for iteration in range(3):
        start = time.perf_counter()
        path_sql = "'" + str(parquet/'*.parquet').replace("'", "''") + "'"
        con.execute(f"CREATE OR REPLACE VIEW input AS SELECT * FROM read_parquet({path_sql})")
        rows = sorted(con.execute(query).fetchall())
        elapsed = time.perf_counter()-start
        report['engines']['duckdb']['iterations_s'].append(elapsed)
        all_results['duckdb'] = rows
        print('DUCKDB_ITERATION',iteration+1,elapsed,flush=True)
finally:
    con.close()
assert all_results['spark'] == all_results['duckdb']
for values in report['engines'].values():
    values['median_s'] = statistics.median(values['iterations_s'])
report['groups'] = len(all_results['spark'])
report['results_sha256'] = hashlib.sha256(json.dumps(all_results['spark'],ensure_ascii=False).encode()).hexdigest()
report['status'] = 'PASS'
report['finished_at_utc'] = datetime.now(timezone.utc).isoformat()
path = root / 'evidence/local-benchmark' / (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'.json')
path.parent.mkdir(parents=True,exist_ok=True)
with path.open('x') as out: json.dump(report,out,ensure_ascii=False,indent=2); out.write('\n')
print(json.dumps(report,ensure_ascii=False,indent=2),flush=True)
print('BAAC_BENCHMARK_PASS',path,flush=True)
