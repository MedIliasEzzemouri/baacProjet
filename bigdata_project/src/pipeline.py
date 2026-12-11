"""BAAC: S3 staging, Spark transformations, independent DuckDB verification.

--offline explicitly skips S3; such a run is not proof of S3 execution.
The normal command requires S3 credentials from the environment/AWS profile.
"""
import argparse, csv, hashlib, json, os, platform, statistics, time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
import pyspark, duckdb

ROOT=Path(__file__).resolve().parents[1]
BUCKET=os.environ.get('PROJECT_BUCKET','user-mi-ezzemouri-ece')
PREFIX=os.environ.get('PROJECT_PREFIX','bigdata_project/baac2023')
LIGHT={1:'Plein jour',2:'Aube ou crepuscule',3:'Nuit sans eclairage',4:'Nuit eclairage eteint',5:'Nuit eclairage allume'}

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--offline',action='store_true');args=ap.parse_args()
    start=time.perf_counter(); utc=datetime.now(timezone.utc).isoformat()
    namespace=os.environ.get('KUBERNETES_NAMESPACE',BUCKET)
    out=ROOT/'results';out.mkdir(exist_ok=True)
    manifest=json.loads((ROOT/'manifest.json').read_text())
    raw=ROOT/'data/raw'; staging=ROOT/'data/staging';staging.mkdir(parents=True,exist_ok=True)
    s3=None; objects=[]
    print('NAMESPACE',namespace,'UTC',utc,'MODE','OFFLINE' if args.offline else 'S3',flush=True)
    if not args.offline:
        import boto3
        from botocore.config import Config
        profile=os.environ.get('PROJECT_AWS_PROFILE')
        if profile is None and 'default' in boto3.Session().available_profiles:profile='default'
        sess=boto3.Session(profile_name=profile)
        s3=sess.client('s3',endpoint_url=os.environ.get('PROJECT_S3_ENDPOINT','https://s3.seaweedfs.adm.adaltas.cloud'),region_name='us-east-1',config=Config(s3={'addressing_style':'path'},retries={'max_attempts':3}))
        for item in manifest['files']:
            name=item['name'];key=f'{PREFIX}/raw/{name}'
            s3.upload_file(str(raw/name),BUCKET,key)
            s3.download_file(BUCKET,key,str(staging/name))
            assert hashlib.sha256((staging/name).read_bytes()).hexdigest()==item['sha256']
            print('S3_ROUNDTRIP_SHA256_PASS',key,item['bytes'],flush=True)
        s3.upload_file(str(ROOT/'manifest.json'),BUCKET,f'{PREFIX}/manifest.json')
    else:
        import shutil
        for item in manifest['files']:shutil.copyfile(raw/item['name'],staging/item['name'])
    ingest_seconds=time.perf_counter()-start
    t=time.perf_counter()
    spark=(SparkSession.builder.master('local[2]').appName('baac2023-ezzemouri')
      .config('spark.driver.memory','512m').config('spark.sql.shuffle.partitions','2')
      .config('spark.ui.enabled','false').config('spark.driver.bindAddress','127.0.0.1')
      .config('spark.driver.host','127.0.0.1').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    startup_seconds=time.perf_counter()-t
    t=time.perf_counter()
    c0=spark.read.option('header',True).option('sep',';').csv(str(staging/'caract.csv'))
    u0=spark.read.option('header',True).option('sep',';').csv(str(staging/'usagers.csv'))
    ck='Num_Acc' if 'Num_Acc' in c0.columns else 'Accident_Id'
    c=c0.select(F.trim(F.col(ck)).alias('accident_id'),F.col('lum').cast('int'),F.col('agg').cast('int')).cache()
    assert c.count()==c.select('accident_id').distinct().count(),'Conflicting accident keys'
    u=u0.dropDuplicates().select(F.trim('Num_Acc').alias('accident_id'),F.regexp_replace('id_usager',r'[\s\u00a0]+','').alias('user_id'),F.col('grav').cast('int'),F.col('an_nais').cast('int')).cache()
    uraw=u0.count(); users=u.count()
    assert users==u.select('user_id').distinct().count(),'Conflicting user keys: inspect before continuing'
    orphan=u.join(c,'accident_id','left_anti').count();assert orphan==0,'Users without accident'
    silver=u.join(c,'accident_id','inner').withColumn('age',F.when((2023-F.col('an_nais')).between(0,120),2023-F.col('an_nais'))).cache()
    n=silver.count();assert n==users,'Join changed grain'
    quality={'raw_users':uraw,'users_after_dedup':users,'exact_duplicates_removed':uraw-users,
      'accidents':c.count(),'orphan_users':orphan,'joined_users':n,
      'unknown_gravity':silver.filter(~F.col('grav').isin(1,2,3,4)|F.col('grav').isNull()).count(),
      'unknown_light':silver.filter(~F.col('lum').isin(1,2,3,4,5)|F.col('lum').isNull()).count(),
      'unknown_or_invalid_age':silver.filter(F.col('age').isNull()).count(),
      'user_ids_with_spaces':u0.filter(F.col('id_usager').rlike(r'[\s\u00a0]')).count(),
      'examples_unknown_gravity':[r.asDict() for r in silver.filter(~F.col('grav').isin(1,2,3,4)).select('accident_id','user_id','grav').limit(3).collect()],
      'examples_unknown_age':[r.asDict() for r in silver.filter(F.col('age').isNull()).select('accident_id','user_id','an_nais').limit(3).collect()]}
    silver.write.mode('overwrite').parquet(str(out/'silver_users'))
    silver.createOrReplaceTempView('users')
    query='SELECT lum, COUNT(*) AS users, SUM(CASE WHEN grav IN (1,2,3,4) THEN 1 ELSE 0 END) AS known_gravity, SUM(CASE WHEN grav=2 THEN 1 ELSE 0 END) AS killed FROM users GROUP BY lum ORDER BY lum'
    gold=spark.sql(query);records=[r.asDict() for r in gold.collect()]
    for r in records:
        r['label']=LIGHT.get(r['lum'],'Inconnu');r['killed_pct']=100*r['killed']/r['known_gravity'] if r['known_gravity'] else None
    (out/'gold_light.csv').write_text('lum;label;users;known_gravity;killed;killed_pct\n'+''.join(f"{r['lum']};{r['label']};{r['users']};{r['known_gravity']};{r['killed']};{r['killed_pct']}\n" for r in records))
    stratified=[r.asDict() for r in spark.sql('SELECT lum, agg, COUNT(*) users, SUM(CASE WHEN grav IN (1,2,3,4) THEN 1 ELSE 0 END) known_gravity, SUM(CASE WHEN grav=2 THEN 1 ELSE 0 END) killed FROM users GROUP BY lum,agg ORDER BY lum,agg').collect()]
    processing_seconds=time.perf_counter()-t
    print('SPARK_QUALITY',json.dumps(quality),flush=True)
    print('SPARK_GOLD',json.dumps(records),flush=True)
    # Independent engine reads raw CSV, never the Spark-produced silver dataset.
    t=time.perf_counter(); db=duckdb.connect();db.execute('SET threads=2')
    db.read_csv(str(staging/'caract.csv'),delimiter=';',header=True,all_varchar=True).create_view('raw_c')
    db.read_csv(str(staging/'usagers.csv'),delimiter=';',header=True,all_varchar=True).distinct().create_view('raw_u')
    db.execute(f'CREATE VIEW independent AS SELECT try_cast(c.lum AS INTEGER) lum, try_cast(u.grav AS INTEGER) grav FROM raw_u u JOIN raw_c c ON trim(u.Num_Acc)=trim(c."{ck}")')
    independent=db.execute(query.replace('FROM users','FROM independent')).fetchall()
    expected=[(r['lum'],r['users'],r['known_gravity'],r['killed']) for r in records]
    assert independent==expected,(independent,expected)
    verify_seconds=time.perf_counter()-t
    print('DUCKDB_RAW_VERIFICATION_PASS',independent,flush=True)
    # Both engines use precisely the SAME clean local Parquet and same query;
    # initialization and one warmup are excluded from 5 measured repetitions.
    parquet=str(out/'silver_users'/'*.parquet')
    spark.read.parquet(str(out/'silver_users')).createOrReplaceTempView('bench')
    db.read_parquet(parquet).create_view('bench')
    bq=query.replace('FROM users','FROM bench')
    timings={}
    for name,run in [('spark',lambda:spark.sql(bq).collect()),('duckdb',lambda:db.execute(bq).fetchall())]:
        run();samples=[]
        for _ in range(5):
            t=time.perf_counter();run();samples.append(time.perf_counter()-t)
        timings[name]={'seconds':samples,'median_seconds':statistics.median(samples)}
    result={'utc':utc,'namespace':namespace,'host':platform.node(),'mode':'offline' if args.offline else 's3',
      'versions':{'python':platform.python_version(),'spark':pyspark.__version__,'duckdb':duckdb.__version__},
      'raw_bytes':manifest['total_raw_bytes'],'quality':quality,'gold':records,'stratified':stratified,
      'independent_verification':'PASS','timings':timings,'ingest_seconds':ingest_seconds,
      'spark_startup_seconds':startup_seconds,'spark_processing_seconds':processing_seconds,'duckdb_verification_seconds':verify_seconds}
    spark.stop();db.close()
    if s3:
        for path in out.rglob('*'):
            if path.is_file() and (path.name.endswith('.parquet') or path.name=='gold_light.csv'):
                key=f'{PREFIX}/processed/{path.relative_to(out).as_posix()}';s3.upload_file(str(path),BUCKET,key)
        objects=[]
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET,Prefix=PREFIX+'/'):
            objects.extend({'key':o['Key'],'bytes':o['Size']} for o in page.get('Contents',[]))
        result['s3_objects']=objects
    result['total_seconds']=time.perf_counter()-start
    dest=out/('results-offline.json' if args.offline else 'results.json');dest.write_text(json.dumps(result,indent=2))
    if s3:s3.upload_file(str(dest),BUCKET,f'{PREFIX}/evidence/results.json')
    print('BENCHMARK',json.dumps(timings),flush=True)
    print('S3_OBJECTS',json.dumps(objects),flush=True)
    print('PIPELINE_PASS',result['mode'],'elapsed_seconds',result['total_seconds'],'UTC',datetime.now(timezone.utc).isoformat(),flush=True)

if __name__=='__main__':main()
