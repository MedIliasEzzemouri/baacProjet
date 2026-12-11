"""Read and validate the raw and published datasets from the real Onyxia S3."""
import hashlib,json,os,tempfile
from datetime import datetime,timezone
from pathlib import Path
import boto3,duckdb
from botocore.config import Config
ROOT=Path(__file__).resolve().parents[1]
r=json.loads((ROOT/'results/results.json').read_text())
m=json.loads((ROOT/'manifest.json').read_text())
bucket=os.environ.get('PROJECT_BUCKET','user-mi-ezzemouri-ece')
prefix=os.environ.get('PROJECT_PREFIX','bigdata_project/baac2023')
profile=os.environ.get('PROJECT_AWS_PROFILE')
if profile is None and 'default' in boto3.Session().available_profiles:profile='default'
s=boto3.Session(profile_name=profile).client('s3',endpoint_url=os.environ.get('PROJECT_S3_ENDPOINT','https://s3.seaweedfs.adm.adaltas.cloud'),region_name='us-east-1',config=Config(s3={'addressing_style':'path'}))
print('NAMESPACE:',r['namespace'])
print('UTC:',datetime.now(timezone.utc).isoformat())
print('EXECUTION UTC:',r['utc'],'MODE:',r['mode'])
print('BUCKET:',bucket,'PREFIX:',prefix)
objects=[]
for page in s.get_paginator('list_objects_v2').paginate(Bucket=bucket,Prefix=prefix+'/'):
    objects.extend(page.get('Contents',[]))
for obj in objects:print(obj['Key'][len(prefix)+1:],obj['Size'],'bytes')
for item in m['files']:
    stream=s.get_object(Bucket=bucket,Key=f"{prefix}/raw/{item['name']}")['Body']
    with stream:b=stream.read()
    assert len(b)==item['bytes'] and hashlib.sha256(b).hexdigest()==item['sha256']
print('S3_RAW_SHA256_PASS',m['total_raw_bytes'],'bytes')
stream=s.get_object(Bucket=bucket,Key=f'{prefix}/processed/gold_light.csv')['Body']
with stream:gold=stream.read()
assert gold==(ROOT/'results/gold_light.csv').read_bytes()
print('S3_GOLD_BYTES_MATCH_PASS',len(gold),'bytes')
with tempfile.TemporaryDirectory() as d:
    parquet=[obj for obj in objects if obj['Key'].endswith('.parquet')]
    assert parquet,'Published Parquet missing'
    for obj in parquet:s.download_file(bucket,obj['Key'],str(Path(d)/Path(obj['Key']).name))
    db=duckdb.connect();db.execute('SET threads=2');db.read_parquet(str(Path(d)/'*.parquet')).create_view('published')
    rows=db.execute('SELECT lum, count(*), sum(CASE WHEN grav IN (1,2,3,4) THEN 1 ELSE 0 END), sum(CASE WHEN grav=2 THEN 1 ELSE 0 END) FROM published GROUP BY lum ORDER BY lum').fetchall()
    assert rows==[(x['lum'],x['users'],x['known_gravity'],x['killed']) for x in r['gold']]
    print('DUCKDB_S3_PARQUET_PASS',sum(x[1] for x in rows),'users',sum(x[3] for x in rows),'killed;',len(rows),'groups')
    db.close()
print('S3_VERIFICATION_PASS | raw + processed objects read and checked')
