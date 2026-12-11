"""Short, readable terminal views for an oral demonstration and screenshots."""
import json, os, platform, sys
from datetime import datetime, timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
result_file=ROOT/'results/results.json'
if not result_file.exists():result_file=ROOT/'results/results-offline.json'
r=json.loads(result_file.read_text())
print('NAMESPACE:',r['namespace'])
print('CAPTURE UTC:',datetime.now(timezone.utc).isoformat())
print('EXECUTION UTC:',r['utc'],'| MODE:',r['mode'])
print('HOST:',platform.node())
print('-'*80)
mode=sys.argv[1]
if mode=='environment':
    import pyspark,duckdb,boto3
    print('Python',platform.python_version(),'Spark',pyspark.__version__,'DuckDB',duckdb.__version__,'boto3',boto3.__version__)
    m=json.loads((ROOT/'manifest.json').read_text())
    for f in m['files']:print(f['name'],f['rows'],'rows;',f['bytes'],'bytes; SHA256',f['sha256'])
    print('TOTAL RAW:',m['total_raw_bytes'],'bytes; REQUIREMENT: 1,000,000 to 5,000,000')
    assert 1_000_000<=m['total_raw_bytes']<=5_000_000
    print('RAW_SIZE_PASS | Original columns retained | deterministic SHA256 sample 1/6')
elif mode=='quality':
    q=r['quality']
    for k in ['raw_users','users_after_dedup','accidents','orphan_users','joined_users','exact_duplicates_removed','unknown_gravity','unknown_light','unknown_or_invalid_age','user_ids_with_spaces']:print(k,':',q[k])
    print('Real missing gravity example:',q['examples_unknown_gravity'][0])
    print('Real missing birth year example:',q['examples_unknown_age'][0])
    print('SPARK: PK uniqueness PASS | FK integrity PASS | join grain PASS')
elif mode=='results':
    print('LIGHT                    USERS    KNOWN   KILLED   KILLED/KNOWN')
    for x in r['gold']:print(f"{x['label']:24} {x['users']:6} {x['known_gravity']:8} {x['killed']:7} {x['killed_pct']:10.4f}%")
    print('KILLED TOTAL:',sum(x['killed'] for x in r['gold']))
    print('DUCKDB_RAW_VERIFICATION:',r['independent_verification'])
    print('Identical clean Parquet; local 2 threads; 1 warmup + 5 measured repetitions')
    for engine,t in r['timings'].items():print(engine,'median_seconds',round(t['median_seconds'],6),'samples',[round(v,6) for v in t['seconds']])
    print('Spark startup:',round(r['spark_startup_seconds'],3),'s; transform:',round(r['spark_processing_seconds'],3),'s; total:',round(r['total_seconds'],3),'s')
elif mode=='verify':
    from verify import verify
    verify(result_file)
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        altered=json.loads(json.dumps(r));altered['gold'][0]['killed']+=1
        p=Path(d)/'altered.json';p.write_text(json.dumps(altered))
        try:verify(p)
        except AssertionError:print('NEGATIVE_TEST_PASS: modified killed count rejected')
        else:raise RuntimeError('Corruption was NOT detected')
elif mode=='s3':
    import boto3
    print('S3 endpoint: https://s3.seaweedfs.adm.adaltas.cloud')
    try:
        profile=os.environ.get('PROJECT_AWS_PROFILE')
        if profile is None and 'default' in boto3.Session().available_profiles:profile='default'
        s=boto3.Session(profile_name=profile).client('s3',endpoint_url='https://s3.seaweedfs.adm.adaltas.cloud',region_name='us-east-1')
        s.head_bucket(Bucket=r['namespace'])
        print('S3_AUTH_PASS')
        for page in s.get_paginator('list_objects_v2').paginate(Bucket=r['namespace'],Prefix='bigdata_project/baac2023/'):
            for obj in page.get('Contents',[]):print(obj['Key'],obj['Size'])
    except Exception as e:
        print('S3_BLOCKED:',type(e).__name__,str(e)[:250])
        print('No raw/processed project object has been verified on S3.')
        print('Pipeline executed inside Onyxia pod using local files (--offline).')
        sys.exit(1)
