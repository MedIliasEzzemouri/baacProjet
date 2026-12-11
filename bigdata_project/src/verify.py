"""Third check using only Python's csv module (no Spark-produced data).

Usage: python src/verify.py results/results.json
"""
import csv, hashlib, json, sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]

def verify(result_path):
    result=json.loads(Path(result_path).read_text());m=json.loads((ROOT/'manifest.json').read_text())
    assert 1_000_000 <= m['total_raw_bytes'] <= 5_000_000
    for item in m['files']:
        b=(ROOT/'data/raw'/item['name']).read_bytes()
        assert len(b)==item['bytes'] and hashlib.sha256(b).hexdigest()==item['sha256']
    with (ROOT/'data/raw/caract.csv').open() as f:
        rows=list(csv.DictReader(f,delimiter=';'))
    c={x.get('Num_Acc',x.get('Accident_Id')).strip():int(x['lum']) for x in rows}
    assert len(c)==len(rows)
    counts=defaultdict(lambda:[0,0,0]); seen=set();users=0
    with (ROOT/'data/raw/usagers.csv').open() as f:
        for u in csv.DictReader(f,delimiter=';'):
            full=tuple(u.items())
            if full in seen:continue
            seen.add(full);users+=1
            g=int(u['grav']); z=counts[c[u['Num_Acc'].strip()]]
            z[0]+=1;z[1]+=g in (1,2,3,4);z[2]+=g==2
    observed={r['lum']:[r['users'],r['known_gravity'],r['killed']] for r in result['gold']}
    assert dict(counts)==observed,(dict(counts),observed)
    assert users==result['quality']['joined_users']
    print('NAMESPACE',result['namespace'],'UTC',datetime.now(timezone.utc).isoformat())
    print('PYTHON_RAW_VERIFICATION_PASS',users,'users',len(c),'accidents',sum(x[2] for x in counts.values()),'killed')

if __name__=='__main__':verify(sys.argv[1] if len(sys.argv)>1 else ROOT/'results/results.json')
