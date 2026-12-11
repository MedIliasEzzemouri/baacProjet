"""Build an immutable, documented 1/6 accident-level sample of BAAC 2023.

Original columns and selected records are retained; all users of a selected
accident are retained. The complete upstream downloads are temporary only.
"""
import csv, hashlib, io, json, shutil, tempfile, urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE = 'https://static.data.gouv.fr/resources/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2023/'
SOURCES = {'caract.csv': BASE+'20241028-103125/caract-2023.csv',
           'usagers.csv': BASE+'20241023-153328/usagers-2023.csv'}

def selected(key):
    return int(hashlib.sha256(key.strip().encode()).hexdigest()[:8], 16) % 6 == 0

def main():
    raw=ROOT/'data/raw'; raw.mkdir(parents=True,exist_ok=True)
    manifest={'created_utc':datetime.now(timezone.utc).isoformat(),
      'source':'ONISR / Ministere de l interieur / data.gouv.fr',
      'license':'Licence Ouverte / Open Licence (see source dataset)',
      'year':2023, 'selection':'int(sha256(trim(Num_Acc)).hexdigest()[:8],16) % 6 == 0',
      'scope':'Selected accidents and ALL corresponding users; all original columns. Not the full national dataset.',
      'files':[]}
    for name,url in SOURCES.items():
        h=hashlib.sha256(); count=kept=0
        with tempfile.TemporaryFile() as tmp:
            with urllib.request.urlopen(url,timeout=120) as r:
                while block:=r.read(1024*1024): h.update(block);tmp.write(block)
            tmp.seek(0)
            reader=csv.DictReader(io.TextIOWrapper(tmp,encoding='utf-8-sig',newline=''),delimiter=';')
            with (raw/name).open('w',encoding='utf-8',newline='') as out:
                writer=csv.DictWriter(out,fieldnames=reader.fieldnames,delimiter=';',lineterminator='\n');writer.writeheader()
                key='Num_Acc' if 'Num_Acc' in reader.fieldnames else 'Accident_Id'
                for row in reader:
                    count+=1
                    if selected(row[key]):writer.writerow(row);kept+=1
        b=(raw/name).read_bytes()
        manifest['files'].append(dict(name=name,url=url,source_sha256=h.hexdigest(),source_rows=count,rows=kept,bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
        print('RAW',name,'rows',kept,'bytes',len(b),flush=True)
    manifest['total_raw_bytes']=sum(f['bytes'] for f in manifest['files'])
    assert 1_000_000 <= manifest['total_raw_bytes'] <= 5_000_000,manifest['total_raw_bytes']
    (ROOT/'manifest.json').write_text(json.dumps(manifest,indent=2))
    print('RAW_SIZE_PASS',manifest['total_raw_bytes'],'UTC',manifest['created_utc'])

if __name__=='__main__': main()
