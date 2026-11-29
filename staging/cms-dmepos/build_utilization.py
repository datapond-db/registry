"""Resumable, strict CMS DMEPOS utilization importer. Never publishes.

The frozen plan has one entry per official CSV/vintage. Source columns stay VARCHAR
to retain identifiers, suppression flags, blanks and precision. Numeric analysis
must explicitly cast the desired measure. Five UNION ALL BY NAME views expose
the series; physical tables and metadata retain exact per-vintage provenance.
"""
from pathlib import Path
import argparse,csv,hashlib,json,shutil,datetime,re,os
import duckdb,requests
RESERVE=5*1024**3
def sha(p):
 h=hashlib.sha256()
 with open(p,'rb') as f:
  for b in iter(lambda:f.read(1024**2),b''):h.update(b)
 return h.hexdigest()
def quote(s):return '"'+s.replace('"','""')+'"'
def budget(plan,root):
 sizes=[x['bytes'] for x in plan['files']]
 # Retain every source, allow a database as large as the source sum, plus temp/WAL.
 required=2*sum(sizes)+2*max(sizes)+512*1024**2+RESERVE
 return {'free':shutil.disk_usage(root).free,'required':required,'reserve':RESERVE,'source_bytes':sum(sizes)}
def load_table(c,path,item):
 table=item['table'];assert re.fullmatch('[a-z0-9_]+',table)
 with open(path,encoding='utf-8-sig',newline='') as f:header=next(csv.reader(f))
 assert len(set(x.lower() for x in header))==len(header),'duplicate source column names'
 assert not {'source_year','source_dataset_id'}.intersection(x.lower() for x in header)
 c.execute('CREATE TABLE '+quote(table)+' AS SELECT *, ?::INTEGER AS source_year, ?::VARCHAR AS source_dataset_id FROM read_csv(?,header=true,all_varchar=true,strict_mode=true,ignore_errors=false,force_not_null=?)',[item['year'],item['api_id'],str(path),header])
 n=c.execute('SELECT count(*) FROM '+quote(table)).fetchone()[0]
 if n!=item['rows']:raise ValueError(f'{table}: CSV/API count mismatch {n} != {item["rows"]}')
 cols=[r[0] for r in c.execute('describe '+quote(table)).fetchall()]
 for sample in item.get('samples',[]):
  shared=[k for k in sample if k in cols]
  if not shared:raise ValueError('API sample has no shared columns')
  where=' AND '.join(quote(k)+' IS NOT DISTINCT FROM ?' for k in shared)
  if not c.execute('SELECT 1 FROM '+quote(table)+' WHERE '+where+' LIMIT 1',[str(sample[k]) if sample[k] is not None else '' for k in shared]).fetchone():raise ValueError('API sample not found exactly in CSV')
 return n,cols
def main():
 a=argparse.ArgumentParser();a.add_argument('plan',type=Path);a.add_argument('destination',type=Path);a.add_argument('--build',action='store_true');args=a.parse_args()
 plan=json.loads(args.plan.read_text());root=args.destination;root.mkdir(parents=True,exist_ok=True)
 report=budget(plan,root);print(json.dumps(report))
 (root/'preflight.json').write_text(json.dumps(report,indent=2))
 if not args.build:return
 if report['free']<report['required']:raise SystemExit('BLOCKED: disk budget including 5 GiB reserve is not met; no sources downloaded or database created')
 lock=root/'run.lock'
 with lock.open('x') as f:f.write(str(os.getpid()))
 # A stale lock is deliberately retained after a crash for operator liveness review.
 try:
  raw=root/'raw';raw.mkdir(exist_ok=True);receipts=root/'receipts';receipts.mkdir(exist_ok=True)
  c=duckdb.connect(str(root/'cms_dmepos.staging.duckdb'),config={'threads':'1','memory_limit':'512MiB','max_temp_directory_size':'512MiB','temp_directory':str(root/'spill')})
  c.execute('CREATE TABLE IF NOT EXISTS _metadata(table_name VARCHAR PRIMARY KEY,row_count BIGINT,description VARCHAR,source_url VARCHAR,built_at TIMESTAMP)')
  c.execute('CREATE TABLE IF NOT EXISTS _columns(table_name VARCHAR,column_name VARCHAR,data_type VARCHAR,description VARCHAR)')
  c.execute('CREATE TABLE IF NOT EXISTS _source_receipts(table_name VARCHAR PRIMARY KEY,sha256 VARCHAR,bytes BIGINT,api_id VARCHAR)')
  for item in plan['files']:
   target=raw/(item['table']+'.csv');receipt=receipts/(item['table']+'.json')
   if receipt.exists():
    old=json.loads(receipt.read_text());assert old['url']==item['url'] and target.stat().st_size==old['bytes'] and sha(target)==old['sha256']
   else:
    part=raw/(item['table']+'.partial');assert not part.exists(),'Retained partial source needs inspection, never silently overwrite'
    h=hashlib.sha256();n=0
    with requests.get(item['url'],stream=True,timeout=(15,60),headers={'Accept-Encoding':'identity'}) as r:
     r.raise_for_status()
     with part.open('xb') as f:
      for b in r.iter_content(1024**2):
       n+=len(b)
       if n>item['bytes'] or shutil.disk_usage(root).free<RESERVE+len(b):raise ValueError('source size or reserve exceeded')
       f.write(b);h.update(b)
    assert n==item['bytes'];part.rename(target)
    old={'url':item['url'],'bytes':n,'sha256':h.hexdigest(),'retrieved_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()};receipt.write_text(json.dumps(old,indent=2))
   completed=c.execute('select sha256 from _source_receipts where table_name=?',[item['table']]).fetchone()
   if completed:assert completed[0]==old['sha256'];continue
   stats=requests.get('https://data.cms.gov/data-api/v1/dataset/'+item['api_id']+'/data/stats',timeout=30).json();assert stats['total_rows']==item['rows']
   c.execute('begin')
   try:
    n,cols=load_table(c,target,item)
    c.execute('insert into _metadata values (?,?,?,?,current_timestamp)',[item['table'],n,item['title'],item['url']])
    c.executemany('insert into _columns values (?,?,?,?)',[(item['table'],k,'INTEGER' if k=='source_year' else 'VARCHAR','Original CMS value; preserve suppression and identifiers') for k in cols])
    c.execute('insert into _source_receipts values (?,?,?,?)',[item['table'],old['sha256'],old['bytes'],item['api_id']]);c.execute('commit');c.execute('checkpoint')
   except Exception:c.execute('rollback');raise
  for family in sorted({x['family'] for x in plan['files']}):
   tables=[quote(x['table']) for x in plan['files'] if x['family']==family]
   c.execute('create or replace view '+quote(family)+' as '+' UNION ALL BY NAME '.join('select * from '+t for t in tables))
  assert c.execute('select count(*) from _source_receipts').fetchone()[0]==len(plan['files'])
  c.close();(root/'BUILD_COMPLETE.json').write_text(json.dumps({'status':'loaded; independent semantic and public-client validation still required','tables':len(plan['files']),'plan_sha256':sha(args.plan)},indent=2))
 finally:lock.unlink()
if __name__=='__main__':main()
