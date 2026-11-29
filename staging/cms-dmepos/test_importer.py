import json,csv,io,zipfile
from pathlib import Path
import duckdb
from build_utilization import load_table,budget,RESERVE
root=Path(__file__).resolve().parent
out=root/'tests';out.mkdir(exist_ok=True)
src=json.loads((root.parents[1]/'evidence/2026-11-29/cms-source-lock.json').read_text())
checks=[]
for i,d in enumerate(x for x in src['datasets'] if x['title'].startswith('Medicare Durable') and '2024-' in x['title']):
 f=d['files'][0];samples=f['sample'];p=out/f'api_fixture_{i}.csv'
 with p.open('w',newline='') as file:
  w=csv.DictWriter(file,fieldnames=samples[0]);w.writeheader();w.writerows(samples)
 item={'table':'fixture','year':2024,'api_id':f['api_id'],'rows':len(samples),'samples':samples}
 c=duckdb.connect(':memory:',config={'threads':'1','memory_limit':'128MiB','max_temp_directory_size':'0B'})
 n,cols=load_table(c,p,item);assert n==len(samples);assert all(x[1]=='VARCHAR' for x in c.execute('describe fixture').fetchall() if x[0]!='source_year');c.close();checks.append(d['title'])
p=out/'precision.csv';p.write_text('NPI,ZIP,amount,suppression,blank\n0000000001,00123,123.4500,*,\n')
c=duckdb.connect(':memory:');load_table(c,p,{'table':'precision','year':2024,'api_id':'fixture','rows':1});assert c.execute('select NPI,ZIP,amount,suppression,blank from precision').fetchone()==('0000000001','00123','123.4500','*','')
try:load_table(c,p,{'table':'bad_count','year':2024,'api_id':'fixture','rows':2})
except ValueError:checks.append('wrong source row count rejected')
else:raise AssertionError('bad count accepted')
c.close();checks.append('leading zero IDs, decimal precision, suppression marker and empty string preserved')
plan={'files':[{'bytes':1024}]};b=budget(plan,out);assert b['required']>RESERVE
checks.append('disk budget includes retained source, output/temp and 5 GiB reserve')
(out/'results.json').write_text(json.dumps({'status':'passed','checks':checks,'scope':'real CMS API samples and adversarial tiny fixtures only; no complete source file or release built'},indent=2))
print('PASS',len(checks),'importer checks')
