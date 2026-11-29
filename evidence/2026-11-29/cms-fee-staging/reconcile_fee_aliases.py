from pathlib import Path
import json,zipfile,hashlib,shutil
import duckdb
from fee_xlsx import WORKBOOK_ALIASES,validate_alias
ROOT=Path(__file__).resolve().parent;root=ROOT/'fees-history';cp=root/'INVENTORY_CHECKPOINT.json';v=json.loads(cp.read_text())
def dump(p,x):p.write_text(json.dumps(x,indent=2)+'\n')
def q(x):return '"'+x.replace('"','""')+'"'
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
c=duckdb.connect(str(root/'fees.duckdb'),config={'threads':'1','memory_limit':'128MiB','max_temp_directory_size':'0B'});proofs=[]
for tag,(target_tag,target_member) in WORKBOOK_ALIASES.items():
 p=root/'archives'/(tag+'.json');a=json.loads(p.read_text());target=json.loads((root/'archives'/(target_tag+'.json')).read_text());canonical=next(t for t in target['tables'] if t['member']==target_member)
 if not a['tables']:continue
 assert len(a['tables'])==1;t=a['tables'][0]
 with zipfile.ZipFile(ROOT/a['archive_path']) as z:blob=z.read(t['member'])
 with zipfile.ZipFile(ROOT/target['archive_path']) as z:proof=validate_alias(blob,z.read(target_member))
 attempts=root/'attempts';attempts.mkdir(exist_ok=True);backup=attempts/(tag+'-'+sha(p)[:12]+'.json')
 if not backup.exists():shutil.copyfile(p,backup)
 technical='_format_alternative_'+t['table'];c.execute('begin')
 try:
  c.execute('alter table '+q(t['table'])+' rename to '+q(technical))
  c.execute('delete from _metadata where table_name=?',[t['table']]);c.execute('update _columns set table_name=? where table_name=?',[technical,t['table']]);c.execute('commit')
 except Exception:c.execute('rollback');raise
 a['aliases'].append(dict(member=t['member'],member_sha256=t['member_sha256'],table=canonical['table'],retained_technical_table=technical,reason='Verified workbook format representation of selected CSV; excluded from product counts',validation=proof));a['tables']=[];dump(p,a);proofs.append(dict(edition=a['edition'],member=t['member'],canonical_table=canonical['table'],validation=proof))
c.execute('checkpoint');c.close();v['archives']=[json.loads((root/'archives'/(hashlib.sha256(a['url'].encode()).hexdigest()[:12]+'.json')).read_text()) for a in v['archives']];v['database_sha256']=sha(root/'fees.duckdb');dump(cp,v);dump(root/'format-alias-validation.json',proofs);print('Workbook aliases verified',len(proofs),flush=True)
