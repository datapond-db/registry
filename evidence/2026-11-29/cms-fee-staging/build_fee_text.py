"""Complete distinct long-record CMS fee files, sequentially under a 5 GiB reserve.

The 16-field and 17-field DMEPOS and 9-field PEN schemas follow retained CMS
2010/2016 layouts. Actual tilde delimiters and all field padding are preserved.
Base-year, status, region and pricing-change fields distinguish these from grids.
"""
from pathlib import Path
import json,hashlib,zipfile,io,re,shutil,datetime,zlib
import libarchive,duckdb
from fee_insert import insert_rows
ROOT=Path(__file__).resolve().parent;root=ROOT/'fee-text';root.mkdir(exist_ok=True);receipts=root/'receipts';receipts.mkdir(exist_ok=True)
RESERVE=5*1024**3
def q(s):return '"'+s.replace('"','""')+'"'
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def dump(p,v):p.write_text(json.dumps(v,indent=2)+'\n')
schema16=['year','hcpcs','modifier','second_modifier','jurisdiction','category','status','region','state','original_base_year_fee','ceiling','floor','updated_fee_schedule_amount','gap_fill_indicator','pricing_change_indicator','short_description']
schema17=schema16[:-1]+['rural_indicator','short_description']
schema9=['year','hcpcs','modifier','second_modifier','original_base_year_fee','state','updated_fee_schedule_amount','rural_indicator','short_description']
if (ROOT/'source-lock.json').exists():
 lock=json.loads((ROOT/'source-lock.json').read_text());by_url={}
 for t in lock['source_validation']['tables']:
  by_url.setdefault(t['url'],dict(edition=t['edition'],url=t['url'],sha256=t['archive_sha256'],archive_path='sources/'+Path(t['archive_path']).name))
 sources=list(by_url.values())
else:sources=json.loads((ROOT/'fees-history/INVENTORY_CHECKPOINT.json').read_text())['archives']+json.loads((ROOT/'fees2026/INVENTORY_CHECKPOINT.json').read_text())['archives']
def edition_sort(a):
 title=a['edition'];full=re.search(r'(?:19|20)\d{2}',title)
 if full:year=int(full.group())
 else:
  short=re.match(r'd(?:me)?[-_ ]?(\d{2})',title,re.I);y=int(short[1]) if short else -1;year=(1900+y if y>=90 else 2000+y) if y>=0 else -1
 return year,title.casefold()
sources=sorted(sources,key=edition_sort,reverse=True)
def payload(p,info):
 try:
  with zipfile.ZipFile(p) as z:b=z.read(info)
 except NotImplementedError:
  with libarchive.file_reader(str(p)) as ar:b=next(b''.join(e.get_blocks()) for e in ar if e.pathname==info.filename)
 assert len(b)==info.file_size and zlib.crc32(b)==info.CRC;return b
c=duckdb.connect(str(root/'fees-text.duckdb'),config={'threads':'1','memory_limit':'256MiB','max_temp_directory_size':'256MiB','temp_directory':str(root/'spill')})
c.execute('create table if not exists _metadata(table_name varchar primary key,row_count bigint,description varchar,source_url varchar,built_at timestamp)')
c.execute('create table if not exists _columns(table_name varchar,column_name varchar,data_type varchar,description varchar)')
seen={};results=[];pending=[]
for a in sources:
 tag=hashlib.sha256(a['url'].encode()).hexdigest()[:12];p=ROOT/a['archive_path'] if 'archive_path' in a else ROOT/'fees/archives'/(tag+'.zip');assert sha(p)==a['sha256']
 with zipfile.ZipFile(p) as z:infos=z.infolist()
 for info in infos:
  n=info.filename
  if not n.lower().endswith('.txt'):continue
  key=tag+'-'+hashlib.sha256(n.encode()).hexdigest()[:10];receipt=receipts/(key+'.json')
  if receipt.exists():
   r=json.loads(receipt.read_text());results.append(r)
   if r.get('table'):seen[r['member_sha256']]=r['table']
   continue
  # Keep room for DB/WAL and bounded spill before each complete source file.
  free=shutil.disk_usage(ROOT).free;required=RESERVE+3*info.file_size+600*1024**2
  if free<required:
   pending.append(dict(edition=a['edition'],url=a['url'],member=n,reason='disk preflight',free_bytes=free,required_bytes=required));continue
  try:
   b=payload(p,info)
   if not re.match(rb'\d{4}~[A-Z]\d{4}~',b):
    pending.append(dict(edition=a['edition'],url=a['url'],member=n,reason='Not a supported tilde long-record layout; many TSV files duplicate selected grid products, fixed-width variants need separate review'));continue
   try:s=b.decode('utf-8');encoding='utf-8'
   except UnicodeDecodeError:s=b.decode('cp1252');encoding='cp1252'
   marker='\x1a' if s.endswith('\x1a') else '';content=s[:-1] if marker else s
   first=content.splitlines()[0];width=len(first.split('~'));assert width in (9,16,17),(n,width);cols={9:schema9,16:schema16,17:schema17}[width]
   mh=hashlib.sha256(b).hexdigest()
   if mh in seen:
    r=dict(status='byte_identical_alias',edition=a['edition'],url=a['url'],archive_path=str(p.relative_to(ROOT)),archive_sha256=a['sha256'],member=n,member_sha256=mh,alias_table=seen[mh]);dump(receipt,r);results.append(r);continue
   table='text_'+key.replace('-','_');c.execute('begin')
   try:
    c.execute('create table '+q(table)+' ('+','.join(q(k)+' varchar' for k in cols+['source_edition','source_member','source_row','source_line_ending'])+')')
    total=0;batch=[];years=set()
    def insert(batch):
     assert shutil.disk_usage(ROOT).free>RESERVE
     insert_rows(c,table,cols+['source_edition','source_member','source_row','source_line_ending'],batch)
    for line in io.StringIO(content,newline=''):
     ending='\r\n' if line.endswith('\r\n') else '\n' if line.endswith('\n') else '\r' if line.endswith('\r') else '';body=line[:-len(ending)] if ending else line;values=body.split('~',width-1)
     assert len(values)==width and re.fullmatch(r'\d{4}',values[0]) and re.fullmatch(r'[A-Z]\d{4}',values[1]),(n,total,'Unexpected source record')
     years.add(values[0]);total+=1;batch.append(values+[a['edition'],n,str(total),ending])
     if len(batch)==4096:insert(batch);batch=[]
    if batch:insert(batch)
    assert total>0
    # Independent round-trip verifies all parsed fields and exact original bytes.
    cur=c.execute('select '+','.join(q(k) for k in cols+['source_line_ending'])+' from '+q(table)+' order by rowid');h=hashlib.sha256();count=0
    while part:=cur.fetchmany(4096):
     for row in part:h.update(('~'.join(row[:-1])+row[-1]).encode(encoding));count+=1
    h.update(marker.encode(encoding));assert count==total and h.hexdigest()==mh
    c.execute('insert into _metadata values(?,?,?,?,current_timestamp)',[table,total,a['edition']+' / '+n,a['url']])
    data=[[table,k,'VARCHAR','Original CMS long-record field; padding preserved'] for k in cols]
    c.execute('insert into _columns select r[1],r[2],r[3],r[4] from unnest(?::varchar[][]) t(r)',[data]);c.execute('commit');c.execute('checkpoint')
   except Exception:c.execute('rollback');raise
   r=dict(status='passed',table=table,rows=total,columns=cols,edition=a['edition'],source_years=sorted(years),url=a['url'],archive_path=str(p.relative_to(ROOT)),archive_sha256=a['sha256'],member=n,member_bytes=len(b),member_sha256=mh,encoding=encoding,source_terminal_marker=marker,all_cells_and_source_bytes_roundtrip=True,free_before=free,required_preflight=required,free_after=shutil.disk_usage(ROOT).free);dump(receipt,r);results.append(r);seen[mh]=table;print('TEXT PASS',a['edition'],n,total,flush=True)
  except Exception as e:pending.append(dict(edition=a['edition'],url=a['url'],member=n,reason=str(e)));print('TEXT PENDING',a['edition'],n,str(e),flush=True)
c.close();dump(root/'CHECKPOINT.json',dict(status='Selected complete source files staged; public release and unresolved variants pending',tables=results,pending=pending,database_sha256=sha(root/'fees-text.duckdb'),free_bytes=shutil.disk_usage(ROOT).free))
