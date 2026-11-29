"""Resumable historical CSV products with explicit remaining-format coverage.

Original archive hashes are immutable. CMS lexical values, suppression, blank
cells and every source CSV record are retained; no payment calculations occur.
"""
from pathlib import Path
import csv,io,json,hashlib,zipfile,re,shutil,datetime,requests,zlib,time
import libarchive,duckdb
from fee_xlsx import grid,biff_grid,WORKBOOK_ALIASES,validate_alias
from fee_insert import insert_rows
RESERVE=5*1024**3
def q(x):return '"'+x.replace('"','""')+'"'
def dump(p,v):p.write_text(json.dumps(v,indent=2))
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
ROOT=Path(__file__).resolve().parent;root=ROOT/'fees-history';root.mkdir(exist_ok=True)
archives=root/'archives';archives.mkdir(exist_ok=True)
inventory=json.loads((ROOT/'fee-inventory-complete.json').read_text())
c=duckdb.connect(str(root/'fees.duckdb'),config={'threads':'1','memory_limit':'256MiB','max_temp_directory_size':'256MiB','temp_directory':str(root/'spill')})
c.execute('create table if not exists _metadata(table_name varchar primary key,row_count bigint,description varchar,source_url varchar,built_at timestamp)')
c.execute('create table if not exists _columns(table_name varchar,column_name varchar,data_type varchar,description varchar)')
c.execute('create table if not exists _source_rows(archive varchar,member varchar,source_row integer,classification varchar,cells_json varchar)')
prior_root=ROOT/'fees';prior_ready=(prior_root/'INVENTORY_CHECKPOINT.json').exists()
if prior_ready:
 prior_lock=json.loads((prior_root/'INVENTORY_CHECKPOINT.json').read_text());assert sha(prior_root/'fees.duckdb')==prior_lock['database_sha256']
 c.execute('attach '+"'"+str(prior_root/'fees.duckdb').replace("'","''")+"' as prior (read_only)")
seen=set();results=[];aliases={}
def payload(path,name,info):
 try:
  with zipfile.ZipFile(path) as z:b=z.read(name)
 except NotImplementedError:
  with libarchive.file_reader(str(path)) as ar:
   b=next(b''.join(e.get_blocks()) for e in ar if e.pathname==name)
 assert len(b)==info.file_size and zlib.crc32(b)==info.CRC,(name,'CRC/size mismatch')
 return b
for edition in inventory:
 if edition['title'].startswith('DME26-'):continue
 for dl in edition['downloads']:
  url=dl['url']
  if url in seen:continue
  seen.add(url);tag=hashlib.sha256(url.encode()).hexdigest()[:12];receipt=archives/(tag+'.json')
  if receipt.exists():
   r=json.loads(receipt.read_text())
   if r['status']!='blocked':
    results.append(r)
    for t in r['tables']:aliases[(r['edition'],t['member_sha256'])]=t['table']
    continue
   attempts=root/'attempts';attempts.mkdir(exist_ok=True);saved=attempts/(tag+'-'+sha(receipt)[:12]+'.json')
   if not saved.exists():shutil.copyfile(receipt,saved)
  old=ROOT/'fees/archives'/(tag+'.zip');frozen=ROOT/'sources'/(tag+'.zip');p=old if old.exists() else frozen if frozen.exists() else archives/(tag+'.zip')
  record=dict(edition=edition['title'],landing_page=edition['url'],url=url,tables=[],excluded_members=[],aliases=[],status='pending',free_before=shutil.disk_usage(root).free)
  try:
   assert shutil.disk_usage(root).free>RESERVE+256*1024**2,'5 GiB reserve plus working allowance required'
   if not p.exists():
    with requests.get(url,stream=True,timeout=(20,90)) as r:
     r.raise_for_status()
     with p.open('xb') as out:
      total=0
      for block in r.iter_content(1048576):
       total+=len(block);assert total<64*1024**2;assert shutil.disk_usage(root).free>RESERVE+len(block);out.write(block)
   record.update(archive_bytes=p.stat().st_size,sha256=sha(p),archive_path=str(p.relative_to(ROOT)),retrieved_utc=datetime.datetime.now(datetime.timezone.utc).isoformat())
   with zipfile.ZipFile(p) as z:infos=z.infolist()
   for index,info in enumerate(infos):
    n=info.filename
    matrix_txt=n.lower()=='l code pricing update.txt'
    workbook_only=tag in {'c11d9b5d93d5','f57131d0a2fb','4c71a1484f2a','7bf163b42869'} and n.lower().endswith('.xlsx')
    misnamed_csv=tag=='fed89903f9a7' and n=='d07_jan.xls'
    if tag=='fed89903f9a7' and n=='d07_jan.csv':
     record['excluded_members'].append(dict(name=n,reason='BIFF workbook mislabeled CSV by CMS. The actual text CSV is d07_jan.xls, selected separately. Original binary retained.'));continue
    if not n.lower().endswith('.csv') and not matrix_txt and not workbook_only and not misnamed_csv:
     record['excluded_members'].append(dict(name=n,reason='Original archive retained; alternative-format or document not ingested by this CSV release. Distinctness remains to be assessed where no CSV equivalent is validated.'));continue
    started=time.monotonic();b=payload(p,n,info);h=hashlib.sha256(b).hexdigest()
    if workbook_only:
     target_tag,target_member=WORKBOOK_ALIASES[tag];target_record=json.loads((archives/(target_tag+'.json')).read_text());target_table=next(t for t in target_record['tables'] if t['member']==target_member)
     with zipfile.ZipFile(ROOT/target_record['archive_path']) as target_zip:proof=validate_alias(b,target_zip.read(target_member))
     record['aliases'].append(dict(member=n,member_sha256=h,table=target_table['table'],reason='Verified workbook format representation of selected CSV',validation=proof));continue
    if (edition['title'],h) in aliases:
     record['aliases'].append(dict(member=n,member_sha256=h,table=aliases[(edition['title'],h)],reason='Byte-identical CSV in the same named source edition'));continue
    # Reuse already validated complete files instead of repeating the slow import.
    prior_receipt=prior_root/'archives'/(tag+'.json')
    if prior_ready and prior_receipt.exists():
     old_record=json.loads(prior_receipt.read_text());assert old_record['sha256']==record['sha256']
     matches=[t for t in old_record['tables'] if t['member']==n and t['member_sha256']==h and t['all_cells_equal'] and t['all_source_rows_preserved']]
     if matches:
      old_table=matches[0]['table'];table='fees_'+re.sub('[^a-z0-9]+','_',edition['title'].lower()).strip('_')+'_'+tag+'_'+str(index+1)
      c.execute('begin')
      try:
       if not c.execute('select count(*) from _metadata where table_name=?',[table]).fetchone()[0]:
        c.execute('create table '+q(table)+' as select * from prior.'+q(old_table))
        c.execute('insert into _metadata select ?,row_count,description,source_url,current_timestamp from prior._metadata where table_name=?',[table,old_table])
        c.execute('insert into _columns select ?,column_name,data_type,description from prior._columns where table_name=?',[table,old_table])
        c.execute('insert into _source_rows select * from prior._source_rows where archive=? and member=?',[tag,n])
       assert c.execute('select count(*) from '+q(table)).fetchone()[0]==matches[0]['rows']
       for left,right in [(q(table),'prior.'+q(old_table)),('prior.'+q(old_table),q(table))]:
        assert c.execute('select count(*) from (select * from '+left+' except all select * from '+right+')').fetchone()[0]==0
       assert c.execute('select count(*) from _source_rows where archive=? and member=?',[tag,n]).fetchone()[0]==matches[0]['source_rows']
       c.execute('commit');c.execute('checkpoint')
      except Exception:c.execute('rollback');raise
      t=dict(matches[0]);t.update(table=table,reused_validated_database_sha256=prior_lock['database_sha256'],copy_all_cells_equal=True);record['tables'].append(t);aliases[(edition['title'],h)]=table
      print('REUSED',edition['title'],n,t['rows'],'seconds',round(time.monotonic()-started,2),flush=True);continue
    if b.startswith(bytes.fromhex('d0cf11e0a1b11ae1')):
     rows,sheet=biff_grid(b);encoding='BIFF workbook mislabeled CSV; underlying numeric values represented with round-trip Python float text; original binary retained'
    elif workbook_only:
     rows,sheet=grid(b);encoding='XLSX XML literals; shared strings resolved; numeric XML text preserved; independently checked with openpyxl'
    else:
     try:s=b.decode('utf-8-sig');encoding='utf-8-sig'
     except UnicodeDecodeError:s=b.decode('cp1252');encoding='cp1252'
     rows=list(csv.reader(io.StringIO(s,newline=''),delimiter='\t' if matrix_txt else ','))
    hi=next((i for i,r in enumerate(rows) if 'HCPCS' in [v.strip().upper() for v in r] or (r and r[0].strip().upper() in ('STATE','CBA STATE') and any('ZIP' in k.upper() for k in r)) or (len(r)>3 and r[1:3]==['JURIS','CATG'] and all(re.fullmatch(r'[A-Z][0-9]{4}',x.strip()) for x in r[3:]))),None)
    if hi is None:record['excluded_members'].append(dict(name=n,reason='No supported header; pending parser review',member_sha256=h));continue
    header=rows[hi];upper=[v.strip().upper() for v in header];hcpcs=upper.index('HCPCS') if 'HCPCS' in upper else None;cols=[]
    for j,k in enumerate(header):
     name=k.strip() or 'blank_column_'+str(j+1)
     if name.lower() in [a.lower() for a in cols]:name+='__'+str(j+1)
     cols.append(name)
    data=[];audit=[]
    for i,r in enumerate(rows):
     isdata=i>hi and len(r)>(hcpcs or 0) and bool(re.fullmatch(r'[A-Z][0-9]{4}|[0-9]{5}',r[hcpcs].strip()) if hcpcs is not None else re.fullmatch('[A-Z]{2}',r[0].strip()))
     kind='data' if isdata else 'header' if i==hi else 'blank' if not any(v.strip() for v in r) else 'preamble_or_note'
     audit.append([tag,n,str(i+1),kind,json.dumps(r,ensure_ascii=False)])
     if isdata:
      assert len(r)<=len(cols) or not any(r[len(cols):]),(n,i,'unexpected populated excess columns')
      data.append(tuple((r+['']*len(cols))[:len(cols)]+[edition['title'],n,str(i+1)]))
    if not data:
     record['excluded_members'].append(dict(name=n,reason='Recognized layout with zero valid HCPCS or state records; template/document, not fee data',member_sha256=h));continue
    table='fees_'+re.sub('[^a-z0-9]+','_',edition['title'].lower()).strip('_')+'_'+tag+'_'+str(index+1)
    c.execute('begin')
    try:
     exists=c.execute('select count(*) from _metadata where table_name=?',[table]).fetchone()[0]
     if not exists:
      c.execute('create table '+q(table)+' ('+','.join(q(k)+' varchar' for k in cols+['source_edition','source_member','source_row'])+')')
      insert_rows(c,table,cols+['source_edition','source_member','source_row'],data)
      insert_rows(c,'_source_rows',['archive','member','source_row','classification','cells_json'],audit)
      c.execute('insert into _metadata values(?,?,?,?,current_timestamp)',[table,len(data),edition['title']+' / '+n,url])
      c.execute('insert into _columns select r[1],r[2],r[3],r[4] from unnest(?::varchar[][]) t(r)',[[[table,k,'VARCHAR','Original CMS column: '+orig] for k,orig in zip(cols,header)]])
     assert c.execute('select * from '+q(table)+' order by rowid').fetchall()==data
     restored=c.execute('select cells_json from _source_rows where archive=? and member=? order by source_row',[tag,n]).fetchall();assert [json.loads(x[0]) for x in restored]==rows
     c.execute('commit');c.execute('checkpoint')
    except Exception:c.execute('rollback');raise
    aliases[(edition['title'],h)]=table
    print('MEMBER',edition['title'],n,len(data),'seconds',round(time.monotonic()-started,2),flush=True)
    record['tables'].append(dict(table=table,member=n,encoding=encoding,rows=len(data),source_rows=len(rows),header_row=hi+1,original_header=header,columns=cols,member_sha256=h,crc32=info.CRC,all_source_rows_preserved=True,all_cells_equal=True))
   record['status']='csv_products_validated' if record['tables'] or record['aliases'] else 'retained_needs_other_format_parser'
  except Exception as e:record['status']='blocked';record['error']=str(e)
  record['free_after']=shutil.disk_usage(root).free;dump(receipt,record);results.append(record);print(record['edition'],record['status'],len(record['tables']),flush=True)
c.close();dump(root/'INVENTORY_CHECKPOINT.json',dict(status='Complete selected CSV products; alternative formats and historical coverage gaps explicitly listed; not yet publicly released',archives=results,database_sha256=sha(root/'fees.duckdb')))
