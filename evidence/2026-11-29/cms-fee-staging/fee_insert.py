"""Strict bounded in-memory CSV transfer; no temporary disk file or relaxed parser."""
import csv,io,fsspec,uuid
def q(s):return '"'+s.replace('"','""')+'"'
def insert_rows(con,table,columns,rows):
 assert all(isinstance(v,str) for row in rows for v in row)
 fs=fsspec.filesystem('memory')
 if 'memory' not in con.list_filesystems():con.register_filesystem(fs)
 name='cms-fee-'+uuid.uuid4().hex+'.csv';buf=io.StringIO(newline='')
 csv.writer(buf,lineterminator='\n',quoting=csv.QUOTE_ALL).writerows(rows)
 fs.pipe_file(name,buf.getvalue().encode('utf-8'))
 try:
  con.execute('insert into '+q(table)+' select * from read_csv(?, auto_detect=false, header=false, delim=\',\', quote=\'"\', escape=\'"\', new_line=\'\\n\', parallel=false, strict_mode=true, ignore_errors=false, columns=?, force_not_null=?)',['memory://'+name,{k:'VARCHAR' for k in columns},columns])
 finally:fs.rm(name)  # Release only this ephemeral memory buffer, never a filesystem source.
