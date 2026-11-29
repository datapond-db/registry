"""Read literal CMS worksheet cells; independently check with openpyxl.

Numeric strings retain their XML lexical precision. No formulas are evaluated,
no number formatting is substituted, and original ZIP workbook bytes are kept.
"""
import io,zipfile,posixpath,xml.etree.ElementTree as E,csv,re,math
from decimal import Decimal
import openpyxl
import xlrd
NS={'x':'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
WORKBOOK_ALIASES={'c11d9b5d93d5':('15d874fd6d60','DME2011JAN.csv'),'f57131d0a2fb':('15d874fd6d60','DME2011 PENPUF.csv'),'4c71a1484f2a':('ce0b1aa9c713','DME11_JULY.csv'),'7bf163b42869':('cba11b35dcd0','DME2012 JAN.csv')}
def validate_alias(workbook,csv_blob):
 rows,sheet_name=grid(workbook);other=list(csv.reader(io.StringIO(csv_blob.decode('utf-8-sig'))))
 def products(rows):
  h=next(i for i,r in enumerate(rows) if r and r[0]=='HCPCS');return rows[h],[(i,r) for i,r in enumerate(rows[h+1:],h+1) if r and re.fullmatch('[A-Z][0-9]{4}',r[0].strip())]
 header,left=products(rows);header2,right=products(other);assert [x.strip() for x in header]==[x.strip() for x in header2];assert len(left)==len(right)
 wb=openpyxl.load_workbook(io.BytesIO(workbook),read_only=True);sheet=wb[sheet_name];formats={cell.coordinate:cell.number_format for row in sheet for cell in row if hasattr(cell,'coordinate')};checked=rounded=0;binary_normalizations=[]
 for (ri,a),(_,b) in zip(left,right):
  assert len(a)==len(b)
  for j,(x,y) in enumerate(zip(a,b)):
   currency=j==3 if len(header)==5 else 5<=j<len(header)-1
   if not currency:assert x.strip()==y.strip(),(ri,j,x,y);continue
   if not x.strip() or not y.strip():assert x.strip()==y.strip();continue
   amount=Decimal(x.strip().replace('$','').replace(',',''));target=Decimal(y.strip().replace('$','').replace(',',''))
   if amount!=target:
    coord=openpyxl.utils.get_column_letter(j+1)+str(ri+1)
    if '0.00' in formats[coord]:
     assert amount.quantize(Decimal('.01'))==target,(coord,amount,target);rounded+=1
    else:
     assert formats[coord]=='General' and abs(amount-target)<=Decimal('1e-12') and abs(float(amount)-float(target))<=max(math.ulp(float(amount)),math.ulp(float(target))),(coord,formats[coord],amount,target)
     binary_normalizations.append(dict(cell=coord,workbook_xml=x,csv=y,rule='At most one IEEE-754 ULP and 1e-12 absolute difference; stored binary representation only, original values unchanged'))
   checked+=1
 wb.close();return dict(status='verified_format_alias',rows=len(left),monetary_cells_checked=checked,display_rounding_comparisons=rounded,binary_representation_comparisons=binary_normalizations,rule='Exact identifiers/descriptions; numeric equality, explicit two-decimal workbook currency display, or individually recorded one-ULP binary representation comparisons. Original CSV and workbook bytes remain unchanged.')
def biff_grid(blob):
 book=xlrd.open_workbook(file_contents=blob);assert book.nsheets==1
 sheet=book.sheet_by_index(0);rows=[]
 for r in range(sheet.nrows):
  row=[]
  for cell in sheet.row(r):
   assert cell.ctype!=xlrd.XL_CELL_ERROR,(r,'Error cell requires review')
   row.append('' if cell.ctype in (xlrd.XL_CELL_EMPTY,xlrd.XL_CELL_BLANK) else str(cell.value))
  rows.append(row)
 return rows,sheet.name
def grid(blob):
 with zipfile.ZipFile(io.BytesIO(blob)) as z:
  shared=[]
  if 'xl/sharedStrings.xml' in z.namelist():
   shared=[''.join(t.text or '' for t in si.iter('{'+NS['x']+'}t')) for si in E.fromstring(z.read('xl/sharedStrings.xml'))]
  wb=E.fromstring(z.read('xl/workbook.xml'));sheets=wb.find('x:sheets',NS);assert len(sheets)==1,'Multiple worksheets require explicit selection'
  rid=sheets[0].get('{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id')
  rels=E.fromstring(z.read('xl/_rels/workbook.xml.rels'));target=next(r.get('Target') for r in rels if r.get('Id')==rid);path=target.lstrip('/') if target.startswith('/') else posixpath.normpath('xl/'+target)
  tree=E.fromstring(z.read(path));cells={};maxrow=maxcol=0
  for row in tree.find('x:sheetData',NS):
   for cell in row:
    ref=cell.get('r');col=0
    for ch in ref:
     if ch.isalpha():col=col*26+ord(ch.upper())-64
    rn=int(''.join(ch for ch in ref if ch.isdigit()));maxrow=max(maxrow,rn);maxcol=max(maxcol,col)
    assert cell.find('x:f',NS) is None,(ref,'Formula requires separate validation')
    v=cell.find('x:v',NS);value='' if v is None or v.text is None else v.text;kind=cell.get('t','n')
    if kind=='s':value=shared[int(value)]
    elif kind=='inlineStr':value=''.join(t.text or '' for t in cell.iter('{'+NS['x']+'}t'))
    else:assert kind in ('n','str','b'),(ref,kind)
    cells[(rn,col)]=(value,kind)
  rows=[['']*maxcol for _ in range(maxrow)]
  for (r,c),(v,t) in cells.items():rows[r-1][c-1]=v
  independent=openpyxl.load_workbook(io.BytesIO(blob),read_only=True,data_only=False)
  sheet=independent[sheets[0].get('name')]
  for r,row in enumerate(sheet.iter_rows(min_row=1,max_row=maxrow,max_col=maxcol,values_only=True),1):
   for c,value in enumerate(row,1):
    literal,kind=cells.get((r,c),('','n'))
    if value is None:assert literal==''
    elif kind in ('n','b'):assert float(literal)==float(value),(r,c,literal,value)
    else:assert literal==value,(r,c,literal,value)
  independent.close();return rows,sheets[0].get('name')
