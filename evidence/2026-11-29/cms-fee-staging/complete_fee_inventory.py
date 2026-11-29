"""Reconcile every linked CMS fee edition, including CMS's joined-path URLs."""
from pathlib import Path
import html.parser,urllib.parse,json,requests,hashlib,datetime
ROOT=Path(__file__).resolve().parent
class Links(html.parser.HTMLParser):
 def __init__(self):super().__init__();self.rows=[];self.a=None
 def handle_starttag(self,t,a):
  if t=='a':self.a=[dict(a).get('href',''),'']
 def handle_data(self,d):
  if self.a is not None:self.a[1]+=d
 def handle_endtag(self,t):
  if t=='a' and self.a is not None:self.rows.append(self.a);self.a=None
def get(url):
 r=requests.get(url,timeout=(20,90));r.raise_for_status();p=Links();p.feed(r.text);return r,p
url='https://www.cms.gov/medicare/payment/fee-schedules/dmepos/dmepos-fee-schedule'
r,p=get(url);raw=ROOT/'fee-index-2026-11-29.html'
if not raw.exists():raw.write_bytes(r.content)
old=json.loads((ROOT.parent/'cms-registry/evidence/2026-11-29/cms-all-fee-links.json').read_text());known={e['url'] for e in old};new=[]
for h,title in p.rows:
 u=urllib.parse.urljoin(url,h)
 if ('dmepos-fee-schedule/' not in u and 'dmepos-fee-schedule-items/' not in u) or u in known:continue
 assert urllib.parse.urlparse(u).hostname=='www.cms.gov';known.add(u);rr,pp=get(u)
 downloads=[dict(title=t.strip(),url=urllib.parse.urljoin(u,x)) for x,t in pp.rows if urllib.parse.urlparse(x).path.lower().endswith('.zip')]
 entry=dict(title=title.strip(),url=u,downloads=downloads,landing_page_sha256=hashlib.sha256(rr.content).hexdigest(),retrieved_utc=datetime.datetime.now(datetime.timezone.utc).isoformat());new.append(entry);print(title.strip(),len(downloads),flush=True)
(ROOT/'fee-inventory-supplement.json').write_text(json.dumps(new,indent=2))
(ROOT/'fee-inventory-complete.json').write_text(json.dumps(old+new,indent=2))
print('COMPLETE',len(old)+len(new),'editions',sum(len(e['downloads']) for e in old+new),'download links')
