"""Снимок для артефакта: data.json + картинки кусками thumbs-N.json. pack.py <site> <out>"""
import sys,json,io,base64,time,urllib.request,shutil
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from PIL import Image
S,O=Path(sys.argv[1]),Path(sys.argv[2]); O.mkdir(exist_ok=True)
d=json.loads((S/'data.json').read_text(encoding='utf-8')); now=d['now']
want={}
def add(i,f): want.setdefault(i,f)
for f in('shorts','long'):
    own=[c for c in d['ALL'][f] if c['ok']]
    for c in own[:60]:
        for v in c['vids']: add(v[0],f)
    V=[v for v in d['V'] if v['f']==f]
    for ok in(True,False):
        for h in(24,48,72,168):
            P=[v for v in V if (now-v['p'])/3600<=h and (v['ok'] or not ok)]
            for k in('pw','v','x'):
                for v in sorted(P,key=lambda v:-(v[k] or -1))[:60 if ok else 30]: add(v['id'],f)
av={}
for f in d['ALL']:
    for c in d['ALL'][f]:
        if c['ok'] and c['a']: av[c['id']]=c['a']
for v in d['V']:
    if v['id'] in want and v['a']: av[v['c']]=v['a']
def img(urls,size,q):
    for u in urls:
        try:
            im=Image.open(io.BytesIO(urllib.request.urlopen(urllib.request.Request(u,headers={'User-Agent':'Mozilla/5.0'}),timeout=15).read())).convert('RGB')
            w,h=im.size; r=size[0]/size[1]
            if w/h>r: x=int((w-h*r)/2); im=im.crop((x,0,w-x,h))
            else: y=int((h-w/r)/2); im=im.crop((0,y,w,h-y))
            b=io.BytesIO(); im.resize(size,Image.LANCZOS).save(b,'WEBP',quality=q); return 'data:image/webp;base64,'+base64.b64encode(b.getvalue()).decode()
        except Exception: pass
def one(x):
    i,f=x
    if f=='a': return i,img([av[i].split('=')[0]+'=s72-c-k',av[i]],(72,72),70)
    B=f'https://i.ytimg.com/vi/{i}/'
    return i,img([B+'oar2.jpg',B+'hqdefault.jpg'],(270,480),62) if f=='shorts' else img([B+'hq720.jpg',B+'mqdefault.jpg'],(400,225),62)
jobs=list(want.items())+[(i,'a') for i in av]
R=[x for x in ThreadPoolExecutor(24).map(one,jobs) if x[1]]
for p in O.glob('thumbs-*.json'): p.unlink()
N=4; d['thumbs']=[]
for k in range(N):
    n=f'thumbs-{k}.json'; d['thumbs'].append(n)
    (O/n).write_text('[\n'+',\n'.join(json.dumps(list(x)) for x in R[k::N])+'\n]')
(O/'data.json').write_text(json.dumps(d,ensure_ascii=False,separators=(',',':')),encoding='utf-8')
s=(S/'index.html').read_text(encoding='utf-8'); a,b=s.index('<!--PWA-->'),s.index('<!--/PWA-->')+len('<!--/PWA-->')
(O/'index.html').write_text(s[:a]+s[b:],encoding='utf-8')
print(len(jobs),'нужно,',len(R),'есть', {p.name:p.stat().st_size for p in O.iterdir()})
