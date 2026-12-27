from datetime import datetime,timedelta
from pathlib import Path
import zipfile,hashlib
start=datetime(2025,6,13)
end=datetime(2025,7,3,23,45)
gap0=datetime(2025,6,14,18)
gap1=datetime(2025,7,2,2)
cur=start; manifest=[]; expected=[]; absent=[]
while cur<=end:
    stamp=cur.strftime('%Y%m%d%H%M%S')
    day=stamp[:8]
    if gap0<=cur<=gap1:
        absent.append(stamp)
    else:
        name=stamp+'.gkg.csv.zip'
        path=Path('fixtures')/name
        content=[]
        for ridx in range(2):
            fields=[b'']*27
            rid=f'{stamp}-{ridx+1}'
            fields[0]=rid.encode();fields[1]=stamp.encode()
            fields[4]=b'https://example.invalid/'+(b'ni\xf1o' if day=='20250614' and cur.hour==0 and cur.minute==0 and ridx==0 else b'neutral')
            # GKG V2Persons and V2Organizations: see package schema.
            match = day in ('20250614','20250702') and cur.minute%30==0 and ridx==0
            fields[12]= b'Example Researcher,10' if match else b'Jane Example,10'
            fields[14]= b'Sample Harbor,20' if match else b'Example Ltd,20'
            if match: expected.append(rid)
            content.append(b'\t'.join(fields))
        if stamp=='20250703000000': content=[] # valid ZIP, empty data member
        with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED) as z:
            meta=zipfile.ZipInfo(stamp+'.gkg.csv',(2025,1,1,0,0,0));meta.compress_type=zipfile.ZIP_DEFLATED
            z.writestr(meta,b'\n'.join(content)+(b'\n' if content else b''))
        raw=path.read_bytes()
        manifest.append(f'{len(raw)} {hashlib.md5(raw).hexdigest()} https://data.gdeltproject.org/gdeltv2/{name}')
    cur+=timedelta(minutes=15)
Path('manifest.txt').write_text('\n'.join(manifest)+'\n')
Path('expected_ids.txt').write_text('\n'.join(expected)+'\n')
Path('absent_slots.txt').write_text('\n'.join(absent)+'\n')
print(f'{len(manifest)} listed; {len(absent)} intentionally absent; {len(expected)} expected matches')
assert len(absent)==1665
