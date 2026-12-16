import json
from pathlib import Path
maps=json.loads((Path(__file__).parent/'chapter-map.json').read_text('utf-8-sig'))

import csv, hashlib, io, json, math, re, subprocess
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED
root=Path.cwd()
out=root/'.titan-local'/'aeternum-audit'
old=Path('D:/test elgpt - next project')
def read(p): return Path(p).read_text('utf-8-sig',errors='replace')
def sha(b): return hashlib.sha256(b).hexdigest()
def emit_csv(p,rows):
 with (out/p).open('w',encoding='utf-8-sig',newline='') as f: csv.writer(f).writerows(rows)
files=set(subprocess.check_output(['git','ls-files','-z','--cached','--others','--exclude-standard']).decode().split('\0'))-{''}
prefixes=('src/','examples/','console/','sdk/','tests/','tools/','docs/','evidence/')
top={'.dockerignore','.gitattributes','.gitignore','Cargo.lock','Cargo.toml','compose.phase2-chaos.yaml','compose.yaml','Dockerfile','README.md','Run TITAN.cmd','Stop TITAN.cmd'}
for f in sorted(files):
 if not (f in top or f.startswith(prefixes)): continue
 if any(x in (part.lower() for part in Path(f).parts) for x in ('.env','.git','.titan-local','target','node_modules','.next','out','__pycache__','.venv','.prisma')) or Path(f).suffix.lower() in ('.pem','.key','.sqlite','.db','.exe','.dll'):
  raise AssertionError('Refused unexpected artifact filename '+f)
files=sorted(f for f in files if f in top or f.startswith(prefixes))
for f in files: assert Path(f).is_file() and not Path(f).is_symlink(),f
history={}
for p in (old/'evidence').iterdir():
 if p.is_file() and p.suffix.lower() in ('.json','.jsonl','.txt','.md'):
  history['history/phase1/evidence/'+p.name]=p
for p in (old/'console/screenshots').glob('*.png'): history['history/phase1/console/screenshots/'+p.name]=p
for n in ('requirements.md','architecture.md','performance.md','execution-journal.md'):
 p=old/'docs'/n
 if p.is_file(): history['history/phase1/docs/'+n]=p
# Source LOC deliberately excludes test code, archived fixtures, generated or third-party assets.
code_ext={'.rs','.mjs','.cjs','.ts','.tsx','.js','.jsx','.css','.py','.sh','.ps1','.cmd','.java','.toml','.yaml','.yml'}
impl=[]; verification=[]
for f in files:
 p=Path(f); parts=p.parts
 if f.startswith(('docs/','evidence/')) or p.name.endswith(('.d.ts','.lock','.min.js')): continue
 if p.suffix.lower() not in code_ext and f!='Dockerfile':continue
 data=read(p).splitlines()
 total=sum(bool(l.strip()) for l in data)
 if 'tests' in parts or p.stem=='tests' or p.name.endswith(('.test.mjs','.test.ts')) or f.startswith('tests/'):
  verification.append([f,total]);continue
 if f.startswith(('src/','console/','tools/','sdk/','examples/')) or f in top: impl.append([f,total])
# Embedded test functions in mixed files are separated conservatively when a standalone Rust cfg(test)
# declaration precedes a top-level module; all other inline checks remain counted in handwritten source.
mixed=[]
for ent in impl:
 f=ent[0]
 if not f.endswith('.rs'):continue
 seq=read(f).splitlines();i=0
 while i < len(seq)-1:
  if re.match(r'^#\[cfg\(test\)\]\s*$',seq[i]) and re.match(r'^mod \w+ \{',seq[i+1]):
   j=next((k for k in range(i+2,len(seq)) if seq[k]=='}'),None)
   if j is not None:
    n=sum(bool(l.strip()) for l in seq[i:j+1]);ent[1]-=n;mixed.append([f,i+1,j+1,n]);i=j
  i+=1
loc={'method':'Nonblank physical handwritten lines; comments included. Tracked/current source and config. Excludes vendor, generated artifacts, dependency manifests that are lockfiles, archives, historical copies, standalone tests, and unambiguously top-level Rust cfg(test) modules. Inline checks and shell/deployment code count. See generator for exact rules.','implementation_lines':sum(x[1] for x in impl),'separate_test_file_lines':sum(x[1] for x in verification),'top_level_rust_test_modules_lines':sum(x[3] for x in mixed),'implementation_files':impl,'separate_test_files':verification,'embedded_test_modules_removed':mixed}
(out/'LOC.json').write_text(json.dumps(loc,indent=2)+'\n',encoding='utf-8')
matrix=[['phase','section','requirement','status','implementation references','executable check references','evidence references','scope or gap','requirement source and line']]
def existing(s):
 result=[]
 for f in s.split(';'):
  if not f:continue
  result.append(f if (root/f).exists() or f in history else f+' (not in snapshot; see phase report)')
 return ';'.join(result)
def row(phase,section,content,status,s,t,e,lim,line):
 matrix.append([phase,section,content,status,existing(s),existing(t),existing(e),lim,line])
section=''
p1='history/phase1/docs/requirements.md'
for idx,line in enumerate(read(history.get(p1,'docs/requirements.md')).splitlines(),1):
 if line.startswith('## '):section=line[3:]
 m=re.match(r'^\|\s*([VIPN])\s*\|\s*(.*?)\s*\|\s*(.*?)\s*\|',line)
 if m:
  status,text,detail=m.groups()
  refs=';'.join(dict.fromkeys(re.findall(r'(?:src|tests|tools|console|sdk)/[A-Za-z0-9_./-]+\.[A-Za-z]+',detail)))
  row('I',section,text,{'V':'Implemented, verified within bounds','I':'Unverified or incompletely qualified','P':'Partially implemented','N':'Not implemented or not demonstrated'}[status],refs,refs if refs else 'history/phase1/docs/requirements.md','history/phase1/evidence/rust-release-tests.txt;history/phase1/docs/requirements.md',detail,p1+':'+str(idx))
 m=re.match(r'^\|\s*([^|]+?)\s*\|\s*([VIPN])\s*\|\s*(.*?)\s*\|',line)
 if m:
  step,status,detail=m.groups()
  row('I',section,'Live challenge steps: '+step,{'V':'Implemented, verified within bounds','I':'Unverified','P':'Partially implemented','N':'Not implemented'}[status],'tools/demo.py','tools/demo.py;tools/verify_readonly.py','history/phase1/evidence/demo-117032cc.jsonl',detail,p1+':'+str(idx))
p2='docs/phase2-verdict.md'
p2refs=[
('src/raft.rs;src/node/durable.rs','src/raft/tests.rs','evidence/phase2-snapshot-native-a08e55e0.jsonl;evidence/phase2-raft-schedules.txt'),
('tools/phase2_shards.py','evidence/phase5-baseline-check.py','evidence/phase2-shards-ext4.jsonl'),
('tools/phase2_shards.py','evidence/phase5-baseline-check.py','evidence/phase2-shards-verification.json'),
('tools/phase2_shards.py','evidence/phase5-baseline-check.py','evidence/phase2-shards-ext4.jsonl'),
('src/raft.rs','src/raft/tests.rs','docs/phase2-consensus.md'),
('src/security.rs;src/node/transport.rs','tools/verify_readonly.py','evidence/phase2-mtls-ext4.json'),
('src/sql/query.rs','tests/sql.rs','evidence/phase2-pg-fixed.json;evidence/phase2-pg-fixed.jsonl.gz'),
('src/tx.rs;src/storage/images.rs','tests/phase2_storage_profile.rs','evidence/phase2-storage-million.txt')]
seq=0
for idx,line in enumerate(read(p2).splitlines(),1):
 if not line.startswith('| ') or '**' not in line or seq>=8:continue
 _,req,obs,lim,*_=line.split('|')
 s,t,e=p2refs[seq]; seq+=1
 row('II',str(seq),req.strip(),['Implemented, verified within bounds','Partially implemented','Experimental, verified within bounds','Partially implemented','Not implemented','Partially implemented','Implemented, verified within bounds','Partially implemented'][seq-1],s,t,e,obs.strip()+' '+lim.strip(),p2+':'+str(idx))
for label,s,t,e,lim in [
 ('100,000 seeds per Raft configuration','src/raft/simulation.rs','src/raft/tests.rs','evidence/phase2-raft-schedules.txt','Finite seeds, shared range.'),
 ('PostgreSQL differential workload and negative tests','src/sql/query.rs','tests/sql.rs','evidence/phase2-pg-fixed.json','5,316 cases on bounded corpus.'),
 ('Concurrent fault injection and live demonstration','tools/phase2_native.py;tools/demo.py','tools/phase2_native.py','evidence/phase2-chaos-a3471abbb022.summary.json;evidence/demo-e92f1509.jsonl','Actual single-host, not physical power-cut.'),
 ('10 million records if resources permit','src/tx.rs','tests/phase2_storage_profile.rs','evidence/phase2-storage-million.txt','Phase II test only verified 1M; Phase III standalone subsequently reached 10M.'),
 ('Profiling/fix indexed read bottleneck','src/node.rs;tools/phase2_read_perf.py','tools/phase2_read_perf.py','evidence/phase2-indexed-read-comparison.json','Explicit quorum read path; not a durable command.'),
 ('Regressions, independent roles and final release','src/raft/tests.rs;docs/phase2-agents.md','tests/sql.rs;tools/phase2_native.py','evidence/phase2-native-release-tests.txt;evidence/phase2-final-summary.json','Finite clean final suite; earlier failures retained.')]:
 row('II','Acceptance',label,'Partially implemented' if label.startswith(('10 million','Profiling')) else 'Implemented, verified within bounds',s,t,e,lim,'docs/PHASE-II.md')
for phase,sp in [('III',Path('docs/phase3-specification.md')),('IV',Path('docs/phase4-specification.md')),('V',out/'phase5-specification.txt')]:
 chapter=None; section=''; section_text=''; data=maps[phase]
 for idx,line in enumerate(read(sp).splitlines(),1):
  text=line.strip()
  if not text or text=='---' or text.startswith(chr(96)*3):continue
  m=re.match(r'^#\s+(\d+)\.\s+(.*)',text)
  if m:
   chapter=m.group(1); section=chapter;section_text=m.group(2).strip()
   status,s,t,e,lim=data.get(chapter,["Unverified","","","","No direct qualification."])
   row(phase,section,section_text,status,s,t,e,lim,sp.name+':'+str(idx));continue
  if chapter is None:continue
  m2=re.match(r'^##\s+(\d+(?:\.\d+)+)\.?\s+(.*)',text)
  if m2:section=m2.group(1)
  status,s,t,e,lim=data.get(chapter,["Unverified","","","","No direct qualification."])
  # Heading support is not individual proof. Explicit missing families and wholly absent chapters carry a negative classification.
  detail='Not implemented' if status=='Not implemented' else 'Unverified as a separate criterion'
  limitation='Chapter '+chapter+': '+lim
  lowered=text.lower()
  if phase=='V' and chapter=='6' and any(k in lowered for k in ('valid time','transaction time','as of','bitemporal','historical point')):
   detail='Experimental, verified within bounds';limitation='Only for local point records and bounded revisions. '+lim
  if any(k in lowered for k in ('1 billion','100 million','1,000,000,000','geographically distributed','custom machine code','native jit','gpu-accelerated','distributed dataflow','universal dataflow','automatic replica placement','joint consensus','physical power loss')):
   detail='Not implemented or not demonstrated';limitation='No qualifying evidence for this criterion. '+lim
  row(phase,section,text,detail,s,t,e,limitation,sp.name+':'+str(idx))
emit_csv('REQUIREMENTS.csv',matrix)
# Index saved measurements without silently manufacturing unrecorded quantiles.
perf=[['source','environment or path','fixture rows','workers','operations','ops/s','p50 ms','p95 ms','p99 ms','scope']]
for sp in ['history/phase1/evidence/benchmark.json','evidence/benchmark.json','evidence/phase2-indexed-read-comparison.json','evidence/phase2-indexed-read-ext4-candidate.json','evidence/phase2-indexed-read-before-lock-fix.json']:
 path=history.get(sp,Path(sp))
 if not path.exists():continue
 obj=json.loads(read(path))
 for v in obj.get('runs',[]):
  perf.append([sp,(obj.get('runtime',obj.get('environment',''))+' '+v.get('mode','')).strip(),obj.get('records'),v.get('workers'),v.get('operations'),v.get('ops_per_second'),v.get('p50_ms'),v.get('p95_ms','not captured'),v.get('p99_ms'),'Historical five-voter workload'])
for rate,med,tail,label in [(17.7,448.948,503.918,'durable SQL'),(1740.4,4.270,13.906,'quorum query')]:
 perf.append(['evidence/phase3-blackout/blackout-1797433987460116112.json',label,100000,8,256,rate,med,'not captured',tail,'WSL disk-backed; final Phase III'])
obj=json.loads(read('evidence/phase3-query-current-2.json'))
for v in obj['samples']:
 a=sorted(v['samples_ns']); n=len(a)
 perf.append(['evidence/phase3-query-current-2.json',v['case'],str(obj['rows']),1,n,'not measured',v['median_ns']/1e6,v['p95_nearest_rank_ns']/1e6,a[math.ceil(0.99*n)-1]/1e6,'In-process only; p99 derived nearest-rank from raw samples, not service latency'])
emit_csv('THROUGHPUT.csv',perf)
testlines=[['artifact','mode','passing','failing','ignored','filtered','notes']]
logmap={
 'history/phase1/evidence/rust-release-tests.txt':'Phase I release',
 'evidence/phase2-native-release-tests.txt':'Phase II canonical release',
 'evidence/phase2-native-release-before-lock-fix.txt':'stored intermediate failure',
 'evidence/phase2-native-release-pre-fix.txt':'stored intermediate failure',
 'evidence/phase3-streaming-release-tests.log':'Phase III streaming release or its recorded stages',
 'evidence/phase3-integrated-tests-ext4.txt':'Phase III earlier qualifying suite, overlaps streaming',
 'evidence/phase3-scale-wsl.txt':'Phase III original standalone scale trace',
 'evidence/phase3-scale-wsl-streaming.txt':'Phase III standalone streaming scale retest',
 'evidence/phase4-integrated-release-tests.txt':'Phase IV combined and separate filtered WAL notices, do not re-total',
 'evidence/phase5-integrated-release-tests.txt':'Phase V combined, 2 filtered by --skip scale'}
for label,note in logmap.items():
 p=history.get(label,Path(label))
 if not p.exists():continue
 lines=read(p).splitlines(); curr='unnamed runner'; runs=0
 for line in lines:
  if re.search(r'\bRunning\b',line) and ('target' in line or 'tests/' in line):curr=line.strip()
  m=re.search(r'test result: (?:ok|FAILED)\.\s*(\d+) passed; (\d+) failed; (\d+) ignored; \d+ measured; (\d+) filtered out',line)
  if m:testlines.append([label,curr,*m.groups(),note]);runs+=1
 if not runs:testlines.append([label,'Narrative or truncated raw stdout','','','','',note+'; report separately'])
emit_csv('TEST-RUNS.csv',testlines)
(out/'SNAPSHOT.json').write_text(json.dumps({'base_git_commit':subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),'method':'Working-tree byte snapshot of tracked and allowed untracked project files; no .git history or deployment binary.', 'requirements_rows':len(matrix)-1,'source_files':len(files),'phase1_retained_files':len(history),'phase5_specification_sha256':sha((out/'phase5-specification.txt').read_bytes())},indent=2)+'\n',encoding='utf-8')
source_names=set(files)
audit_names=['COMPLETION-AUDIT.md','REPRODUCE.md','REQUIREMENTS.csv','LOC.json','TEST-RUNS.csv','THROUGHPUT.csv','SNAPSHOT.json','phase5-specification.txt','build-audit.py','chapter-map.json']
paths={f:root/f for f in files}|history|{'audit/'+x:out/x for x in audit_names}
dest=root/'.titan-local'/'TITAN-AETERNUM-completion-audit.zip'
sizes=0
with ZipFile(dest,'w',ZIP_DEFLATED,compresslevel=8) as z:
 manifest=[]
 for f,p in sorted(paths.items()):
  b=p.read_bytes()
  # Detect private key PEM, classic GitHub PAT, and obvious cloud access keys, without printing values.
  if b'-----BEGIN ' + b'PRIVATE KEY-----' in b or re.search(rb'\b(?:ghp_[A-Za-z0-9]{36}|AKIA[A-Z0-9]{16})\b',b):
   raise AssertionError('Credential-like material; inspect '+f)
  z.writestr(f,b);sizes+=len(b);manifest.append(sha(b)+'  '+f)
 z.writestr('MANIFEST.sha256','\n'.join(manifest)+'\n')
with ZipFile(dest) as z:
 assert z.testzip() is None
 listed=dict(line.split('  ',1)[::-1] for line in z.read('MANIFEST.sha256').decode().splitlines())
 assert set(listed)==set(z.namelist())-{'MANIFEST.sha256'}
 assert all(sha(z.read(f))==h for f,h in listed.items())
 print(json.dumps({'zip':str(dest),'bytes':dest.stat().st_size,'uncompressed_bytes':sizes,'sha256':sha(dest.read_bytes()),'entries':len(listed)+1,'matrix_rows':len(matrix)-1,'implementation_lines':loc['implementation_lines'],'test_file_lines':loc['separate_test_file_lines'],'embedded_test_lines':loc['top_level_rust_test_modules_lines']}))

