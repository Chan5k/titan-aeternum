#!/usr/bin/env python3
"""Read only tracked Bastion DDL and selected application sources at a pinned Git commit.
No network, database connection, environment file, live rows or repository writes. Outputs
sanitized structural metadata only. An inventory is deliberately never a cutover certificate.
"""
import argparse, collections, json, os, pathlib, re, subprocess

SQLROOT = 'packages/database/src/migrations/'
SCOPE = ('apps/api/src/', 'apps/dashboard/src/', 'workers/protection-worker/src/',
         'workers/sentinel-worker/src/', 'packages/database/src/', 'packages/licensing/src/',
         'packages/storage/src/', 'packages/shared/src/')
LEX = re.compile(r"--[^\n]*|/\*[\s\S]*?\*/|(?:\$\$|\$[A-Za-z_]\w*\$)|'(?:''|[^'])*'")
WORDS = re.compile(r'[A-Za-z_][A-Za-z_0-9]*(?:\[\])?')
IDENT = r'[A-Za-z_][A-Za-z_0-9]*'
PATTERNS = {
    'ROW_LOCK':r'\bFOR\s+UPDATE\b','SKIP_LOCKED':r'\bSKIP\s+LOCKED\b',
    'ADVISORY_LOCK':r'\bpg_(?:try_)?advisory_(?:xact_)?lock',
    'DML_RETURNING':r'\bRETURNING\s+(?:\w|\*)','UPSERT':r'\bON\s+CONFLICT\b',
    'JSONB':r'(?:::jsonb|jsonb_\w+|->>|#>>)','CASTS':r'::(?:uuid|int|bigint|jsonb|text|timestamptz|inet|numeric)\b',
    'DATE_TIME':r"\b(?:date_trunc\s*\(|now\(\)|interval\s+')",
    'ARRAY':r'\b(?:unnest|array_agg|ANY)\s*\(','ILIKE':r'\bILIKE\b',
    'FILTER_AGGREGATE':r'\bFILTER\s*\(\s*WHERE','STRING_AGGREGATE':r'\bstring_agg\s*\(',
    'TRANSACTION_CALLBACK':r'\bwithTransaction\s*\(','JOIN':r'\bJOIN\s+[A-Za-z_][A-Za-z_0-9]*',
}
DDL_FEATURES = {'foreign_key':r'\bREFERENCES\s+\w+\s*\(', 'on_delete_cascade':r'\bON\s+DELETE\s+CASCADE',
 'on_delete_set_null':r'\bON\s+DELETE\s+SET\s+NULL','check':r'\bCHECK\s*\(',
 'multi_column_unique':r'\bUNIQUE\s*\(\s*\w+\s*,', 'multi_column_pk':r'\bPRIMARY\s+KEY\s*\(\s*\w+\s*,',
 'trigger':r'\bCREATE\s+TRIGGER\b','function':r'\bCREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\b',
 'index':r'\bCREATE\s+(?:UNIQUE\s+)?INDEX\b','partial_index':r'(?s)^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\b.*?\bWHERE\b'}
NATIVE = {'BIGINT','INTEGER','INT','TEXT','BOOLEAN','BOOL','SMALLINT','REAL','DOUBLE','FLOAT'}
BOUNDARY = {'UUID','CITEXT','JSONB','TIMESTAMPTZ','BIGSERIAL','NUMERIC','DECIMAL','TEXT[]','DATE'}

def masked_sql(text):
    """Blank comments/literal/dollar-body spans without changing offsets or line numbers."""
    chunks=[]; pos=0
    while True:
        m=LEX.search(text,pos)
        if not m: break
        chunks.append(text[pos:m.start()]); token=m.group(0); end=m.end()
        if token.startswith('$'):
            endpos=text.find(token,end)
            if endpos<0: raise ValueError('unclosed dollar body')
            end=endpos+len(token)
        chunks.append(re.sub(r'[^\n]', ' ', text[m.start():end])); pos=end
    chunks.append(text[pos:]); return ''.join(chunks)

def split_outer(text,sep=','):
    start=depth=0
    for n,c in enumerate(text):
        if c=='(': depth+=1
        elif c==')': depth-=1
        elif c==sep and depth==0:
            yield text[start:n]; start=n+1
    yield text[start:]

def node(name):
    return {'table':name,'create':None,'declared_column_types':{},'declaration_counts':{},
            'migration_files':[],'indexes':[], 'foreign_targets':[], 'other_ddl':[]}

def unescape_type(t): return t.upper()

def inspect_ddl(paths):
    tables={}; counts=collections.Counter(); extensions=[]; unknown=[]
    for f,raw in sorted(paths.items()):
        text=masked_sql(raw); start=0
        for match in re.finditer(r'[^;]*(?:;|\Z)',text):
            stmt=match.group(0).strip().rstrip(';').strip(); base=match.start()
            if not stmt: continue
            line=1+text.count('\n',0,base+len(match.group(0))-len(match.group(0).lstrip()))
            ref=f+':'+str(line)
            for key,pat in DDL_FEATURES.items(): counts[key]+=len(re.findall(pat,stmt,re.I))
            ext=re.match(r'CREATE\s+EXTENSION\s+(?:IF\s+NOT\s+EXISTS\s+)?('+IDENT+')',stmt,re.I)
            if ext: extensions.append(ext[1].lower()); continue
            ct=re.match(r'CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?('+IDENT+r')\s*\((.*)\)\s*$',stmt,re.I|re.S)
            alter=re.match(r'ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?('+IDENT+r')\b(.*)$',stmt,re.I|re.S)
            idx=re.match(r'CREATE\s+(UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?('+IDENT+r')\s+ON\s+('+IDENT+r')\s*\(',stmt,re.I)
            trig=re.match(r'CREATE\s+TRIGGER\s+('+IDENT+r')\s+.*?\s+ON\s+('+IDENT+r')\b',stmt,re.I|re.S)
            if not (ct or alter or idx or trig):
                if not re.match(r'(?:UPDATE|DELETE|INSERT|CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION)\b',stmt,re.I):unknown.append(ref)
                continue
            name=(ct[1] if ct else alter[1] if alter else idx[3] if idx else trig[2]).lower()
            table=tables.setdefault(name,node(name))
            if f not in table['migration_files']:table['migration_files'].append(f)
            table['foreign_targets']+=re.findall(r'\bREFERENCES\s+('+IDENT+r')\s*\(',stmt,re.I)
            for key in ('foreign_key','on_delete_cascade','on_delete_set_null','check','multi_column_pk','multi_column_unique','trigger'):
                c=len(re.findall(DDL_FEATURES[key],stmt,re.I))
                if c:table['declaration_counts'][key]=table['declaration_counts'].get(key,0)+c
            if idx:
                table['indexes'].append({'name':idx[2],'unique':bool(idx[1]),'partial':bool(re.search(r'\bWHERE\b',stmt,re.I)),'source':ref})
                continue
            if trig:continue
            if ct:table['create']=ref; defs=split_outer(ct[2])
            else:defs=split_outer(alter[2]);
            for d in defs:
                if alter:
                    added=re.match(r'\s*ADD\s+COLUMN\s+(?:IF\s+NOT\s+EXISTS\s+)?(.*)',d,re.I|re.S)
                    if not added:
                        table['other_ddl'].append(ref);continue
                    d=added[1]
                w=WORDS.findall(d.strip())
                if len(w)<2 or w[0].lower() in {'primary','unique','constraint','foreign','check'}:continue
                table['declared_column_types'][w[0].lower()]=unescape_type(w[1])
    for t in tables.values():t['foreign_targets']=sorted(set(x.lower() for x in t['foreign_targets']));t['other_ddl']=sorted(set(t['other_ddl']))
    return {'tables':dict(sorted(tables.items())),'ddl_declaration_counts':dict(sorted(counts.items())),
            'extensions_declared':sorted(set(extensions)),'unclassified_statement_origins':unknown,
            'migration_files':sorted(paths),'operational_table':'schema_migrations (creates itself in migrate.ts; excluded from DDL counts)'}

def tracked(repo,commit):
    env={**os.environ,'GIT_ALLOW_PROTOCOL':'','GIT_NO_LAZY_FETCH':'1','GIT_TERMINAL_PROMPT':'0','GIT_OPTIONAL_LOCKS':'0'}
    git=lambda *a,**kw:subprocess.check_output(['git','-C',str(repo),*a],env=env,**kw)
    if not re.fullmatch(r'[0-9a-f]{40}',commit):raise ValueError('Pass full immutable commit SHA')
    actual=git('rev-parse','--verify',commit+'^{commit}').decode().strip()
    if actual!=commit:raise ValueError('Pin mismatch')
    ls=git('ls-tree','-r','-z',commit).split(b'\0')
    objects=[]
    for ent in ls:
        if not ent:continue
        header,nb=ent.split(b'\t',1);p=nb.decode('utf-8')
        isddl=bool(re.fullmatch(SQLROOT+r'\d{4}_[A-Za-z0-9_]+\.sql',p))
        iscode=p.startswith(SCOPE) and p.endswith(('.ts','.tsx','.js','.mjs')) and not re.search(r'(?:^|/)(?:test|tests|fixtures|node_modules)/|\.test\.|\.spec\.|\.d\.ts$',p)
        if not (isddl or iscode):continue
        oid=header.split()[2].decode();objects.append((p,oid,isddl))
    p=subprocess.Popen(['git','-C',str(repo),'cat-file','--batch'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,env=env)
    payload,_=p.communicate((''.join(oid+'\n' for _,oid,_ in objects)).encode())
    if p.returncode:raise RuntimeError('git cat-file failed')
    import io
    buf=io.BytesIO(payload); ddl={};sources={}
    for path,oid,isddl in objects:
        h=buf.readline().decode().split()
        if len(h)!=3 or h[:2]!=[oid,'blob']:raise ValueError('unexpected blob header')
        s=buf.read(int(h[2])).decode('utf-8-sig');
        if buf.read(1)!=b'\n':raise ValueError('bad blob size')
        (ddl if isddl else sources)[path]=s
    if not ddl:raise ValueError('no migrations matched')
    return ddl,sources

def scan_queries(sources):
    out={}
    for feature,pat in PATTERNS.items():
        byfile={}
        for path,source in sorted(sources.items()):
            lines=sorted(set(source.count('\n',0,m.start())+1 for m in re.finditer(pat,source,re.I)))
            if lines:byfile[path]=lines
        out[feature]=byfile
    return out

def inventory(repo,commit):
    ddl,code=tracked(repo,commit); d=inspect_ddl(ddl)
    return dict(schema_version=1,kind='bastion_pg_source_inventory',inventory_complete=False,
                source_revision=commit,source_profile='unknown (no live catalog read)',ddl=d,
                source_query_pattern_lines=scan_queries(code),scanned_application_files=len(code),
                limitations=['Declarations and source-line indicators are not effective catalog or executed SQL.',
                'Dynamic queries, runtime deployment shape, collations, database locale, data distribution, precision, volume and migration state require separate qualification.',
                'No SQL or default-expression bodies, credentials, rows or object payloads are exported.'])

def main():
    a=argparse.ArgumentParser(description=__doc__);a.add_argument('--repo',required=True,type=pathlib.Path);a.add_argument('--commit',required=True)
    opt=a.parse_args();print(json.dumps(inventory(opt.repo,opt.commit),indent=2,sort_keys=True))
if __name__=='__main__':main()
