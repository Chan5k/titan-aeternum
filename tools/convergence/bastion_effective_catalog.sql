-- Only for the immutable generated empty Bastion fixture. Return one canonicalizable JSON object.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL search_path TO pg_catalog;
SET LOCAL timezone TO 'UTC';
SET LOCAL datestyle TO 'ISO, YMD';
WITH
rel AS (
  SELECT c.* FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
  WHERE n.nspname='public'
    AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid='pg_class'::regclass
                    AND d.objid=c.oid AND d.refclassid='pg_extension'::regclass AND d.deptype='e')
),
tab AS (SELECT * FROM rel WHERE relkind IN ('r','p')),
appfunc AS (
  SELECT p.* FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
  WHERE n.nspname='public'
    AND NOT EXISTS(SELECT 1 FROM pg_depend d WHERE d.classid='pg_proc'::regclass
      AND d.objid=p.oid AND d.refclassid='pg_extension'::regclass AND d.deptype='e')
),
cols AS (
  SELECT t.relname, a.*, pg_get_expr(f.adbin,f.adrelid,false) AS defexpr,
    ns.nspname AS type_schema, typ.typname, co.collname, cn.nspname AS coll_schema
  FROM tab t JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum>0 AND NOT a.attisdropped
  JOIN pg_type typ ON typ.oid=a.atttypid JOIN pg_namespace ns ON ns.oid=typ.typnamespace
  LEFT JOIN pg_attrdef f ON f.adrelid=t.oid AND f.adnum=a.attnum
  LEFT JOIN pg_collation co ON co.oid=a.attcollation LEFT JOIN pg_namespace cn ON cn.oid=co.collnamespace
),
cons AS (
  SELECT con.* FROM pg_constraint con JOIN tab t ON t.oid=con.conrelid
),
apptrigger AS (
  SELECT tr.* FROM pg_trigger tr JOIN tab t ON t.oid=tr.tgrelid WHERE NOT tr.tgisinternal
),
sources AS (
  SELECT 'pg_class'::regclass AS classid, oid FROM rel
  UNION ALL SELECT 'pg_constraint'::regclass,oid FROM cons
  UNION ALL SELECT 'pg_trigger'::regclass,oid FROM apptrigger
  UNION ALL SELECT 'pg_proc'::regclass,oid FROM appfunc
  UNION ALL SELECT 'pg_attrdef'::regclass,a.oid FROM pg_attrdef a JOIN tab t ON t.oid=a.adrelid
),
refs AS (
  SELECT DISTINCT jsonb_build_object('source_type',s.type,'source',s.identity,
     'target_type',r.type,'target',r.identity,'dependency_kind',d.deptype) AS item
  FROM sources x JOIN pg_depend d ON d.classid=x.classid AND d.objid=x.oid
  CROSS JOIN LATERAL pg_identify_object(d.classid,d.objid,d.objsubid) s
  CROSS JOIN LATERAL pg_identify_object(d.refclassid,d.refobjid,d.refobjsubid) r
)
SELECT jsonb_build_object(
 'catalog_version',1,
 'scope','empty public Bastion schema from pinned migrations; excludes live deployment',
 'schema','public',
 'profile',(SELECT jsonb_build_object('server_version_num',current_setting('server_version_num')::integer,
   'encoding',pg_encoding_to_char(encoding),'datcollate',datcollate,'datctype',datctype,
   'locale_provider',datlocprovider,'database_collation_version',datcollversion)
   FROM pg_database WHERE datname=current_database()),
 'migrations',(SELECT jsonb_agg(name ORDER BY name COLLATE "C") FROM public.schema_migrations),
 'extensions',(SELECT coalesce(jsonb_agg(jsonb_build_object('name',e.extname,'version',e.extversion,
   'schema',n.nspname) ORDER BY e.extname COLLATE "C"),'[]'::jsonb)
   FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace),
 'relations',(SELECT coalesce(jsonb_agg(jsonb_build_object('name',relname,'kind',relkind,
   'persistence',relpersistence,'partition',relispartition) ORDER BY relname COLLATE "C"),'[]'::jsonb) FROM rel),
 'tables',(SELECT coalesce(jsonb_agg(jsonb_build_object(
    'name',t.relname,'partition',t.relispartition,'rls',t.relrowsecurity,'force_rls',t.relforcerowsecurity,
    'columns',(SELECT jsonb_agg(jsonb_build_object(
      'position',a.attnum,'name',a.attname,'type',format_type(a.atttypid,a.atttypmod),
      'type_namespace',a.type_schema,'type_name',a.typname,'type_modifier',a.atttypmod,
      'array_dimensions_declared',a.attndims,'nullable',NOT a.attnotnull,'identity',a.attidentity,
      'generated',a.attgenerated,'collation',(CASE WHEN a.collname IS NULL THEN NULL
        ELSE jsonb_build_array(a.coll_schema,a.collname) END),
      'default_category',CASE
        WHEN a.defexpr IS NULL THEN 'none'
        WHEN a.defexpr ~ '^nextval\(' THEN 'sequence'
        WHEN a.defexpr ~ '^((pg_catalog\.)?gen_random_uuid|public\.gen_random_uuid)\(\)$' THEN 'uuid_generator'
        WHEN a.defexpr ~ '^(now\(\)|CURRENT_TIMESTAMP)$' THEN 'current_timestamp'
        WHEN a.defexpr LIKE '%date_trunc(%' THEN 'date_truncation_expression'
        WHEN a.defexpr IN ('true','false') THEN 'boolean_literal'
        WHEN a.defexpr ~ '^-?[0-9]+([.][0-9]+)?(::.*)?$' THEN 'numeric_literal'
        WHEN left(a.defexpr,1)=chr(39) THEN 'quoted_literal'
        ELSE 'other_expression'
      END,
      'default_expression_sha256',CASE WHEN a.defexpr IS NULL THEN NULL
        ELSE encode(sha256(convert_to(a.defexpr,'UTF8')),'hex') END
    ) ORDER BY a.attnum) FROM cols a WHERE a.attrelid=t.oid)
 ) ORDER BY t.relname COLLATE "C"),'[]'::jsonb) FROM tab t),
 'constraints',(SELECT coalesce(jsonb_agg(jsonb_build_object(
   'table',t.relname,'name',k.conname,'type',k.contype,
   'columns',coalesce((SELECT jsonb_agg(a.attname ORDER BY z.ord)
     FROM unnest(k.conkey) WITH ORDINALITY z(num,ord)
     JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=z.num),'[]'::jsonb),
   'foreign_target',CASE WHEN k.contype='f' THEN jsonb_build_object(
     'schema',pn.nspname,'table',p.relname,'columns',(SELECT jsonb_agg(a.attname ORDER BY z.ord)
     FROM unnest(k.confkey) WITH ORDINALITY z(num,ord)
     JOIN pg_attribute a ON a.attrelid=p.oid AND a.attnum=z.num)) ELSE NULL END,
   'delete_action',CASE WHEN k.contype='f' THEN
     CASE k.confdeltype WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
       WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' ELSE 'UNRECOGNIZED' END END,
   'update_action',CASE WHEN k.contype='f' THEN
     CASE k.confupdtype WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
       WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' ELSE 'UNRECOGNIZED' END END,
   'delete_set_columns',coalesce((SELECT jsonb_agg(a.attname ORDER BY z.ord)
     FROM unnest(k.confdelsetcols) WITH ORDINALITY z(num,ord)
     JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=z.num),'[]'::jsonb),
   'match',CASE WHEN k.contype='f' THEN CASE k.confmatchtype
     WHEN 's' THEN 'SIMPLE' WHEN 'f' THEN 'FULL' WHEN 'p' THEN 'PARTIAL' ELSE 'UNRECOGNIZED' END END,
   'deferrable',k.condeferrable,'initially_deferred',k.condeferred,'validated',k.convalidated,
   'no_inherit',k.connoinherit,'supporting_index',i.relname,
   'definition_sha256',encode(sha256(convert_to(pg_get_constraintdef(k.oid,false),'UTF8')),'hex')
 ) ORDER BY t.relname COLLATE "C",k.conname COLLATE "C"),'[]'::jsonb)
   FROM cons k JOIN tab t ON t.oid=k.conrelid LEFT JOIN pg_class p ON p.oid=k.confrelid
   LEFT JOIN pg_namespace pn ON pn.oid=p.relnamespace LEFT JOIN pg_class i ON i.oid=k.conindid),
 'indexes',(SELECT coalesce(jsonb_agg(jsonb_build_object(
   'table',t.relname,'name',ix.relname,'method',am.amname,'primary',i.indisprimary,
   'unique',i.indisunique,'nulls_not_distinct',i.indnullsnotdistinct,
   'valid',i.indisvalid,'ready',i.indisready,'immediate',i.indimmediate,
   'key_columns',i.indnkeyatts,'columns_total',i.indnatts,
   'columns',(SELECT jsonb_agg(jsonb_build_object('position',z.ord,'name',a.attname,
     'key',z.ord<=i.indnkeyatts,'expression',z.att=0,
     'definition_sha256',encode(sha256(convert_to(pg_get_indexdef(i.indexrelid,z.ord::integer,false),'UTF8')),'hex'))
     ORDER BY z.ord) FROM unnest(i.indkey::smallint[]) WITH ORDINALITY z(att,ord)
     LEFT JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=z.att),
   'operator_classes',(SELECT jsonb_agg(jsonb_build_array(n.nspname,oc.opcname) ORDER BY z.ord)
     FROM unnest(i.indclass::oid[]) WITH ORDINALITY z(op,ord) JOIN pg_opclass oc ON oc.oid=z.op
     JOIN pg_namespace n ON n.oid=oc.opcnamespace),
   'index_options',i.indoption::smallint[],
   'partial',(i.indpred IS NOT NULL),'has_expression',(i.indexprs IS NOT NULL),
   'predicate_sha256',CASE WHEN i.indpred IS NULL THEN NULL
     ELSE encode(sha256(convert_to(pg_get_expr(i.indpred,i.indrelid,false),'UTF8')),'hex') END,
   'definition_sha256',encode(sha256(convert_to(pg_get_indexdef(i.indexrelid),'UTF8')),'hex')
 ) ORDER BY t.relname COLLATE "C",ix.relname COLLATE "C"),'[]'::jsonb)
   FROM pg_index i JOIN tab t ON t.oid=i.indrelid JOIN rel ix ON ix.oid=i.indexrelid
   JOIN pg_am am ON am.oid=ix.relam),
 'sequences',(SELECT coalesce(jsonb_agg(jsonb_build_object(
   'name',r.relname,'type',format_type(s.seqtypid,NULL),'start',s.seqstart::text,
   'increment',s.seqincrement::text,'min',s.seqmin::text,'max',s.seqmax::text,
   'cache',s.seqcache::text,'cycle',s.seqcycle,
   'owned_by',(SELECT jsonb_agg(jsonb_build_array(t.relname,a.attname,d.deptype)
       ORDER BY t.relname COLLATE "C",a.attname COLLATE "C")
     FROM pg_depend d JOIN tab t ON t.oid=d.refobjid
     JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=d.refobjsubid
     WHERE d.classid='pg_class'::regclass AND d.objid=r.oid
       AND d.refclassid='pg_class'::regclass AND d.deptype IN ('a','i'))
 ) ORDER BY r.relname COLLATE "C"),'[]'::jsonb) FROM pg_sequence s JOIN rel r ON r.oid=s.seqrelid),
 'functions',(SELECT coalesce(jsonb_agg(jsonb_build_object(
   'name',p.proname,'arguments',pg_get_function_identity_arguments(p.oid),
   'return_type',pg_get_function_result(p.oid),'kind',p.prokind,'language',l.lanname,
   'volatility',p.provolatile,'strict',p.proisstrict,'security_definer',p.prosecdef,
   'parallel',p.proparallel,'has_config',p.proconfig IS NOT NULL,
   'definition_sha256',encode(sha256(convert_to(pg_get_functiondef(p.oid),'UTF8')),'hex')
 ) ORDER BY p.proname COLLATE "C",pg_get_function_identity_arguments(p.oid) COLLATE "C"),'[]'::jsonb)
   FROM appfunc p JOIN pg_language l ON l.oid=p.prolang),
 'triggers',(SELECT coalesce(jsonb_agg(jsonb_build_object(
   'table',t.relname,'name',tr.tgname,'function_schema',ns.nspname,'function',f.proname,
   'enabled',tr.tgenabled,'row',(tr.tgtype&1)<>0,
   'timing',CASE WHEN (tr.tgtype&2)<>0 THEN 'BEFORE'
      WHEN (tr.tgtype&64)<>0 THEN 'INSTEAD OF' ELSE 'AFTER' END,
   'events',to_jsonb(array_remove(ARRAY[
      CASE WHEN (tr.tgtype&4)<>0 THEN 'INSERT' END,CASE WHEN (tr.tgtype&8)<>0 THEN 'DELETE' END,
      CASE WHEN (tr.tgtype&16)<>0 THEN 'UPDATE' END,CASE WHEN (tr.tgtype&32)<>0 THEN 'TRUNCATE' END],NULL)),
   'has_when',tr.tgqual IS NOT NULL,'argument_count',tr.tgnargs,
   'deferrable',tr.tgdeferrable,'initially_deferred',tr.tginitdeferred,
   'definition_sha256',encode(sha256(convert_to(pg_get_triggerdef(tr.oid,false),'UTF8')),'hex')
 ) ORDER BY t.relname COLLATE "C",tr.tgname COLLATE "C"),'[]'::jsonb)
   FROM apptrigger tr JOIN tab t ON t.oid=tr.tgrelid JOIN pg_proc f ON f.oid=tr.tgfoid
   JOIN pg_namespace ns ON ns.oid=f.pronamespace),
 'dependencies',(SELECT coalesce(jsonb_agg(item ORDER BY item::text COLLATE "C"),'[]'::jsonb) FROM refs),
 'internal_table_triggers',(SELECT count(*) FROM pg_trigger tr JOIN tab t ON t.oid=tr.tgrelid
    WHERE tr.tgisinternal),
 'policies',(SELECT count(*) FROM pg_policy p JOIN tab t ON t.oid=p.polrelid)
)::text;
COMMIT;
