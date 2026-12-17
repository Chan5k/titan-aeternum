BEGIN READ ONLY; SELECT 'read-by:' || pg_backend_pid();

SELECT jsonb_agg(jsonb_build_array(id,state,owner,epoch,fence,heartbeat_us,fixture_tag) ORDER BY id)::text
  FROM convergence_lease_jobs;

SELECT jsonb_agg(jsonb_build_array(a.attname,
 CASE format_type(a.atttypid,a.atttypmod) WHEN 'bigint' THEN 'Integer'
   WHEN 'text' THEN 'Text' WHEN 'uuid' THEN 'Uuid' ELSE 'unexpected' END,
 NOT a.attnotnull,COALESCE((SELECT i.indisprimary
 FROM pg_index i WHERE i.indrelid=a.attrelid AND i.indisprimary
   AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum),false))
 ORDER BY a.attnum)::text
 FROM pg_attribute a WHERE a.attrelid='public.convergence_lease_jobs'::regclass
   AND a.attnum>0 AND NOT a.attisdropped;
COMMIT;
