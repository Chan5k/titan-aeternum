SELECT 'written-by:' || pg_backend_pid();

CREATE TABLE convergence_lease_jobs (
 id BIGINT PRIMARY KEY,state TEXT NOT NULL,owner TEXT NOT NULL,
 epoch BIGINT NOT NULL,fence TEXT NOT NULL,heartbeat_us BIGINT NOT NULL,fixture_tag UUID NOT NULL
);
CREATE FUNCTION pg_temp.current_job(target bigint) RETURNS jsonb
LANGUAGE sql VOLATILE AS $fn$
 SELECT COALESCE(jsonb_agg(jsonb_build_array(id,state,owner,epoch,fence,heartbeat_us,fixture_tag) ORDER BY id),'[]')
 FROM convergence_lease_jobs WHERE id=target;
$fn$;
CREATE FUNCTION pg_temp.heartbeat_observation(
 label text, target bigint, expected_owner text,
 expected_epoch bigint, expected_fence text, at_us bigint, cutoff_us bigint
) RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE old_row jsonb;
DECLARE new_row jsonb;
DECLARE n integer;
DECLARE outcome text;
BEGIN
 old_row := pg_temp.current_job(target);
 UPDATE convergence_lease_jobs AS job
 SET heartbeat_us=at_us
 WHERE job.id=target AND job.state='running' AND job.owner=expected_owner
   AND job.epoch=expected_epoch AND job.fence=expected_fence
   AND job.heartbeat_us <= at_us AND job.heartbeat_us >= cutoff_us;
 GET DIAGNOSTICS n = ROW_COUNT;
 outcome := CASE WHEN n=1 THEN 'applied' WHEN n=0 THEN 'stale' ELSE 'unexpected' END;
 new_row := pg_temp.current_job(target);
 RETURN jsonb_build_object('label',label,'before',old_row,'after',new_row,
   'affected',n,'status',outcome,'as_of_us',at_us,'cutoff_us',cutoff_us,
   'mutation_dispatched',true,'diagnostic',NULL);
END;
$fn$;
INSERT INTO convergence_lease_jobs VALUES
(CAST('1' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('2' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('3' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('4' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('5' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('6' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('7' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('8' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('9' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('10' AS bigint),'queued','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('11' AS bigint),'failed','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('13' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('-9223372036854775808' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('14' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('-9223372036854775808' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('15' AS bigint),'running','fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('9223372036824775807' AS bigint),UUID '00000000-0000-4000-8000-000000000022'),
(CAST('99' AS bigint),'running','fixture-sentinel',CAST('0' AS bigint),'fixture-sentinel',CAST('1760000000123566' AS bigint),UUID '00000000-0000-4000-8000-000000000022');

SELECT jsonb_agg(jsonb_build_array(id,state,owner,epoch,fence,heartbeat_us,fixture_tag) ORDER BY id)::text
  FROM convergence_lease_jobs;

SELECT pg_temp.heartbeat_observation('valid_known_id',CAST('1' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000873457' AS bigint),CAST('1759999970873457' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('same_timestamp_is_accepted',CAST('2' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123456' AS bigint),CAST('1759999970123456' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('ttl_minus_one_microsecond',CAST('3' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000030123455' AS bigint),CAST('1760000000123455' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('ttl_equality_is_accepted',CAST('4' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000030123456' AS bigint),CAST('1760000000123456' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('ttl_plus_one_microsecond',CAST('5' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000030123457' AS bigint),CAST('1760000000123457' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('earlier_than_current_heartbeat',CAST('6' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123455' AS bigint),CAST('1759999970123455' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('wrong_owner',CAST('7' AS bigint),'fixture-other-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123457' AS bigint),CAST('1759999970123457' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('wrong_epoch',CAST('8' AS bigint),'fixture-holder',CAST('8' AS bigint),'fixture-fence',CAST('1760000000123457' AS bigint),CAST('1759999970123457' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('wrong_fence',CAST('9' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-other-fence',CAST('1760000000123457' AS bigint),CAST('1759999970123457' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('queued_not_running',CAST('10' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123457' AS bigint),CAST('1759999970123457' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('terminal_not_running',CAST('11' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123457' AS bigint),CAST('1759999970123457' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('unknown_known_id',CAST('12' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('1760000000123457' AS bigint),CAST('1759999970123457' AS bigint))::text;
SELECT jsonb_build_object('label','arithmetic_underflow','before',pg_temp.current_job(CAST('13' AS bigint)),'after',pg_temp.current_job(CAST('13' AS bigint)),'affected',NULL,'status','arithmetic_refused','as_of_us',CAST('-9223372036854775801' AS bigint),'cutoff_us',NULL,'mutation_dispatched',false,'diagnostic','checked signed int64 cutoff underflow')::text;
SELECT pg_temp.heartbeat_observation('lowest_representable_cutoff',CAST('14' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('-9223372036824775808' AS bigint),CAST('-9223372036854775808' AS bigint))::text;
SELECT pg_temp.heartbeat_observation('highest_representable_as_of',CAST('15' AS bigint),'fixture-holder',CAST('7' AS bigint),'fixture-fence',CAST('9223372036854775807' AS bigint),CAST('9223372036824775807' AS bigint))::text;
