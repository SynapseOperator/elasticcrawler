\getenv reader_secret EC_OBSERVER_PASSWORD
BEGIN;
SELECT 'CREATE ROLE ec_observer LOGIN' WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname='ec_observer'
) \gexec
ALTER ROLE ec_observer WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'reader_secret';
ALTER ROLE ec_observer SET default_transaction_read_only=on;
GRANT USAGE ON SCHEMA ec TO ec_observer;
GRANT SELECT(run_id,status,started_at,finished_at,config,code_revision) ON ec.runs TO ec_observer;
GRANT SELECT(run_id,created_at,published_at) ON ec.outbox TO ec_observer;
GRANT SELECT(run_id,error) ON ec.failures TO ec_observer;
GRANT SELECT(run_id,parse_seconds,fetch_seconds) ON ec.pages TO ec_observer;
GRANT SELECT(run_id) ON ec.edges TO ec_observer;
COMMIT;
