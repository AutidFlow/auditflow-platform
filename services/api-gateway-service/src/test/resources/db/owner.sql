-- The service's login in production owns the tables and is not a superuser
-- (Aurora's master user). A superuser passes every row-level policy, so
-- tests that ran as one could not notice a policy that does not work.
CREATE ROLE service LOGIN CREATEROLE CREATEDB PASSWORD 'service';
ALTER DATABASE auditflow OWNER TO service;
