-- Optional security model (example). Adjust role names to your account standards.

use role securityadmin;

create role if not exists ingest_role;
create role if not exists transform_role;
create role if not exists analyst_role;

grant usage on warehouse compute_wh to role ingest_role;
grant usage on warehouse compute_wh to role transform_role;
grant usage on warehouse compute_wh to role analyst_role;

grant usage on database job_market to role ingest_role;
grant usage on database job_market to role transform_role;
grant usage on database job_market to role analyst_role;

grant usage on schema job_market.raw to role ingest_role;
grant usage on schema job_market.clean to role transform_role;
grant usage on schema job_market.analytics to role analyst_role;
grant usage on schema job_market.staging to role transform_role;
grant usage on schema job_market.reference to role transform_role;
grant usage on schema job_market.history to role transform_role;

grant insert, select on all tables in schema job_market.raw to role ingest_role;
grant select, insert, update, delete on all tables in schema job_market.clean to role transform_role;
grant select on all tables in schema job_market.analytics to role analyst_role;
