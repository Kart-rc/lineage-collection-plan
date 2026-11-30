-- Run once in the twin as the postgres superuser: a login for the dbt job, read-only on accounting (D27),
-- that may write only to its own schemas. It gets no CREATE on the database.
-- docker exec -i astronomy-db psql -U postgres -d astronomy_db -v pw="'<password>'" < setup.sql
CREATE ROLE analytics_dbt LOGIN PASSWORD :pw;
GRANT USAGE ON SCHEMA accounting TO analytics_dbt;
GRANT SELECT ON ALL TABLES IN SCHEMA accounting TO analytics_dbt;
-- The schemas dbt writes to, created here and owned by the job: the target schema from profiles.example.yml
-- and the +schema values in dbt_project.yml (staging, marts), which dbt's default naming turns into
-- analytics_staging and analytics_marts. dbt creates only schemas that do not exist yet, so it needs no
-- database-wide CREATE.
CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION analytics_dbt;
CREATE SCHEMA IF NOT EXISTS analytics_staging AUTHORIZATION analytics_dbt;
CREATE SCHEMA IF NOT EXISTS analytics_marts AUTHORIZATION analytics_dbt;
