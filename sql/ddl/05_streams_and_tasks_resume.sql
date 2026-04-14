use database {{SNOWFLAKE_DATABASE}};

alter task clean.task_merge_job_postings resume;
alter task clean.task_refresh_skill_marts resume;
