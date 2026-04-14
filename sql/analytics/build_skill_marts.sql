use database {{SNOWFLAKE_DATABASE}};

call analytics.sp_refresh_skill_marts();
