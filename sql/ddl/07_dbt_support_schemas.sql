use database {{SNOWFLAKE_DATABASE}};

create schema if not exists staging;
create schema if not exists reference;
create schema if not exists history;
