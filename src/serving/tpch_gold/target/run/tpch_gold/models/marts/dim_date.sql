
  
    

    create table if not exists "iceberg"."gold"."dim_date"
      
      WITH (format = 'PARQUET',
  format_version = 2,
  compression_codec = 'ZSTD')
    as (
      with calendar as (
    select full_date
    from unnest(sequence(
        date '1992-01-01',
        date '2000-12-31',
        interval '1' day
    )) as t(full_date)
)
select
    cast(year(full_date) * 10000 + month(full_date) * 100 + day(full_date) as integer) as date_key,
    full_date,
    cast(date_format(cast(full_date as timestamp), '%W') as varchar) as day_name,
    cast(day(full_date) as integer) as day_of_month,
    cast(month(full_date) as integer) as month,
    cast(date_format(cast(full_date as timestamp), '%M') as varchar) as month_name,
    cast(quarter(full_date) as integer) as quarter,
    cast(year(full_date) as integer) as year,
    cast(day_of_week(full_date) as integer) as day_of_week,
    cast(week_of_year(full_date) as integer) as week_of_year,
    cast(year_of_week(full_date) as integer) as year_of_week,
    cast(day_of_year(full_date) as integer) as day_of_year
from calendar
    );

  