select
    date_day,
    year(date_day) as year,
    month(date_day) as month,
    date_format(date_day, 'MMMM') as month_name,
    day(date_day) as day_of_month,
    date_format(date_day, 'EEEE') as day_name,
    dayofweek(date_day) in (1, 7) as is_weekend
from (
    select explode(
        sequence(to_date('2026-01-01'), to_date('2027-12-31'), interval 1 day)
    ) as date_day
)