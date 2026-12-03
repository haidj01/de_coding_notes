with distinct_record as (
    select distinct user_id, login_date from logins
), grouping as(
    select user_id, login_date,
    login_date - row_number() over (partition by user_id order by login_date ) * INTERVAL '1 day' as grp_key
    from distinct_record
)
select user_id, min(login_date) as streak_start
       max(login_date) as streak_end
       count(*) as streak_days
       from grouping
       group by user_id, grp_key
       having count(*) >=3
