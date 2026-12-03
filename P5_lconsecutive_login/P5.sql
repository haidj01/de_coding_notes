P5. Consecutive Login Streaks (Gaps & Islands)
--Problem. Find every streak where a user logged in on 3 or more consecutive days.
--A user may log in multiple times per day. Return user_id, streak_start, streak_end, streak_days.

--Setup

-- CREATE TABLE logins (user_id INT, login_date DATE);
-- INSERT INTO logins VALUES
-- (1,'2026-10-01'),(1,'2026-10-02'),(1,'2026-10-02'),(1,'2026-10-03'),
-- (1,'2026-10-05'),
-- (2,'2026-10-01'),(2,'2026-10-03');
-- Expected: 1, 2026-10-01, 2026-10-03, 3

with distinct_logins as (
	select distinct user_id, login_date from logins
), date_grp as(
	select user_id, login_date,  login_date  - row_number() over (partition by user_id order by login_date)* interval '1 day' as day_group
	from distinct_logins
 )
 select user_id,
 min(login_date) as streak_start ,
 max(login_date) as streak_end ,
 count(1) as streak_days
 from date_grp
 group by user_id, day_group
 having count(1) >=3

