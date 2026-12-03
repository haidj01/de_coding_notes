-- Problem. A new session starts when a user is inactive for more than 30 minutes.
-- Return user_id, session_id, session_start, session_end, event_count.

-- CREATE TABLE event (user_id TEXT, event_time TIMESTAMP, page TEXT);

-- INSERT INTO event VALUES
-- ('A','2026-10-15 10:00','home'),('A','2026-10-15 10:10','cart'),
-- ('A','2026-10-15 10:50','home'),('A','2026-10-15 10:55','pay'),
-- ('B','2026-10-15 09:00','home');

with previous_event_time_data as(
select user_id, event_time, page, lag(event_time) over (partition by user_id order by event_time) as previous_event_time
from event
), new_session_count as(
select user_id, event_time,
case when previous_event_time is null or event_time - previous_event_time > interval '30 minute' then 1 else 0 end as is_new_session
from  previous_event_time_data
), session_id_information as(
select user_id, event_time, sum(is_new_session) over (partition by user_id order by event_time rows between unbounded preceding and current row) as session_id
from new_session_count
)
select user_id, session_id,
min(event_time) as session_start,
max(event_time) as session_end,
count(*) as event_count
from session_id_information
group by 1,2
order by 1,2