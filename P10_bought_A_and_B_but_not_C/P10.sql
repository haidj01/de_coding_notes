--CREATE TABLE purchases (user_id INT, product TEXT);
--INSERT INTO purchases VALUES
--(1,'A'),(1,'B'),(1,'B'),
--(2,'A'),(2,'B'),(2,'C'),
--(3,'A'),(3,'A'),(4,'B');

-- Problem.
-- Return users who purchased both product A and product B, but never product C.

select user_id from purchases s
group by user_id
having sum(case when product='A'  then 1 else 0 end) > 0
 and  sum(case when product='B' then 1 else 0 end) > 0
 and sum(case when product='C' then 1 else 0 end ) = 0