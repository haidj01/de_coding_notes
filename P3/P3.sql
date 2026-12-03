--Problem. For each store and day,
--return the cumulative revenue to date and the 3-day moving average
--(current day + 2 previous calendar days).

--CREATE TABLE daily_sales (store TEXT, sale_date DATE, revenue INT);
--INSERT INTO daily_sales VALUES
--('A','2026-10-01',10),('A','2026-10-02',20),('A','2026-10-03',30),
--('A','2026-10-05',40),
--('B','2026-10-01',5),('B','2026-10-02',15);

SELECT store, sale_date, revenue,
SUM(revenue) OVER(PARTITION BY store ORDER BY sale_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) as cumultive_revenue,
AVG(revenue) OVER(PARTITION BY store ORDER BY sale_date RANGE BETWEEN INTERVAL '2 days' PRECEDING AND CURRENT ROW) as ma_3d
FROM daily_sales