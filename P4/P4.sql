-- Problem. From the orders table,
-- compute monthly revenue and the MoM growth rate (%),
-- rounded to 1 decimal.

-- Setup

--CREATE TABLE orders (order_id INT, order_ts TIMESTAMP, amount NUMERIC);

--INSERT INTO orders VALUES
--(1,'2026-07-03 10:00',100),(2,'2026-07-20 12:00',100),
--(3,'2026-08-05 09:00',300),
--(4,'2026-09-11 15:00',150),(5,'2026-09-30 23:59',0);
--Expected: 07 → 200, NULL / 08 → 300, 50.0 / 09 → 150, -50.0

with monthly_revenue as(
	select date_trunc('month',order_ts) as sales_month , sum(amount) as monthly_revenue
	from orders
	group by 1
), previous_month_revenue as (
select sales_month, monthly_revenue,
lag(monthly_revenue) over( order by sales_month) as previous_month_revenue
from monthly_revenue )
select to_char(sales_month,'yyyy-MM') as sales_month,
monthly_revenue,
round(((monthly_revenue - previous_month_revenue) * 100.0 ) / NULLIF(previous_month_revenue,0),1) as MoM_pct
 from previous_month_revenue
 order by sales_month