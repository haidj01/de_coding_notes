--CREATE TABLE sales (product_id INT, category TEXT, amount NUMERIC);

--INSERT INTO sales VALUES
--(1,'Shoes',100),(1,'Shoes',50),(2,'Shoes',150),(3,'Shoes',80),
--(4,'Bags',200),(5,'Bags',120),(6,'Bags',120),(7,'Bags',30);

-- Problem.
-- For each category, return the top 2 products by total revenue.
-- If products tie, return all of them.

 with  revenue as(
	select product_id, category, sum(amount) as revenue
	from sales
	group by product_id , category
)
, best_sales_item as(
	select product_id, category, revenue, dense_rank() over(partition by category order by revenue  desc) as rnk
	from revenue
)
select product_id, category, revenue, rnk
from  best_sales_item
where rnk <=2