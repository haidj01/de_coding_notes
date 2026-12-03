--  P2. Nth Highest with Ties
--  Problem. For each department, return the 2nd highest distinct salary.
--  Departments without a 2nd distinct salary must still appear, with NULL.

--  Setup

--  CREATE TABLE employees (emp_id INT, dept TEXT, salary INT);

--  INSERT INTO employees VALUES
--  (1,'Eng',200),(2,'Eng',200),(3,'Eng',150),(4,'Eng',100),
--  (5,'Ops',90),(6,'Ops',90),
--  (7,'HR',80),(8,'HR',70);

with ranking as(
	select dept, salary, dense_rank() over( partition by dept order by salary desc ) as dense_rnk
	from employees
), d as(
	select distinct dept from employees
)
select d.dept, r.salary as second_highest from
d left outer join(select distinct dept, salary from ranking where dense_rnk = 2 ) r on  d.dept = r.dept