# DE Coding Interview Workbook — SQL & PySpark

₩Oct 15, 2026 · @Dongjin

## How to use

18문제, 면접 빈출 패턴별로 구성. 각 문제 = **Problem → Setup (PostgreSQL DDL + 샘플) → Hint → SQL 답 → PySpark 답 → 설명 → 함정 / Follow-up**. 답을 보기 전에 Hint까지만 보고 직접 풀어보세요.

PySpark 답은 모두 아래 import를 전제로 함:

```python
from pyspark.sql import functions as F, Window as W
```

| # | Pattern | 핵심 도구 | 난이도 |
| --- | --- | --- | --- |
| P1 | Top-N per group | ROW\_NUMBER | Easy |
| P2 | Nth highest (ties) | DENSE\_RANK | Easy |
| P3 | Running total / moving avg | Window frame | Easy |
| P4 | MoM growth | LAG | Easy |
| P5 | Consecutive streaks | Gaps & islands | Medium |
| P6 | Sessionization | LAG + 누적 SUM | Medium |
| P7 | CDC latest state | ROW\_NUMBER + MERGE | Medium |
| P8 | SCD Type 2 | LEAD | Medium |
| P9 | No orders | Anti-join | Easy |
| P10 | Bought A and B | HAVING / 조건 집계 | Easy |
| P11 | Pivot | CASE / pivot() | Easy |
| P12 | Funnel | 조건 집계 | Medium |
| P13 | Cohort retention | DATE\_TRUNC + 집계 | Hard |
| P14 | Fill missing dates | Date spine | Medium |
| P15 | Merge intervals | Running MAX | Hard |
| P16 | Median / percentile | PERCENTILE\_CONT | Medium |
| P17 | Nested JSON | explode | Medium |
| P18 | Skewed join | Salting / broadcast | Hard |

## P1. Top-N per Group

**Problem.** For each category, return the top 2 products by total revenue. If products tie, return all of them.

**Setup**

```sql
CREATE TABLE sales (product_id INT, category TEXT, amount NUMERIC);
INSERT INTO sales VALUES
(1,'Shoes',100),(1,'Shoes',50),(2,'Shoes',150),(3,'Shoes',80),
(4,'Bags',200),(5,'Bags',120),(6,'Bags',120),(7,'Bags',30);
```

Expected: Shoes → 1, 2 (150 동점) / Bags → 4, 5, 6

**Hint.** 먼저 product별 SUM, 그 다음 category 안에서 순위. 동점 포함 = `RANK` 또는 `DENSE_RANK`.

**SQL**

```sql
WITH rev AS (
    SELECT category, product_id, SUM(amount) AS revenue
    FROM sales
    GROUP BY category, product_id
),
ranked AS (
    SELECT *, RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS rnk
    FROM rev
)
SELECT category, product_id, revenue
FROM ranked
WHERE rnk <= 2;
```

**PySpark**

```python
rev = df.groupBy("category", "product_id").agg(F.sum("amount").alias("revenue"))
w = W.partitionBy("category").orderBy(F.desc("revenue"))
res = rev.withColumn("rnk", F.rank().over(w)).filter("rnk <= 2")
```

**설명.** 집계 → 윈도우 순위 → 필터. 윈도우 함수는 WHERE에 직접 못 쓰니 CTE로 감쌈.

| 함수 | 값 예시 (150,150,120) | 용도 |
| --- | --- | --- |
| ROW\_NUMBER | 1, 2, 3 | 정확히 N개 |
| RANK | 1, 1, 3 | 동점 포함, 순위 건너뜀 |
| DENSE\_RANK | 1, 1, 2 | 동점 포함, 순위 연속 |

**함정 / Follow-up**

- 면접관에게 먼저 "동점이면 어떻게?" 질문할 것 — 이것만으로 가산점
- Follow-up: 데이터가 수십억 행이면? → Spark에서 윈도우는 파티션 단위 셔플. category 수가 적으면 skew 위험 (P18)

## P2. Nth Highest with Ties

**Problem.** For each department, return the 2nd highest *distinct* salary. Departments without a 2nd distinct salary must still appear, with NULL.

**Setup**

```sql
CREATE TABLE employees (emp_id INT, dept TEXT, salary INT);
INSERT INTO employees VALUES
(1,'Eng',200),(2,'Eng',200),(3,'Eng',150),(4,'Eng',100),
(5,'Ops',90),(6,'Ops',90),
(7,'HR',80),(8,'HR',70);
```

Expected: Eng → 150, HR → 70, Ops → NULL

**Hint.** `DENSE_RANK`로 distinct 순위. NULL 행을 살리려면 부서 목록에 LEFT JOIN.

**SQL**

```sql
WITH ranked AS (
    SELECT dept, salary,
           DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS dr
    FROM employees
)
SELECT d.dept, MAX(r.salary) AS second_salary
FROM (SELECT DISTINCT dept FROM employees) d
LEFT JOIN ranked r ON r.dept = d.dept AND r.dr = 2
GROUP BY d.dept;
```

**PySpark**

```python
w = W.partitionBy("dept").orderBy(F.desc("salary"))
second = (df.withColumn("dr", F.dense_rank().over(w))
            .filter("dr = 2")
            .groupBy("dept").agg(F.max("salary").alias("second_salary")))
res = df.select("dept").distinct().join(second, "dept", "left")
```

**설명.** `ROW_NUMBER`를 쓰면 Eng의 2위가 200(중복)이 됨 → distinct 순위는 `DENSE_RANK`. 조건을 `WHERE`가 아니라 `ON`에 넣어야 LEFT JOIN이 NULL 행을 유지.

**함정 / Follow-up**

- `WHERE r.dr = 2`로 쓰면 LEFT JOIN이 INNER JOIN처럼 동작 → Ops 사라짐
- 대안: `SELECT MAX(salary) WHERE salary < (SELECT MAX(salary) ...)` — N이 커지면 확장 불가
- `MAX()`로 감싼 이유: 2위가 여러 행이어도 한 행으로

## P3. Running Total & Moving Average

**Problem.** For each store and day, return the cumulative revenue to date and the 3-day moving average (current day + 2 previous calendar days).

**Setup**

```sql
CREATE TABLE daily_sales (store TEXT, sale_date DATE, revenue INT);
INSERT INTO daily_sales VALUES
('A','2026-10-01',10),('A','2026-10-02',20),('A','2026-10-03',30),
('A','2026-10-05',40),
('B','2026-10-01',5),('B','2026-10-02',15);
```

Expected (A, 10-05): running\_total = 100, ma\_3d = 35 (10-03, 10-05만 창 안에 있음 → (30+40)/2)

**Hint.** 누적 = `SUM() OVER (ORDER BY ...)`. "달력 기준 3일" → `ROWS`가 아니라 `RANGE` + interval.

**SQL**

```sql
SELECT store, sale_date, revenue,
       SUM(revenue) OVER (PARTITION BY store ORDER BY sale_date
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
       AVG(revenue) OVER (PARTITION BY store ORDER BY sale_date
                          RANGE BETWEEN INTERVAL '2 days' PRECEDING AND CURRENT ROW) AS ma_3d
FROM daily_sales
ORDER BY store, sale_date;
```

**PySpark**

```python
w_cum = W.partitionBy("store").orderBy("sale_date") \
         .rowsBetween(W.unboundedPreceding, W.currentRow)
# RANGE는 숫자 정렬키 필요 → 날짜를 epoch day로 변환
day = F.datediff("sale_date", F.lit("1970-01-01"))
w_ma = W.partitionBy("store").orderBy(day).rangeBetween(-2, 0)

res = (df.withColumn("running_total", F.sum("revenue").over(w_cum))
         .withColumn("ma_3d", F.avg("revenue").over(w_ma)))
```

**설명.** `ROWS` = 물리적 행 개수, `RANGE` = 정렬키 값의 범위. 날짜가 빠진 데이터에서 `ROWS BETWEEN 2 PRECEDING`은 10-05의 창에 10-02까지 포함시켜 틀린 값(30) 반환.

**함정 / Follow-up**

- `ORDER BY`만 있고 frame 생략 시 기본값은 `RANGE UNBOUNDED PRECEDING` → 같은 날짜 중복 행이 한꺼번에 더해짐
- Follow-up: 빠진 날짜를 0으로 채운 이동평균? → P14 date spine 후 `ROWS`

## P4. Month-over-Month Growth

**Problem.** From the orders table, compute monthly revenue and the MoM growth rate (%), rounded to 1 decimal.

**Setup**

```sql
CREATE TABLE orders (order_id INT, order_ts TIMESTAMP, amount NUMERIC);
INSERT INTO orders VALUES
(1,'2026-07-03 10:00',100),(2,'2026-07-20 12:00',100),
(3,'2026-08-05 09:00',300),
(4,'2026-09-11 15:00',150),(5,'2026-09-30 23:59',0);
```

Expected: 07 → 200, NULL / 08 → 300, 50.0 / 09 → 150, -50.0

**Hint.** `DATE_TRUNC('month', ...)`로 월 버킷 → `LAG`로 전월 값.

**SQL**

```sql
WITH monthly AS (
    SELECT DATE_TRUNC('month', order_ts)::date AS month,
           SUM(amount) AS revenue
    FROM orders
    GROUP BY 1
)
SELECT month, revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY month))
             / NULLIF(LAG(revenue) OVER (ORDER BY month), 0), 1) AS mom_pct
FROM monthly
ORDER BY month;
```

**PySpark**

```python
monthly = (df.groupBy(F.trunc("order_ts", "month").alias("month"))
             .agg(F.sum("amount").alias("revenue")))
w = W.orderBy("month")
prev = F.lag("revenue").over(w)
res = monthly.withColumn(
    "mom_pct",
    F.round(F.when(prev != 0, (F.col("revenue") - prev) * 100 / prev), 1))
```

**설명.** 집계 후 `LAG`. 분모 0 방지에 `NULLIF` (Spark는 `when`). `100.0`으로 곱해 정수 나눗셈 방지.

**함정 / Follow-up**

- 매출 없는 달은 행 자체가 없음 → LAG가 2달 전과 비교. 정확히 하려면 월 spine (P14)
- Spark `W.orderBy()`만 쓰고 partition 없으면 전체가 1개 파티션으로 모임 → 월 단위 집계 후라 작아서 OK지만 면접에서 언급할 것
- YoY: `LAG(revenue, 12)`

## P5. Consecutive Login Streaks (Gaps & Islands)

**Problem.** Find every streak where a user logged in on 3 or more consecutive days. A user may log in multiple times per day. Return `user_id, streak_start, streak_end, streak_days`.

**Setup**

```sql
CREATE TABLE logins (user_id INT, login_date DATE);
INSERT INTO logins VALUES
(1,'2026-10-01'),(1,'2026-10-02'),(1,'2026-10-02'),(1,'2026-10-03'),
(1,'2026-10-05'),
(2,'2026-10-01'),(2,'2026-10-03');
```

Expected: `1, 2026-10-01, 2026-10-03, 3`

**Hint.** 중복 제거 후 `날짜 - ROW_NUMBER()`. 연속 날짜는 같은 값이 나옴.

| login\_date | rn | date − rn |
| --- | --- | --- |
| 10-01 | 1 | 09-30 |
| 10-02 | 2 | 09-30 |
| 10-03 | 3 | 09-30 |
| 10-05 | 4 | 10-01 ← 끊김 |

**SQL**

```sql
WITH dedup AS (
    SELECT DISTINCT user_id, login_date FROM logins
),
grp AS (
    SELECT user_id, login_date,
           login_date - ROW_NUMBER() OVER (
               PARTITION BY user_id ORDER BY login_date)::int AS grp_key
    FROM dedup
)
SELECT user_id,
       MIN(login_date) AS streak_start,
       MAX(login_date) AS streak_end,
       COUNT(*)        AS streak_days
FROM grp
GROUP BY user_id, grp_key
HAVING COUNT(*) >= 3;
```

**PySpark**

```python
w = W.partitionBy("user_id").orderBy("login_date")
res = (df.select("user_id", "login_date").distinct()
         .withColumn("rn", F.row_number().over(w))
         .withColumn("grp_key", F.date_sub("login_date", F.col("rn")))  # Spark 3.3+
         .groupBy("user_id", "grp_key")
         .agg(F.min("login_date").alias("streak_start"),
              F.max("login_date").alias("streak_end"),
              F.count("*").alias("streak_days"))
         .filter("streak_days >= 3"))
```

**설명.** 날짜가 1씩 늘 때 순번도 1씩 늘어 차이가 일정 → 그 값이 "섬(island)" ID. PostgreSQL은 `date - int` = date.

**함정 / Follow-up**

- `DISTINCT` 없이 하면 같은 날 중복이 순번을 밀어 연속이 깨짐
- `ORDER BY ... DESC`면 `date + rn`이어야 함
- Follow-up: 가장 긴 streak만? → 결과에 `ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY streak_days DESC)`

## P6. Sessionization

**Problem.** A new session starts when a user is inactive for more than 30 minutes. Return `user_id, session_id, session_start, session_end, event_count`.

**Setup**

```sql
CREATE TABLE event (user_id TEXT, event_time TIMESTAMP, page TEXT);
INSERT INTO event VALUES
('A','2026-10-15 10:00','home'),('A','2026-10-15 10:10','cart'),
('A','2026-10-15 10:50','home'),('A','2026-10-15 10:55','pay'),
('B','2026-10-15 09:00','home');
```

Expected: A → 2 sessions (10:00–10:10, 10:50–10:55), B → 1

**Hint.** ① `LAG`로 간격 ② 30분 초과 or 첫 이벤트면 `is_new = 1` ③ `is_new`의 누적 SUM = session\_id

**SQL**

```sql
WITH gap AS (
    SELECT user_id, event_time,
           event_time - LAG(event_time) OVER (
               PARTITION BY user_id ORDER BY event_time) AS gap
    FROM event
),
flag AS (
    SELECT *, CASE WHEN gap IS NULL OR gap > INTERVAL '30 minutes'
                   THEN 1 ELSE 0 END AS is_new
    FROM gap
),
sess AS (
    SELECT *, SUM(is_new) OVER (
               PARTITION BY user_id ORDER BY event_time) AS session_id
    FROM flag
)
SELECT user_id, session_id,
       MIN(event_time) AS session_start,
       MAX(event_time) AS session_end,
       COUNT(*)        AS event_count
FROM sess
GROUP BY user_id, session_id
ORDER BY user_id, session_id;
```

**PySpark**

```python
w = W.partitionBy("user_id").orderBy("event_time")
gap_sec = F.col("event_time").cast("long") - F.lag("event_time").over(w).cast("long")
res = (df.withColumn("is_new", F.when(gap_sec.isNull() | (gap_sec > 1800), 1).otherwise(0))
         .withColumn("session_id", F.sum("is_new").over(w))
         .groupBy("user_id", "session_id")
         .agg(F.min("event_time").alias("session_start"),
              F.max("event_time").alias("session_end"),
              F.count("*").alias("event_count")))
```

**설명.** "새 그룹 시작 플래그 → 누적 합 = 그룹 ID"는 P5와 함께 가장 중요한 범용 패턴. Spark에서는 timestamp를 `long`(초)으로 캐스팅해 간격 계산.

**함정 / Follow-up**

- 집계 `SUM(is_new)`가 아닌 윈도우 `SUM() OVER` — 빠뜨리면 전체 세션 수 하나만 나옴
- 같은 timestamp 이벤트가 있으면 ORDER BY에 tie-breaker (event\_id)
- Follow-up: 스트리밍에서는? → Spark Structured Streaming `session_window("event_time", "30 minutes")` + watermark

## P7. CDC Latest State & MERGE

**Problem.** Given a CDC log, (a) return each customer's current state, excluding customers whose latest event is a delete; (b) apply the log to a target table with MERGE.

**Setup**

```sql
CREATE TABLE customer_cdc (
    customer_id INT, name TEXT, email TEXT,
    op CHAR(1) CHECK (op IN ('I','U','D')), updated_at TIMESTAMP);
INSERT INTO customer_cdc VALUES
(1,'Kim','kim@a.com','I','2026-10-15 10:00'),(1,'Kim J','kimj@a.com','U','2026-10-15 11:00'),
(2,'Lee','lee@a.com','I','2026-10-15 10:00'),(2,'Lee','lee@a.com','D','2026-10-15 12:00'),
(3,'Park','park@a.com','I','2026-10-15 09:00'),
(4,'Choi','choi@a.com','I','2026-10-15 08:00'),(4,'Choi','choi@a.com','D','2026-10-15 09:00'),
(4,'Choi 2','choi2@a.com','I','2026-10-15 10:00'),
(5,'Jung','jung@a.com','I','2026-10-15 10:00'),(5,'Jung','jung@a.com','I','2026-10-15 10:00'),
(6,'Han 3','han3@a.com','U','2026-10-15 13:00'),(6,'Han','han@a.com','I','2026-10-15 09:00'),
(6,'Han 2','han2@a.com','U','2026-10-15 11:00');

CREATE TABLE customer (customer_id INT PRIMARY KEY, name TEXT, email TEXT, updated_at TIMESTAMP);
```

Expected (a): 1 Kim J, 3 Park, 4 Choi 2, 5 Jung, 6 Han 3

**Hint.** `ROW_NUMBER() ... ORDER BY updated_at DESC`로 최신 1건 → 그 **후에** D 필터.

**SQL (a) — 최신 상태**

```sql
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
               PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
    FROM customer_cdc
)
SELECT customer_id, name, email, updated_at
FROM ranked
WHERE rn = 1 AND op <> 'D';
```

**SQL (b) — MERGE (PostgreSQL 15+)**

```sql
MERGE INTO customer t
USING (
    SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (
                   PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
        FROM customer_cdc) x
    WHERE rn = 1                         -- D 필터 하지 않음
) s ON t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE
     SET name = s.name, email = s.email, updated_at = s.updated_at
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
     VALUES (s.customer_id, s.name, s.email, s.updated_at);
```

PostgreSQL 14 이하: `DELETE ... USING s WHERE s.op='D'` + `INSERT ... ON CONFLICT (customer_id) DO UPDATE`를 한 트랜잭션으로.

**PySpark (Delta Lake)**

```python
from delta.tables import DeltaTable

w = W.partitionBy("customer_id").orderBy(F.desc("updated_at"))
src = cdc.withColumn("rn", F.row_number().over(w)).filter("rn = 1")

(DeltaTable.forName(spark, "customer").alias("t")
   .merge(src.alias("s"), "t.customer_id = s.customer_id")
   .whenMatchedDelete(condition="s.op = 'D'")
   .whenMatchedUpdate(condition="s.updated_at > t.updated_at",
                      set={"name": "s.name", "email": "s.email", "updated_at": "s.updated_at"})
   .whenNotMatchedInsert(condition="s.op <> 'D'",
                         values={"customer_id": "s.customer_id", "name": "s.name",
                                 "email": "s.email", "updated_at": "s.updated_at"})
   .execute())
```

**설명.** MERGE 소스는 key당 1행이어야 함 → 안 그러면 Delta는 *multiple source rows matched* 에러, PostgreSQL도 같은 행을 두 번 수정할 수 없다는 에러. WHEN 절은 위에서부터 첫 매칭만 적용되므로 DELETE를 먼저.

**함정 / Follow-up**

- D 필터를 rn 계산 *전에* 걸면 삭제된 고객의 이전 I/U가 부활
- 같은 `updated_at`에 값이 다른 행 → 비결정적. CDC의 LSN/offset을 tie-breaker로
- `s.updated_at > t.updated_at` 조건 → 재처리·늦게 온 이벤트가 최신값을 덮지 않음 (idempotent)
- Follow-up: 삭제 이력도 남겨야 한다면? → soft delete (`is_deleted` 플래그) 또는 SCD2 (P8)

## P8. Build an SCD Type 2 Table

**Problem.** From an address snapshot log, build an SCD Type 2 dimension: `customer_id, address, valid_from, valid_to, is_current`. Snapshots that repeat the previous address must not create a new version. The current row has `valid_to = '9999-12-31'`.

**Setup**

```sql
CREATE TABLE address_log (customer_id INT, address TEXT, snapshot_date DATE);
INSERT INTO address_log VALUES
(1,'Seoul','2026-01-01'),(1,'Seoul','2026-02-01'),(1,'Busan','2026-03-01'),
(1,'Seoul','2026-05-01'),
(2,'Jeju','2026-01-01');
```

Expected:

| customer\_id | address | valid\_from | valid\_to | is\_current |
| --- | --- | --- | --- | --- |
| 1 | Seoul | 2026-01-01 | 2026-03-01 | false |
| 1 | Busan | 2026-03-01 | 2026-05-01 | false |
| 1 | Seoul | 2026-05-01 | 9999-12-31 | true |
| 2 | Jeju | 2026-01-01 | 9999-12-31 | true |

**Hint.** ① `LAG(address)`와 다를 때만 남김 (변경점) ② 남은 행에 `LEAD(snapshot_date)` = valid\_to

**SQL**

```sql
WITH changes AS (
    SELECT *, LAG(address) OVER (
               PARTITION BY customer_id ORDER BY snapshot_date) AS prev_addr
    FROM address_log
),
versions AS (
    SELECT customer_id, address, snapshot_date AS valid_from
    FROM changes
    WHERE prev_addr IS DISTINCT FROM address
)
SELECT customer_id, address, valid_from,
       COALESCE(LEAD(valid_from) OVER (
                    PARTITION BY customer_id ORDER BY valid_from),
                DATE '9999-12-31') AS valid_to,
       LEAD(valid_from) OVER (
           PARTITION BY customer_id ORDER BY valid_from) IS NULL AS is_current
FROM versions
ORDER BY customer_id, valid_from;
```

**PySpark**

```python
w = W.partitionBy("customer_id").orderBy("snapshot_date")
versions = (df.withColumn("prev_addr", F.lag("address").over(w))
              .filter(~F.col("prev_addr").eqNullSafe(F.col("address")))
              .select("customer_id", "address", F.col("snapshot_date").alias("valid_from")))
w2 = W.partitionBy("customer_id").orderBy("valid_from")
nxt = F.lead("valid_from").over(w2)
res = versions.select("*",
    F.coalesce(nxt, F.lit("9999-12-31").cast("date")).alias("valid_to"),
    nxt.isNull().alias("is_current"))
```

**설명.** 변경점만 남기기 = LAG 비교. 버전 끝 = 다음 버전 시작 = LEAD. `IS DISTINCT FROM` (Spark `eqNullSafe`)로 첫 행의 NULL 비교 처리.

**함정 / Follow-up**

- `prev_addr <> address`로 쓰면 첫 행(NULL)이 빠짐
- Seoul→Busan→Seoul처럼 값이 돌아오는 경우 `GROUP BY address`로 풀면 틀림 (같은 Seoul이 합쳐짐)
- Follow-up: 증분으로 매일 SCD2 갱신은? → Delta MERGE: 변경된 키는 기존 current 행 close(update) + 새 행 insert. 한 MERGE에서 하려면 소스를 union해 merge key를 NULL로 둔 "insert용" 행 추가하는 트릭

## P9. Anti-Join: Customers with No Orders

**Problem.** Return customers who have never placed an order. Note that cust\_`orders.customer_id` can be NULL (guest checkout).

**Setup**

```sql
CREATE TABLE customers (customer_id INT, name TEXT);
CREATE TABLE cust_orders (order_id INT, customer_id INT);
INSERT INTO customers VALUES (1,'Kim'),(2,'Lee'),(3,'Park');
INSERT INTO cust_orders VALUES (10,1),(11,1),(12,NULL);
```

Expected: 2 Lee, 3 Park

**Hint.** `NOT IN`을 쓰면 결과가 0행이 됨. 왜일까?

**SQL**

```sql
-- 권장: NOT EXISTS
SELECT c.*
FROM customers c
WHERE NOT EXISTS (
    SELECT 1 FROM cust_orders o WHERE o.customer_id = c.customer_id);

-- 대안: LEFT JOIN ... IS NULL
SELECT c.*
FROM customers c
LEFT JOIN cust_orders o ON o.customer_id = c.customer_id
WHERE o.order_id IS NULL;
```

**PySpark**

```python
res = customers.join(orders, "customer_id", "left_anti")
```

**설명.** `NOT IN (1, NULL)` → `x <> 1 AND x <> NULL` → NULL 비교는 UNKNOWN → 모든 행 탈락. `NOT EXISTS`는 NULL 영향 없음.

**함정 / Follow-up**

- LEFT JOIN 방식에서 `WHERE o.customer_id IS NULL`보다 NOT NULL 컬럼(PK)으로 체크하는 게 안전
- Spark의 `left_anti` / `left_semi` 조인을 아는지 자주 물어봄
- Follow-up: 반대로 "주문한 적 있는 고객" (중복 없이)? → `left_semi` 또는 `EXISTS`

## P10. Bought A and B but Not C

**Problem.** Return users who purchased both product A and product B, but never product C.

**Setup**

```sql
CREATE TABLE purchases (user_id INT, product TEXT);
INSERT INTO purchases VALUES
(1,'A'),(1,'B'),(1,'B'),
(2,'A'),(2,'B'),(2,'C'),
(3,'A'),(3,'A'),
(4,'B');
```

Expected: 1

**Hint.** user별 GROUP BY 후 `HAVING`에서 조건부 집계. `COUNT(DISTINCT product) = 2`는 함정 (IN ('A','B')로 거르면 C도 산 2번 유저가 통과).

**SQL**

```sql
SELECT user_id
FROM purchases
GROUP BY user_id
HAVING SUM(CASE WHEN product = 'A' THEN 1 ELSE 0 END) > 0
   AND SUM(CASE WHEN product = 'B' THEN 1 ELSE 0 END) > 0
   AND SUM(CASE WHEN product = 'C' THEN 1 ELSE 0 END) = 0;

-- PostgreSQL 축약: BOOL_OR(product = 'A') AND BOOL_OR(product = 'B') AND NOT BOOL_OR(product = 'C')
```

**PySpark**

```python
has = lambda p: F.max(F.when(F.col("product") == p, 1).otherwise(0))
res = (df.groupBy("user_id")
         .agg(has("A").alias("a"), has("B").alias("b"), has("C").alias("c"))
         .filter("a = 1 AND b = 1 AND c = 0")
         .select("user_id"))
```

**설명.** "집합 조건" 문제는 self-join 여러 번보다 **한 번 GROUP BY + 조건부 집계**가 스캔 1회로 효율적.

**함정 / Follow-up**

- `WHERE product IN ('A','B')` 먼저 걸면 C 정보를 잃음
- 대안: `INTERSECT` / `EXCEPT` — 읽기 쉽지만 테이블을 여러 번 스캔
- Follow-up: A를 산 *후에* B를 산 유저? → 순서 조건 → `MIN(CASE WHEN product='A' THEN ts END) < MAX(CASE WHEN product='B' THEN ts END)`

## P11. Pivot (Rows → Columns)

**Problem.** Show revenue per store with one column per quarter (Q1–Q4) of 2026, plus a total column. Missing quarters show 0.

**Setup**

```sql
CREATE TABLE store_sales (store TEXT, sale_date DATE, amount INT);
INSERT INTO store_sales VALUES
('A','2026-01-10',100),('A','2026-02-10',50),('A','2026-07-01',200),
('B','2026-04-05',80),('B','2026-12-31',20);
```

Expected: A → 150, 0, 200, 0, 350 / B → 0, 80, 0, 20, 100

**Hint.** 조건부 집계 `SUM(CASE WHEN ...)`. PostgreSQL은 `FILTER (WHERE ...)` 문법도 있음.

**SQL**

```sql
SELECT store,
       COALESCE(SUM(amount) FILTER (WHERE EXTRACT(QUARTER FROM sale_date) = 1), 0) AS q1,
       COALESCE(SUM(amount) FILTER (WHERE EXTRACT(QUARTER FROM sale_date) = 2), 0) AS q2,
       COALESCE(SUM(amount) FILTER (WHERE EXTRACT(QUARTER FROM sale_date) = 3), 0) AS q3,
       COALESCE(SUM(amount) FILTER (WHERE EXTRACT(QUARTER FROM sale_date) = 4), 0) AS q4,
       SUM(amount) AS total
FROM store_sales
WHERE sale_date >= '2026-01-01' AND sale_date < '2027-01-01'
GROUP BY store
ORDER BY store;
```

**PySpark**

```python
res = (df.filter(F.year("sale_date") == 2026)
         .withColumn("q", F.concat(F.lit("q"), F.quarter("sale_date")))
         .groupBy("store")
         .pivot("q", ["q1", "q2", "q3", "q4"])
         .agg(F.sum("amount"))
         .fillna(0)
         .withColumn("total", F.col("q1") + F.col("q2") + F.col("q3") + F.col("q4")))
```

**설명.** SQL pivot = CASE/FILTER로 컬럼 하나씩 수동. Spark `pivot()`은 값 목록을 **명시**해야 distinct 계산용 추가 job을 안 돌림.

**함정 / Follow-up**

- `pivot("q")`만 쓰면 Spark가 distinct 값을 먼저 수집 → 느리고, 값이 많으면 컬럼 폭발
- 날짜 필터는 `EXTRACT(YEAR ...)`보다 범위 조건이 인덱스/파티션 pruning에 유리
- Follow-up: 반대로 unpivot? → PostgreSQL `CROSS JOIN LATERAL (VALUES ...)`, Spark `stack()` 또는 `unpivot()` (3.4+)

## P12. Funnel Conversion

**Problem.** Funnel = `view → cart → purchase`. A user counts at a step only if they did it *after* reaching the previous step. Return the user count per step and the conversion rate from the previous step.

**Setup**

```sql
CREATE TABLE funnel_events (user_id INT, event TEXT, ts TIMESTAMP);
INSERT INTO funnel_events VALUES
(1,'view','2026-10-01 10:00'),(1,'cart','2026-10-01 10:05'),(1,'purchase','2026-10-01 10:10'),
(2,'view','2026-10-01 11:00'),(2,'cart','2026-10-01 11:02'),
(3,'cart','2026-10-01 09:00'),(3,'view','2026-10-01 09:30'),
(4,'view','2026-10-01 12:00');
```

Expected: view 4 / cart 2 (50.0%) / purchase 1 (50.0%) — 3번은 view 전에 cart라 제외

**Hint.** user별 각 단계의 첫 시각을 `MIN(CASE ...)`로 한 행에 펼친 뒤, 시각 순서를 비교.

**SQL**

```sql
WITH t AS (
    SELECT user_id,
           MIN(ts) FILTER (WHERE event = 'view') AS v,
           MIN(ts) FILTER (WHERE event = 'cart') AS c,
           MIN(ts) FILTER (WHERE event = 'purchase') AS p
    FROM funnel_events
    GROUP BY user_id
),
steps AS (
    SELECT COUNT(v) AS view_users,
           COUNT(*) FILTER (WHERE c > v) AS cart_users,
           COUNT(*) FILTER (WHERE c > v AND p > c) AS purchase_users
    FROM t
)
SELECT view_users, cart_users,
       ROUND(100.0 * cart_users / NULLIF(view_users, 0), 1) AS cart_rate,
       purchase_users,
       ROUND(100.0 * purchase_users / NULLIF(cart_users, 0), 1) AS purchase_rate
FROM steps;
```

**PySpark**

```python
first = lambda e: F.min(F.when(F.col("event") == e, F.col("ts")))
t = df.groupBy("user_id").agg(first("view").alias("v"), first("cart").alias("c"),
                              first("purchase").alias("p"))
res = t.agg(
    F.count("v").alias("view_users"),
    F.sum(F.when(F.col("c") > F.col("v"), 1).otherwise(0)).alias("cart_users"),
    F.sum(F.when((F.col("c") > F.col("v")) & (F.col("p") > F.col("c")), 1).otherwise(0)).alias("purchase_users"))
```

**설명.** "이벤트 로그 → 유저당 1행(wide) → 조건 비교"가 퍼널의 정석. NULL과의 비교는 false이므로 단계를 건너뛴 유저는 자동 제외.

**함정 / Follow-up**

- `COUNT(DISTINCT user_id) GROUP BY event`만 하면 순서를 무시해 3번이 cart에 포함됨
- "첫 시각" 기준이라 view → cart → view → cart 반복 유저 처리 방식을 면접관과 합의할 것
- Follow-up: 단계 간 제한 시간 (예: 24시간 내)? → `c > v AND c <= v + INTERVAL '24 hours'`

## P13. Monthly Cohort Retention

**Problem.** A user's cohort is the month of their first activity. For each cohort, return the cohort size and the % of users active in month +1 and month +2.

**Setup**

```sql
CREATE TABLE activity (user_id INT, activity_date DATE);
INSERT INTO activity VALUES
(1,'2026-07-02'),(1,'2026-08-15'),(1,'2026-09-01'),
(2,'2026-07-20'),(2,'2026-09-10'),
(3,'2026-07-25'),
(4,'2026-08-03'),(4,'2026-08-20'),(4,'2026-09-05'),
(5,'2026-08-30');
```

Expected: 2026-07 → size 3, m1 33.3%, m2 66.7% / 2026-08 → size 2, m1 50.0%, m2 0.0%

**Hint.** ① user별 `MIN(month)` = cohort ② 활동 월과의 월 차이 (`month_offset`) ③ cohort × offset별 distinct user 수 ÷ cohort size

**SQL**

```sql
WITH act AS (
    SELECT DISTINCT user_id, DATE_TRUNC('month', activity_date)::date AS m
    FROM activity
),
coh AS (
    SELECT user_id, MIN(m) AS cohort FROM act GROUP BY user_id
),
j AS (
    SELECT c.cohort, a.user_id,
           (EXTRACT(YEAR FROM age(a.m, c.cohort)) * 12
            + EXTRACT(MONTH FROM age(a.m, c.cohort)))::int AS month_offset
    FROM act a JOIN coh c USING (user_id)
)
SELECT cohort,
       COUNT(*) FILTER (WHERE month_offset = 0) AS size,
       ROUND(100.0 * COUNT(*) FILTER (WHERE month_offset = 1)
             / COUNT(*) FILTER (WHERE month_offset = 0), 1) AS m1_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE month_offset = 2)
             / COUNT(*) FILTER (WHERE month_offset = 0), 1) AS m2_pct
FROM j
GROUP BY cohort
ORDER BY cohort;
```

**PySpark**

```python
act = df.select("user_id", F.trunc("activity_date", "month").alias("m")).distinct()
coh = act.groupBy("user_id").agg(F.min("m").alias("cohort"))
j = act.join(coh, "user_id").withColumn(
    "month_offset", F.months_between("m", "cohort").cast("int"))
res = (j.groupBy("cohort").pivot("month_offset", [0, 1, 2]).count()
        .select("cohort", F.col("0").alias("size"),
                F.round(F.coalesce(F.col("1"), F.lit(0)) * 100 / F.col("0"), 1).alias("m1_pct"),
                F.round(F.coalesce(F.col("2"), F.lit(0)) * 100 / F.col("0"), 1).alias("m2_pct")))
```

**설명.** 활동을 (user, 월)로 **먼저 dedup**해야 월 2회 활동 유저가 두 번 세지지 않음. offset 0의 인원 = cohort 크기.

**함정 / Follow-up**

- `activity_date - cohort` 일수/30으로 월 차이를 구하면 경계에서 틀림 → `age()` 또는 `months_between`
- 2번 유저: m1 없이 m2만 활동 → "classic retention" (그 달 활동) vs "rolling retention" (그 달 이후 언젠가)을 면접관과 정의
- Follow-up: 결과를 대시보드용 long format으로? → pivot 대신 `GROUP BY cohort, month_offset`

## P14. Fill Missing Dates (Date Spine)

**Problem.** Return daily revenue for every store for every day between 2026-10-01 and 2026-10-05, showing 0 on days with no sales.

**Setup**

```sql
CREATE TABLE sales_day (store TEXT, sale_date DATE, revenue INT);
INSERT INTO sales_day VALUES
('A','2026-10-01',10),('A','2026-10-04',40),
('B','2026-10-02',20);
```

Expected: 10행 (2 stores × 5 days), A의 10-02/03/05는 0

**Hint.** 날짜 목록 생성 × store 목록 `CROSS JOIN` → 실제 데이터를 `LEFT JOIN`.

**SQL**

```sql
WITH days AS (
    SELECT generate_series(DATE '2026-10-01', DATE '2026-10-05', INTERVAL '1 day')::date AS d
),
stores AS (
    SELECT DISTINCT store FROM sales_day
)
SELECT s.store, d.d AS sale_date, COALESCE(SUM(x.revenue), 0) AS revenue
FROM stores s
CROSS JOIN days d
LEFT JOIN sales_day x ON x.store = s.store AND x.sale_date = d.d
GROUP BY s.store, d.d
ORDER BY s.store, d.d;
```

**PySpark**

```python
days = spark.sql(
    "SELECT explode(sequence(DATE'2026-10-01', DATE'2026-10-05', INTERVAL 1 DAY)) AS sale_date")
stores = df.select("store").distinct()
daily = df.groupBy("store", "sale_date").agg(F.sum("revenue").alias("revenue"))
res = (stores.crossJoin(days)
             .join(daily, ["store", "sale_date"], "left")
             .fillna(0, subset=["revenue"]))
```

**설명.** "없는 것을 보여줘라" 문제는 항상 **뼈대(spine) 생성 → LEFT JOIN → COALESCE**. Spark는 `sequence()` + `explode()`.

**함정 / Follow-up**

- 데이터에서 날짜를 `DISTINCT`로 뽑으면 아무 store도 팔지 않은 날이 빠짐
- Spark에서 큰 테이블끼리 `crossJoin`은 위험 — spine은 작으니 broadcast 됨을 언급
- Follow-up: 0 대신 직전 값으로 채우기 (forward fill)? → Spark `F.last("revenue", ignorenulls=True).over(w)`. PostgreSQL은 `IGNORE NULLS` 미지원 → `COUNT(revenue) OVER (ORDER BY d)`로 그룹 키를 만든 뒤 그룹 내 `MAX(revenue)`

## P15. Merge Overlapping Intervals

**Problem.** For each room, merge overlapping or touching bookings into continuous busy blocks. Return `room, busy_start, busy_end`.

**Setup**

```sql
CREATE TABLE bookings (room TEXT, start_ts TIMESTAMP, end_ts TIMESTAMP);
INSERT INTO bookings VALUES
('R1','2026-10-15 09:00','2026-10-15 10:00'),
('R1','2026-10-15 09:30','2026-10-15 11:00'),
('R1','2026-10-15 09:45','2026-10-15 09:50'),
('R1','2026-10-15 11:00','2026-10-15 11:30'),
('R1','2026-10-15 13:00','2026-10-15 14:00'),
('R2','2026-10-15 09:00','2026-10-15 09:30');
```

Expected: R1 09:00–11:30, R1 13:00–14:00, R2 09:00–09:30

**Hint.** P6처럼 "새 그룹 플래그 → 누적 SUM". 단 이전 행의 end가 아니라 **이전 모든 행의 최대 end**와 비교 (09:45–09:50 같은 포함 구간 때문).

**SQL**

```sql
WITH prev AS (
    SELECT *, MAX(end_ts) OVER (
               PARTITION BY room ORDER BY start_ts, end_ts
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_max_end
    FROM bookings
),
flag AS (
    SELECT *, CASE WHEN prev_max_end IS NULL OR start_ts > prev_max_end
                   THEN 1 ELSE 0 END AS is_new
    FROM prev
),
grp AS (
    SELECT *, SUM(is_new) OVER (PARTITION BY room ORDER BY start_ts, end_ts) AS g
    FROM flag
)
SELECT room, MIN(start_ts) AS busy_start, MAX(end_ts) AS busy_end
FROM grp
GROUP BY room, g
ORDER BY room, busy_start;
```

**PySpark**

```python
w = W.partitionBy("room").orderBy("start_ts", "end_ts")
w_prev = w.rowsBetween(W.unboundedPreceding, -1)
res = (df.withColumn("prev_max_end", F.max("end_ts").over(w_prev))
         .withColumn("is_new", F.when(F.col("prev_max_end").isNull() |
                                      (F.col("start_ts") > F.col("prev_max_end")), 1).otherwise(0))
         .withColumn("g", F.sum("is_new").over(w))
         .groupBy("room", "g")
         .agg(F.min("start_ts").alias("busy_start"), F.max("end_ts").alias("busy_end")))
```

**설명.** `LAG(end_ts)`만 보면 09:45–09:50 다음 행이 "끊김"으로 오판될 수 있음 → running MAX가 핵심. `>`를 써서 11:00 끝/11:00 시작(touching)은 합침.

**함정 / Follow-up**

- touching을 별개로 보려면 `>=`로 — 요구사항 확인
- 같은 start에 여러 행 → ORDER BY에 end\_ts까지 넣어 결정적으로
- Follow-up: 동시에 가장 많이 겹친 수 (max concurrent)? → start = +1, end = −1 이벤트로 펼쳐 누적 SUM의 MAX

## P16. Median & Percentiles

**Problem.** For each product, return the median and the 90th percentile of order delivery time (hours).

**Setup**

```sql
CREATE TABLE deliveries (product TEXT, hours NUMERIC);
INSERT INTO deliveries VALUES
('X',10),('X',20),('X',30),('X',40),
('Y',5),('Y',7),('Y',100);
```

Expected: X → median 25, p90 37 / Y → median 7, p90 81.4

**Hint.** PostgreSQL ordered-set aggregate: `PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ...)`.

**SQL**

```sql
SELECT product,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY hours) AS median,
       PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY hours) AS p90
FROM deliveries
GROUP BY product;
```

함수 없이 (면접 단골 변형):

```sql
WITH r AS (
    SELECT product, hours,
           ROW_NUMBER() OVER (PARTITION BY product ORDER BY hours) AS rn,
           COUNT(*)     OVER (PARTITION BY product) AS cnt
    FROM deliveries
)
SELECT product, AVG(hours) AS median
FROM r
WHERE rn IN ((cnt + 1) / 2, (cnt + 2) / 2)   -- 정수 나눗셈: 홀수면 같은 값 2번
GROUP BY product;
```

**PySpark**

```python
# 정확값: F.median (3.4+), F.percentile (3.5+)
res = df.groupBy("product").agg(
    F.percentile("hours", 0.5).alias("median"),
    F.percentile("hours", 0.9).alias("p90"))

# 대용량 근사값
approx = df.groupBy("product").agg(
    F.percentile_approx("hours", [0.5, 0.9], 10000).alias("p50_p90"))
```

**설명.** `PERCENTILE_CONT` = 선형 보간 (짝수 개면 두 값 평균), `PERCENTILE_DISC` = 실제 존재하는 값. 분산 환경에서 정확한 percentile은 전체 정렬이 필요해 비쌈 → 근사 알고리즘 사용.

**함정 / Follow-up**

- `AVG`를 median 대신 쓰면 Y처럼 이상치(100)에 끌려감 → SLA 지표는 p50/p90/p99
- `percentile_approx`의 accuracy 파라미터: 클수록 정확, 메모리 증가
- Follow-up: 스트리밍에서 p99? → t-digest / KLL sketch 같은 mergeable sketch

## P17. Flatten Nested JSON Arrays

**Problem.** Each order stores its line items as a JSON array. Flatten to one row per item and compute revenue per SKU. Orders with an empty or missing items array must not break the job.

**Setup**

```sql
CREATE TABLE raw_orders (order_id INT, payload JSONB);
INSERT INTO raw_orders VALUES
(1, '{"customer":"Kim","items":[{"sku":"S1","qty":2,"price":10},{"sku":"S2","qty":1,"price":50}]}'),
(2, '{"customer":"Lee","items":[{"sku":"S1","qty":1,"price":10}]}'),
(3, '{"customer":"Park","items":[]}'),
(4, '{"customer":"Choi"}');
```

Expected: S1 → 30, S2 → 50

**Hint.** PostgreSQL `jsonb_array_elements()`를 LATERAL로, Spark는 `from_json` + 스키마 + `explode`.

**SQL**

```sql
SELECT item ->> 'sku' AS sku,
       SUM((item ->> 'qty')::int * (item ->> 'price')::numeric) AS revenue
FROM raw_orders o
CROSS JOIN LATERAL jsonb_array_elements(COALESCE(o.payload -> 'items', '[]'::jsonb)) AS item
GROUP BY 1
ORDER BY 1;
```

**PySpark**

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType

schema = StructType([
    StructField("customer", StringType()),
    StructField("items", ArrayType(StructType([
        StructField("sku", StringType()),
        StructField("qty", IntegerType()),
        StructField("price", DoubleType())])))])

res = (raw.withColumn("p", F.from_json("payload", schema))
          .select("order_id", F.explode_outer("p.items").alias("item"))
          .filter(F.col("item").isNotNull())
          .groupBy(F.col("item.sku").alias("sku"))
          .agg(F.sum(F.col("item.qty") * F.col("item.price")).alias("revenue")))
```

**설명.** `explode`는 빈 배열/NULL 행을 **버림**, `explode_outer`는 NULL로 **유지**. 매출 집계만이면 둘 다 OK지만, order 수를 같이 세야 하면 `explode_outer` 필수.

**함정 / Follow-up**

- 스키마 추론(`schema_of_json`, `spark.read.json`)은 대용량에서 전체 스캔 + 불안정 → 운영은 명시 스키마
- 깨진 JSON → `from_json`은 NULL 반환. `columnNameOfCorruptRecord`로 격리해 DLQ에 쌓는 방식 언급
- 배열 순서가 필요하면 `posexplode` / PostgreSQL `WITH ORDINALITY`
- Follow-up: 스키마가 자주 바뀐다면? → Bronze는 raw string 보존, Silver에서 파싱 (medallion), Delta `mergeSchema`

## P18. Skewed Join (Salting)

**Problem.** `events` (2B rows) joins `merchants` (50M rows, too big to broadcast) on `merchant_id`. One merchant owns 40% of events, so one task runs for hours while the rest finish in minutes. Fix it.

**Setup (PySpark로 재현)**

```python
events = (spark.range(0, 10_000_000)
            .withColumn("merchant_id",
                        F.when(F.rand() < 0.4, F.lit(1)).otherwise((F.rand() * 100_000).cast("int")))
            .withColumn("amount", F.rand() * 100))
merchants = spark.range(0, 100_000).withColumnRenamed("id", "merchant_id") \
                 .withColumn("tier", F.lit("gold"))
```

**Hint.** 먼저 진단 (Spark UI: 한 task만 느림, shuffle read 불균형) → ① AQE ② broadcast 가능? ③ 안 되면 hot key를 N개로 쪼개는 salting.

**SQL (Spark SQL)**

```sql
-- 진단: hot key 찾기
SELECT merchant_id, COUNT(*) AS cnt
FROM events GROUP BY merchant_id ORDER BY cnt DESC LIMIT 10;

-- 1순위: AQE skew join (Spark 3.0+, 설정만으로 해결되는 경우 많음)
SET spark.sql.adaptive.enabled = true;
SET spark.sql.adaptive.skewJoin.enabled = true;
```

**PySpark — Salting**

```python
N = 16  # salt 개수

# 큰 쪽: 행마다 0..N-1 랜덤 salt
e_salted = events.withColumn("salt", (F.rand() * N).cast("int"))

# 작은 쪽: 각 행을 N번 복제 (salt 0..N-1)
m_salted = merchants.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(N - 1))))

res = e_salted.join(m_salted, ["merchant_id", "salt"]).drop("salt")
```

개선: hot key만 salting (나머지는 일반 조인) → 작은 쪽 복제량 최소화

```python
hot = [1]
e_hot, e_rest = events.filter(F.col("merchant_id").isin(hot)), events.filter(~F.col("merchant_id").isin(hot))
m_hot = merchants.filter(F.col("merchant_id").isin(hot))

hot_join = (e_hot.withColumn("salt", (F.rand() * N).cast("int"))
                 .join(m_hot.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(N - 1)))),
                       ["merchant_id", "salt"]).drop("salt"))
# hot key의 merchant 행은 몇 개뿐 → 사실 broadcast 해도 됨
res = e_rest.join(merchants, "merchant_id").unionByName(hot_join)
```

**설명.** 조인은 같은 key가 같은 파티션으로 가야 함 → hot key 1개 = task 1개에 몰림. Salting은 key를 `(key, salt)`로 쪼개 N개 task로 분산하고, 작은 쪽을 N배 복제해 매칭을 보장.

| 해결책 | 언제 | 비용 |
| --- | --- | --- |
| Broadcast join | 한쪽이 작음 (기본 10MB, 조정 가능) | 셔플 없음, driver/executor 메모리 |
| AQE skew join | Spark 3+, 대부분의 경우 | 설정만 |
| Salting (전체) | AQE로 부족 | 작은 쪽 N배 |
| Salting (hot key만) | hot key가 소수 | 코드 복잡도 |

**함정 / Follow-up**

- `F.rand()`는 재시도 시 값이 달라질 수 있음 → 결정성이 필요하면 `hash(event_id) % N`
- GROUP BY skew도 같은 원리: 2단계 집계 (salt 포함 부분 집계 → salt 빼고 최종 집계)
- `merchant_id IS NULL`이 hot key인 경우가 실무에서 가장 흔함 → 조인 전에 NULL 분리
- Follow-up: N은 어떻게 정함? → hot key 크기 ÷ 목표 파티션 크기 (예: 128MB\~1GB)

## Interview Cheat Sheet

**만능 패턴 4개** — 대부분의 문제가 이 조합.

1. **순위 → 필터**: `ROW_NUMBER/RANK` + `WHERE rn = 1` (P1, P2, P7)
2. **새 그룹 플래그 → 누적 SUM = 그룹 ID** (P6, P15)
3. **값 − 순번 = 섬 ID** (P5)
4. **유저당 1행으로 펼치기 → 조건 비교** (P10, P12, P13)

**SQL ↔ PySpark 매핑**

| SQL | PySpark |
| --- | --- |
| `ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC)` | `F.row_number().over(W.partitionBy("a").orderBy(F.desc("b")))` |
| `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` | `.rowsBetween(W.unboundedPreceding, W.currentRow)` |
| `LAG(x) / LEAD(x)` | `F.lag("x") / F.lead("x")` |
| `CASE WHEN ... END` | `F.when(...).otherwise(...)` |
| `SUM(x) FILTER (WHERE c)` | `F.sum(F.when(c, F.col("x")))` |
| `NOT EXISTS` | `join(..., "left_anti")` |
| `EXISTS` | `join(..., "left_semi")` |
| `DATE_TRUNC('month', d)` | `F.trunc(d, "month")` / `F.date_trunc("month", ts)` |
| `generate_series` | `F.explode(F.sequence(...))` |
| `jsonb_array_elements` | `F.explode(F.from_json(...))` |
| `IS DISTINCT FROM` | `~col.eqNullSafe(other)` |
| `MERGE INTO` | `DeltaTable.merge(...)` |

**자주 틀리는 것**

- `NOT IN` + NULL → 0행 (P9)
- LEFT JOIN 후 `WHERE`에 오른쪽 조건 → INNER JOIN화 (P2)
- 윈도우 frame 기본값은 `RANGE ... CURRENT ROW` → 동점 행 동시 포함 (P3)
- 집계 `SUM` vs 윈도우 `SUM() OVER` 혼동 (P6)
- 정수 나눗셈 → `100.0 *` 또는 `::numeric`
- dedup 순서: 필터 전에 rank (P7), 집계 전에 distinct (P5, P13)

**면접 진행 순서 (말로 할 것)**

1. 요구사항 확인: 동점? NULL? 중복? 빈 그룹 표시?
2. 입력 → 출력 예시 1\~2행으로 손으로 검증
3. CTE로 단계별 작성, 각 단계 의도를 한 줄로 말하기
4. 엣지 케이스 + 대용량일 때 (셔플, skew, 파티셔닝) 한마디
