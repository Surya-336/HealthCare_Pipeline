-- 2. HealthCare Overview Dashboard

-- View 1: Which month has the highest number of encounters?

CREATE OR REPLACE VIEW peak_encounter_month AS
SELECT
      d.month_name,
      d.year,
      COUNT(e.encounter_id) as total_encounters,
      RANK() OVER( ORDER BY COUNT(e.encounter_id) DESC) AS Rnk
FROM dim_date d
JOIN fact_encounters e
    ON d.date_key = e.date_key
GROUP BY d.month_name, d.year

SELECT * FROM peak_encounter_month;
-- 2. View 2: What is the total revenue generated each month?
CREATE OR REPLACE VIEW monthly_revenue AS 
SELECT
      d.month_name,
      d.year,
      ROUND(SUM(e.cost)::NUMERIC,2) AS total_revenue
FROM dim_date d
JOIN fact_encounters e
    ON d.date_key = e.date_key
WHERE e.cost IS NOT NULL
GROUP BY d.month_name, d.year

-- 3. View 3: What is the average cost per encounter?
CREATE OR REPLACE VIEW average_encounter_cost AS 
SELECT
    ROUND(AVG(cost)::NUMERIC,2) as average_cost,
    MIN(cost) AS minimum_cost,
    MAX(cost) as maximum_cost,
    COUNT(cost) AS encounters_with_cost

FROM fact_encounters

-- 4 . Which visit type generates the highest revenue?
CREATE OR REPLACE VIEW revenue_by_visit_type AS 
SELECT 
    visit_type,
    ROUND(SUM(cost)::NUMERIC,2) AS total_revenue
FROM fact_encounters
WHERE 
    cost is not null 
    AND visit_type is not null
GROUP BY visit_type;

-- 5. View 5: How does encounter volume change month over month?
CREATE OR REPLACE VIEW encounter_growth AS 
WITH monthly_encounter AS(
    SELECT
        d.year,
        d.month,
        d.month_name,
        COUNT(e.encounter_id) as Total_encounters
    FROM fact_encounters e
    JOIN dim_date d
        ON e.date_key = d.date_key
    GROUP BY  
        d.year,
        d.month,
        d.month_name
),
growth AS (
    select
        *,
        LAG(Total_encounters) OVER(ORDER BY year, month) as previous_month_encounters
    FROM monthly_encounter
)
SELECT
    year,
    month_name,
    total_encounters,
    previous_month_encounters,
    total_encounters - previous_month_encounters AS encounter_change,
    ROUND(
        100.0 * (total_encounters - previous_month_encounters)
        / NULLIF(previous_month_encounters, 0),
        2
    ) AS growth_percentage
FROM growth;

-- 6. healthcare kpi
CREATE OR REPLACE VIEW vw_healthcare_kpi AS
SELECT
    COUNT(*) AS total_encounters,
    SUM(cost) AS total_revenue,
    ROUND(AVG(cost)::numeric, 2)
        AS average_encounter_cost
FROM fact_encounters;