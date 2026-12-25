SELECT current_database()

-- 1. Top 5 hospitals by revenue
WITH hospital_revenue AS (
SELECT
    h.hospital_name,
    ROUND(SUM(e.cost)::NUMERIC,2) as Total_Revenue,
    RANK() OVER(ORDER BY ROUND(SUM(e.cost)::NUMERIC,2) DESC) as rnk
FROM dim_hospital h
JOIN fact_encounters e
ON h.hospital_key = e.hospital_key
GROUP BY h.hospital_name
)
SELECT 
    hospital_name, total_revenue
FROM hospital_revenue
WHERE rnk <=3


-- 2. Top  5 hospitals by patient volume
SELECT 
    h.hospital_name,
    COUNT(DISTINCT e.patient_key) AS total_patients
    FROM dim_hospital h
JOIN 
    fact_encounters e
    ON h.hospital_key = e.hospital_key
GROUP BY h.hospital_name
ORDER BY  total_patients DESC
LIMIT 5;

-- 3. Top  doctors by number of Patients visited on by Specialty expert And Rank them 
WITH top_visited AS (
SELECT 
    p.doctor_name,
    p.specialty_name,
    COUNT(e.patient_key) as total_visited,
    DENSE_RANK() OVER(PARTITION BY p.specialty_name
        ORDER BY COUNT(e.patient_key) DESC) as rnk
FROM dim_providers p
JOIN fact_encounters e
ON p.doctor_key = e.doctor_key
GROUP BY p.doctor_name, p.specialty_name
)
SELECT doctor_name, specialty_name, total_visited
FROM top_visited
where rnk=1

-- 4. Find the Top 3 months with the highest number of encounters.
SELECT * from dim_date;
SELECT * FROM fact_encounters;

SELECT
    d.month_name,
    COUNT( e.encounter_id) as most_encountered
FROM dim_date d
JOIN fact_encounters e
ON d.date_key = e.date_key
GROUP BY d.month_name
ORDER BY most_encountered DESC
LIMIT 3;

-- 5. Most common medical conditions

SELECT * FROM fact_conditions LIMIT 5;

SELECT diagnosis_name,COUNT(*) as most_condition
FROM fact_conditions 
GROUP BY diagnosis_name
ORDER BY most_condition DESC


