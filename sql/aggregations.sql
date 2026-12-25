-- Active: 1797912942145@@127.0.0.1@5432@healthcare_db

-- 1. Total encounters by visit type
SELECT 
    visit_type,
    COUNT(*) as Total_visitType
FROM fact_encounters
GROUP BY visit_type;


-- 2. Revenue by visit type
SELECT 
    visit_type,
    ROUND(SUM(cost)::numeric,2) as Total_VisitType
FROM fact_encounters
GROUP BY visit_type;
-- 3. Average encounter cost by visit type

SELECT 
    visit_type,
    ROUND(AVG(cost)::numeric,2) as AVG_VisitType
FROM fact_encounters
GROUP BY visit_type;

-- 4. Patient count by state
SELECT 
      state_name,
       COUNT(*) as Total_Count
FROM dim_patients
GROUP BY state_name;

-- 5. Hospital revenue greater than 20,000,00
SELECT 
    h.hospital_name, 
    ROUND(sum(e.cost)::NUMERIC,2) as Total_revenue
FROM dim_hospital h
JOIN  fact_encounters e
ON  h.hospital_key = e.hospital_key 
GROUP BY h.hospital_name
HAVING sum(e.cost)>2000000;

-- 6. Monthly encounter count
SELECT
    d.year,
    d.month_name,
    COUNT(*) AS total_encounters
FROM fact_encounters f
JOIN dim_date d
    ON f.date_key = d.date_key
GROUP BY d.year, d.month_name
ORDER BY d.year;

-- 7. Categorize patients by age
SELECT
    CASE
        WHEN age < 18 THEN 'Children & Adolescents'
        WHEN age BETWEEN 18 AND 35 THEN 'Young Adults'
        WHEN age BETWEEN 36 AND 50 THEN 'Middle-Aged Adults'
        WHEN age BETWEEN 51 AND 65 THEN 'Older Adults'
        ELSE 'Seniors'
    END AS age_category,
    COUNT(*) AS total_patients
FROM dim_patients
WHERE age IS NOT NULL
GROUP BY age_category
ORDER BY MIN(age);

-- 8. Count which patients have more than 3 encounters
SELECT 
    p.patient_id,
    p.patient_name,
    COUNT(e.encounter_id) AS encounter_count
FROM 
    dim_patients p
JOIN fact_encounters e 
    ON p.patient_key = e.patient_key
GROUP BY 
    p.patient_id, p.patient_name
HAVING COUNT(e.encounter_id) > 3
ORDER BY p.patient_id asc

-- 9. count how many patients from South states
select 
    state_name,
     COUNT(*)
from 
    dim_patients
WHERE state_name 
    IN ('Tamil Nadu', 'Kerala', 'Karnataka','Telangana')
GROUP BY state_name