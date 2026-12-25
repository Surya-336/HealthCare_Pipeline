-- Dashboard 2 – Patient Analytics

-- 1.  Which age group visits hospitals most frequently?
CREATE OR REPLACE VIEW vw_patient_age_group AS
SELECT 
    CASE
        WHEN age < 18 THEN 'Under 18'
        WHEN age BETWEEN 18 AND 30 THEN '18-30'
        WHEN age BETWEEN 31 AND 45 THEN '31-45'
        WHEN age BETWEEN 46 AND 60 THEN '46-60'
        WHEN age > 60 THEN 'Above 60'
        ELSE 'Unknown'
    END AS age_group,
    COUNT(e.encounter_id) AS total_encounters,
    COUNT(DISTINCT e.patient_key) AS total_patients
FROM dim_patients p
JOIN fact_encounters e
ON p.patient_key = e.patient_key
GROUP BY age_group

-- 2. Which gender has the highest encounter count?
CREATE OR REPLACE VIEW vw_gender_encounters AS
SELECT
    p.gender,
    COUNT(f.encounter_id) AS total_encounters,
    COUNT(DISTINCT f.patient_key) AS unique_patients
FROM fact_encounters f
JOIN dim_patients p
    ON p.patient_key =f.patient_key
Where p.gender IS NOT NULL
GROUP BY p.gender;

select * from vw_gender_encounters;

-- 3. Which cities have the highest patient population?
CREATE OR REPLACE VIEW vw_patients_by_city  AS
SELECT
    city_name,
    COUNT(patient_key) AS patient_population
FROM dim_patients
GROUP BY city_name

-- 4. How many patients visit hospitals multiple times?
CREATE OR REPLACE VIEW vw_repeat_patients AS
SELECT 
    p.patient_id,
    p.patient_name,
    COUNT(e.encounter_id) as total_visit
FROM fact_encounters e
JOIN dim_patients p
ON e.patient_key = p.patient_key
GROUP BY  p.patient_id,p.patient_name
HAVING  COUNT(e.encounter_id) > 1;

-- 5 . What is the average number of visits per patient?
CREATE OR REPLACE VIEW vw_patient_visit_frequency  AS
SELECT 
    COUNT(*) as total_patients,
    ROUND(AVG(total_encounters)::NUMERIC,2) as avg_patient_visits
FROM(SELECT
    patient_key,
    COUNT(encounter_id) as total_encounters
FROM fact_encounters
GROUP BY patient_key) as tb


-- 6. Which states have the highest patient population?
CREATE OR REPLACE VIEW vw_patients_by_state AS
SELECT
    state_name,
    COUNT(*) AS total_patients
FROM dim_patients
WHERE state_name IS NOT NULL
GROUP BY state_name
ORDER BY total_patients DESC;

-- 7. Patient Age Statistics
CREATE OR REPLACE VIEW vw_patient_age_statistics  AS
SELECT
    MIN(age) as minimum_age,
    MAX(age) as mazximum_age,
    ROUND(AVG(age)::NUMERIC,2) as avg_age
FROM dim_patients
WHERE age is not null
