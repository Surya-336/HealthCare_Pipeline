-- 5. Dashboard 5 – Clinical & Treatment Analytics

-- 1. What are the most frequently diagnosed conditions?
Select * from fact_conditions ;
CREATE OR REPLACE VIEW ct_common_diagnosis AS
SELECT 
    diagnosis_name,
    COUNT(condition_id)as total_count,
    COUNT(DISTINCT patient_id) as unique_patient
FROM fact_conditions
where diagnosis_name is not null
GROUP BY diagnosis_name
ORDER BY total_count DESC

-- 2. What is the distribution of treatment statuses?
CREATE OR REPLACE VIEW ct_treatment_status AS
SELECT 
    COALESCE(treatment_status,'Unknown') AS treatment_status, 
    COUNT(condition_id) as total_cases,
    COUNT(DISTINCT patient_id) as affected_patient
FROM fact_conditions
GROUP BY treatment_status;
-- 3. Which medicines are prescribed most frequently?
select * from fact_medications;
CREATE OR REPLACE VIEW ct_prescribed_medicine AS
select 
    medicine,
    COUNT(med_id) AS prescribed_count,
    COUNT(DISTINCT patient_id) as total_patient
from fact_medications
where medicine is not null
GROUP BY medicine;
-- 4. What is the average duration of medication?
CREATE OR REPLACE VIEW ct_avg_duration AS
SELECT
    medicine,
    ROUND(AVG(days)::NUMERIC,2) as avg_days,
    MIN(days) AS min_days,
    MAX(days) AS max_days
FROM fact_medications
where medicine is not null
GROUP BY medicine;
-- 5. How many patients have hypertension or fever indicators?
SELECT * FROM fact_observations;

CREATE OR REPLACE VIEW ct_health_indicators AS
SELECT
    COUNT(DISTINCT patient_id) FILTER (
        WHERE hypertension_flag = 1
    ) AS hypertension_patients,

    COUNT(DISTINCT patient_id) FILTER (
        WHERE fever_flag = 1
    ) AS fever_patients,

    COUNT(DISTINCT patient_id) FILTER (
        WHERE hypertension_flag = 1
           OR fever_flag = 1
    ) AS patients_with_either_indicator

FROM fact_observations;

CREATE OR REPLACE VIEW ct_total_conditions AS
SELECT
    COUNT(*) AS total_conditions
FROM fact_conditions;