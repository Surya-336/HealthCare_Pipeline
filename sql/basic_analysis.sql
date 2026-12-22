SELECT CURRENT_DATABASE();

-- Total Number of Patients

SELECT COUNT(*) as Total_Patients
FROM dim_Patients;

-- Total Number of Hospitals
SELECT COUNT(*) as Total_Hospitals
FROM dim_hospital;

-- Total Number of Doctors
SELECT COUNT(*) as Total_Doctors
FROM dim_providers;

-- Total healthcare encounters
SELECT COUNT(*) as Total_encounters
from fact_encounters;

-- Total HealthCare Revenue
SELECT SUM(cost) as Total_Revenue
FROM fact_encounters ;

-- Average Healthcare Encounter cost
SELECT AVG(cost) as AVG_Revenue
FROM fact_encounters ;

-- Mininum and Maximum Cost
SELECT
    MIN(cost) as min_cost,
    MAX(cost) as max_cost
FROM 
    fact_encounters;

-- Identify Unique Patients genders
SELECT DISTINCT gender 
from dim_patients;

-- Find Patients older than 90 

select * from dim_patients 
where age >=90 ;

-- Display top 3 most expensive encounters
SELECT encounter_id, visit_type, cost
FROM fact_encounters
WHERE cost is not Null
ORDER by cost DESC
limit 3;

-- Display total male and female patients

SELECT gender,count(*) 
FROM dim_patients
WHERE gender IN ('Male','Female')
GROUP BY gender;

-- Find average patient age

SELECT avg(age) as avg_age
FROM dim_patients;

-- Find the total number of medications prescribed.

SELECT medicine, count(*) 
FROM fact_medications 
GROUP BY medicine;