# Sample Gold-layer outputs

Captured from an actual `make run-all` pipeline run (Spark 3.5.4 + dbt-spark
1.10) against the full synthetic dataset (10,000 employees). Row counts:
`fct_attrition_risk` = 8,000 (active employees), `dim_employee_profile` = 10,000.

> Numbers are deterministic because the data generator uses a fixed seed
> (`SEED = 42`). Re-running the pipeline reproduces these exact values.

## `fct_attrition_risk`

Active employees scored on four weighted signals (tenure, performance,
compensation, promotion velocity) via the `risk_score` macro, bucketed into a
`risk_category`.

**Risk distribution**

| risk_category | employees | avg_score |
|---------------|----------:|----------:|
| Critical      | 352       | 73.3      |
| High          | 3,270     | 59.0      |
| Medium        | 3,731     | 40.1      |
| Low           | 647       | 24.4      |

**Top highest-risk employees**

| employee_id | tenure_years | latest_rating | performance_trend | compa_ratio | attrition_risk_score | risk_category |
|------------:|-------------:|--------------:|-------------------|------------:|---------------------:|---------------|
| 27          | 15.6         | 2.0           | stable            | 0.77        | 77.0                 | Critical      |
| 193         | 11.3         | 2.0           | declining         | 0.64        | 77.0                 | Critical      |
| 359         | 10.4         | 1.0           | declining         | 0.73        | 77.0                 | Critical      |
| 454         | 14.4         | 2.0           | declining         | 0.61        | 77.0                 | Critical      |
| 461         | 16.3         | 2.0           | stable            | 0.53        | 77.0                 | Critical      |
| 479         | 14.6         | 1.0           | declining         | 0.58        | 77.0                 | Critical      |
| 626         | 16.4         | 1.5           | declining         | 0.67        | 77.0                 | Critical      |
| 699         | 13.1         | 2.0           | declining         | 0.76        | 77.0                 | Critical      |

## `dim_employee_profile`

One row per employee — a denormalized 360° dimension joining department,
tenure, performance, and compensation attributes.

| employee_id | department_name | division | job_level | tenure_years | promotion_count | avg_rating | salary_band | compa_ratio | is_active |
|------------:|-----------------|----------|-----------|-------------:|----------------:|-----------:|-------------|------------:|-----------|
| 1 | Operations - Monetize   | Operations  | IC1    | 14.9 | 0 | 3.42 | Mid    | 0.59 | true  |
| 2 | Sales - Extend          | Sales       | Senior | 5.8  | 1 | 4.17 | Staff  | 1.16 | true  |
| 3 | HR - Seize              | HR          | IC2    | 7.0  | 0 | 3.33 | Senior | 0.74 | true  |
| 4 | Operations - Whiteboard | Operations  | Senior | 9.5  | 0 | 3.50 | Staff  | 1.18 | true  |
| 5 | Legal - Aggregate       | Legal       | IC3    | 4.2  | 0 | 4.50 | Senior | 1.00 | false |
| 6 | Legal - Enhance         | Legal       | IC2    | 16.0 | 2 | 3.17 | Senior | 0.69 | true  |
| 7 | Engineering - Brand     | Engineering | IC2    | 16.3 | 0 | 3.50 | Mid    | 0.67 | true  |
| 8 | Engineering - Brand     | Engineering | IC2    | 0.7  | 2 | 2.75 | Mid    | 0.62 | false |
