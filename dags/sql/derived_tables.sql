/*
    Advanced SQL: Sessionization Logic
    Objective: Reconstruct user sessions from raw clickstream events.
    Logic: A new session starts if the user has been inactive for > 30 minutes.
    Skills Demonstrated: Window Functions (LAG, SUM), CTEs, Timestamp manipulation.
*/

CREATE OR REPLACE TABLE `ecommerce.fact_sessions`
PARTITION BY session_date
CLUSTER BY user_id
AS

WITH input_data AS (
    SELECT
        event_id,
        user_id,
        event_timestamp,
        event_type,
        event_date
    FROM `ecommerce.clickstream_events`
    WHERE event_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY) -- Run for yesterday
    AND user_id IS NOT NULL 
),

-- Step 1: Calculate time difference between current and previous event for each user
lag_calculation AS (
    SELECT
        *,
        LAG(event_timestamp) OVER (PARTITION BY user_id ORDER BY event_timestamp) as prev_timestamp,
        TIMESTAMP_DIFF(event_timestamp, LAG(event_timestamp) OVER (PARTITION BY user_id ORDER BY event_timestamp), MINUTE) as time_diff_minutes
    FROM input_data
),

-- Step 2: Flag new sessions (1 if diff > 30 mins or null, else 0)
new_session_flag AS (
    SELECT
        *,
        CASE 
            WHEN time_diff_minutes IS NULL OR time_diff_minutes >= 30 THEN 1 
            ELSE 0 
        END as is_new_session
    FROM lag_calculation
),

-- Step 3: Assign Session IDs using specific logic (Accumulating SUM of flags)
session_assignment AS (
    SELECT
        *,
        SUM(is_new_session) OVER (PARTITION BY user_id ORDER BY event_timestamp) as user_session_index
    FROM new_session_flag
),

-- Step 4: Final Aggregation to create Fact Table
final_sessions AS (
    SELECT
        FARM_FINGERPRINT(CONCAT(user_id, '-', CAST(user_session_index AS STRING))) as session_key, -- Surrogate Key
        user_id,
        DATE(MIN(event_timestamp)) as session_date,
        MIN(event_timestamp) as session_start,
        MAX(event_timestamp) as session_end,
        TIMESTAMP_DIFF(MAX(event_timestamp), MIN(event_timestamp), SECOND) as session_duration_seconds,
        COUNT(event_id) as total_events,
        COUNTIF(event_type = 'view_product') as view_count,
        COUNTIF(event_type = 'add_to_cart') as cart_count,
        COUNTIF(event_type = 'purchase') as purchase_count
    FROM session_assignment
    GROUP BY user_id, user_session_index
)

SELECT * FROM final_sessions;
