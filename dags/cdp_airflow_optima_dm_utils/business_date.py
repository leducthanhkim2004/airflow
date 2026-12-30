SCHEDULED_EXECUTION_DATE = "data_interval_end.in_timezone('Asia/Manila').strftime('%Y-%m-%d')"
SCHEDULED_T_MINUS_1 = f"macros.ds_add({SCHEDULED_EXECUTION_DATE}, -1)"

MANUAL_EXECUTION_DATE = "logical_date.in_timezone('Asia/Manila').strftime('%Y-%m-%d')"
MANUAL_T_MINUS_1 = f"macros.ds_add({MANUAL_EXECUTION_DATE}, -1)"

MONTHLY_BUSINESS_DATE = (
    f"{{{{ dag_run.conf.get('business_date', {SCHEDULED_EXECUTION_DATE}) "
    f"if dag_run and dag_run.conf else {SCHEDULED_EXECUTION_DATE} }}}}"
)
MANUAL_MONTHLY_BUSINESS_DATE = (
    f"{{{{ dag_run.conf.get('business_date', {MANUAL_EXECUTION_DATE}) "
    f"if dag_run and dag_run.conf else {MANUAL_EXECUTION_DATE} }}}}"
)

# Daily DAGs: Default to T-1 in Asia/Manila (yesterday's data cut-off date).
DAILY_BUSINESS_DATE = (
    f"{{{{ dag_run.conf.get('business_date', {SCHEDULED_T_MINUS_1}) "
    f"if dag_run and dag_run.conf else {SCHEDULED_T_MINUS_1} }}}}"
)
MANUAL_DAILY_BUSINESS_DATE = (
    f"{{{{ dag_run.conf.get('business_date', {MANUAL_T_MINUS_1}) "
    f"if dag_run and dag_run.conf else {MANUAL_T_MINUS_1} }}}}"
)

FIRST_AND_THIRD_BUSINESS_DAY_QUERY = f"""
    WITH monthly_business_days AS (
        SELECT
            full_date,
            row_number() OVER (ORDER BY full_date) AS business_day_number
        FROM "business_days"
        WHERE date_trunc('month', full_date) =
              date_trunc('month', date'{MONTHLY_BUSINESS_DATE}')
          AND business_day_tag = 1
    ),
    target AS (
        SELECT count(*) > 0 AS is_target
        FROM monthly_business_days
        WHERE business_day_number IN (1, 3)
          AND full_date = date'{MONTHLY_BUSINESS_DATE}'
    )
    SELECT
        CASE WHEN is_target THEN date'{MONTHLY_BUSINESS_DATE}'
             ELSE (SELECT min(full_date) FROM monthly_business_days)
        END AS business_date,
        CASE WHEN is_target THEN 0 ELSE 1 END AS is_holiday
    FROM target
"""


FIRST_BUSINESS_DAY_QUERY = f"""
    WITH monthly_business_days AS (
        SELECT
            full_date,
            row_number() OVER (ORDER BY full_date) AS business_day_number
        FROM "business_days"
        WHERE date_trunc('month', full_date) =
              date_trunc('month', date'{MONTHLY_BUSINESS_DATE}')
          AND business_day_tag = 1
    ),
    target AS (
        SELECT count(*) > 0 AS is_target
        FROM monthly_business_days
        WHERE business_day_number = 1
          AND full_date = date'{MONTHLY_BUSINESS_DATE}'
    )
    SELECT
        CASE WHEN is_target THEN date'{MONTHLY_BUSINESS_DATE}'
             ELSE (SELECT min(full_date) FROM monthly_business_days)
        END AS business_date,
        CASE WHEN is_target THEN 0 ELSE 1 END AS is_holiday
    FROM target
"""
