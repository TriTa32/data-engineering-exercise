{{ config(
    materialized='view'
) }}

SELECT
    id,
    product_name,
    category,
    price,
    quantity_sold,
    sale_date,
    region,
    CAST(price * quantity_sold AS DECIMAL(10, 2)) AS total_sales,
    lower(trim(product_name)) AS product_name_cleaned

FROM {{ source('raw_data', 'sales_data') }}
WHERE sale_date IS NOT NULL