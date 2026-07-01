-- Creating the ingestion data into the bronze 

create or refresh streaming table bronze.customers.customers
comment "Raw Data files ingesting from soure"
as 
select *, _metadata.file_name, _metadata.file_modification_time
from
stream(
read_files(
    "/Volumes/project_catalog/default/dump/customer/",
    format => 'json',
    inferSchema => true,
    schemaLocation => "/Volumes/project_catalog/default/dump/_schema/customer",
    rescuedDataColumn => "rescued_data",
    multiline => true
));

create or refresh streaming table bronze.orders.orders
comment "Raw Data files ingesting from soure"
as 
select *,_metadata.file_name,_metadata.file_modification_time,_metadata.file_path
from
stream(
    read_files(
        "/Volumes/project_catalog/default/dump/orders/",
        inferschema => true,
        multiline => true,
        schemaLocation => "/Volumes/project_catalog/default/dump/_schema/orders/",
        rescuedDataColumn => "rescued_data",
        format => 'json' 
    )
);

create or refresh streaming table bronze.status.status
comment "Raw data ingesting from source"
as 
select *, _metadata.file_name,_metadata.file_path,_metadata.file_modification_time
from
stream(
    read_files(
        "/Volumes/project_catalog/default/dump/status",
        format => 'json',
        inferSchema => true,
        schemaLocation => "/Volumes/project_catalog/default/dump/_schema/status",
        rescuedDataColumn => "rescued_data",
        multiline => true
    )
);

-- preparing the silver tables 
CREATE OR REFRESH STREAMING TABLE silver.customers.customers

(
    CONSTRAINT valid_customer_id
    EXPECT (customer_id IS NOT NULL)
    ON VIOLATION DROP ROW
)

COMMENT "Cleaned customers"

AS

SELECT *
FROM STREAM(bronze.customers.customers);

create or refresh streaming table silver.orders.orders
(
    CONSTRAINT valid_order_id expect (order_id IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_customer_id expect (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_total_amount EXPECT (total_amount > 0) ON VIOLATION DROP ROW,
    CONSTRAINT valid_unit_price EXPECT (unit_price >0) ON VIOLATION DROP ROW
)
AS
select *
from
stream(bronze.orders.orders);

create or refresh streaming table silver.status.status
(
    CONSTRAINT valid_order_id expect (order_id is not null) on violation drop row
)
comment "silvering the table"
as 
select *
from 
stream(bronze.status.status);

-- Applying SCD type 1 into customers table

create or refresh streaming table gold.customers.customers;
create flow customer_scd1_flow
AS Auto CDC into gold.customers.customers
from stream((silver.customers.customers))
KEYS(customer_id)
sequence by signup_date
Stored as scd type 1 ;

-- applying the materialized views 

create or refresh materialized view gold_orders_per_date
as
select date_trunc('day',order_date) as order_date,count(*) as orders_per_day
from silver.orders.orders
group by date_trunc('day',order_date)
order by order_date;


create or refresh materialized view gold_customer_status_join
as
select o.order_id,
  o.customer_id,
  o.order_date,
  o.total_amount,
  s.status,
  s.updated_by,
  s.updated_at
from silver.orders.orders o
join silver.status.status s
on o.order_id = s.order_id
order by o.order_id;

create or refresh materialized view placed_orders
as select 
*
from gold_customer_status_join
where status = 'placed';

create or refresh materialized view unplaced_orders
as select 
*
from gold_customer_status_join
where status != 'placed';






