create table bw_customer_analytics.ay_lctp_detail_add_labour_v1 as
with main_t as (
select
transmit_date,
transmit_time,
store_num,
record_type,
posting_date,
posting_version,
transaction_date,
transaction_time,
cashier_register_seq_num,
cashier_num,
federal_tax,
province_tax,
total_tender_records,
total_detail_records,
total_transaction_amt,
store_labour_amt,
shop_labour_amt,
coupons_issued,
coupons_recvd,
lms_transaction_id,
loyalty_card_num,
entry_method,
offline_ind,
base_points_earned,
bonus_points_earned,
credit_points_earned,
manual_points_adj_issued,
manual_points_adj_issued_ind,
reprocess_flag,
batch_ts,
partition_batch_ts,
row_number() over (partition by a.lms_transaction_id,
a.loyalty_card_num,
a.store_num,
a.cashier_num,
a.cashier_register_seq_num,
a.transaction_date,
a.transaction_time order by a.partition_batch_ts desc) as rn
from ctr_equity_encrypted_raw.ctr_sales_header_record a
where
a.partition_batch_ts between '20220101000000' and '20221001000000'
and
trim(a.record_type) = 'H'
and
(store_labour_amt > 0 or shop_labour_amt > 0 )
-- and a.lms_transaction_id <> '00000000000000000000000000000000000000000000000000'
group by
transmit_date,
transmit_time,
store_num,
record_type,
posting_date,
posting_version,
transaction_date,
transaction_time,
cashier_register_seq_num,
cashier_num,
federal_tax,
province_tax,
total_tender_records,
total_detail_records,
total_transaction_amt,
store_labour_amt,
shop_labour_amt,
coupons_issued,
coupons_recvd,
lms_transaction_id,
loyalty_card_num,
entry_method,
offline_ind,
base_points_earned,
bonus_points_earned,
credit_points_earned,
manual_points_adj_issued,
manual_points_adj_issued_ind,
reprocess_flag,
batch_ts,
partition_batch_ts
),

detail_list as (
select
b.store_num,
b.transaction_date,
b.transaction_time,
b.cashier_num,
b.cashier_register_seq_num,
b.transmit_time,
b.transmit_date,
b.order_cancel_ind,
trim(b.ecomm_order_id) as ecomm_order_id,
collect_set(trim(b.costar_invoice_num)) as costar_invoice_num

from ctr_equity_encrypted_raw.ctr_sales_detail_record b
where
b.partition_batch_ts between '20220101000000' and '20221001000000'
and
trim(b.record_type) = 'D'
and
trim(costar_invoice_num) <> ''
group by b.store_num,
b.transaction_date,
b.transaction_time,
b.cashier_num,
b.cashier_register_seq_num,
b.transmit_time,
b.transmit_date,
b.order_cancel_ind,
trim(b.ecomm_order_id)
),

store as (
select
--case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
substr(a.lms_transaction_id, 23, 28) as lms_id,
a.loyalty_card_num,
cast(null as string) as upc,
a.store_num,
a.cashier_num,
a.cashier_register_seq_num,
substr(a.transaction_date, 2,6) as transdate_str,
length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,
1939995 as product_number,
cast(store_labour_amt as double) as transaction_unit_price_amt,
0 as price,
0 as cost,
cast(null as string) as deal_num,
cast(null as string) as deal_year,
b.ecomm_order_id,
b.order_cancel_ind,
b.costar_invoice_num,
case when cast(trim(b.ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
1 as quantity,
cast(store_labour_amt as double)  as sales
from main_t as a
left join
detail_list as b
on
a.store_num = b.store_num
and a.transaction_date = b.transaction_date
and a.transaction_time = b.transaction_time
and a.cashier_num = b.cashier_num
and a.cashier_register_seq_num = b.cashier_register_seq_num
and a.transmit_time = b.transmit_time
and a.transmit_date = b.transmit_date
where
a.rn = 1
and
a.store_labour_amt > 0
),

shop as (
select
--case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
substr(a.lms_transaction_id, 23, 28) as lms_id,
a.loyalty_card_num,
cast(null as string) as upc,
a.store_num,
a.cashier_num,
a.cashier_register_seq_num,
substr(a.transaction_date, 2,6) as transdate_str,
length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,
1939997 as product_number,
cast(shop_labour_amt as double) as transaction_unit_price_amt,
0 as price,
0 as cost,
cast(null as string) as deal_num,
cast(null as string) as deal_year,
b.ecomm_order_id,
b.order_cancel_ind,
b.costar_invoice_num,
case when cast(trim(b.ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
1 as quantity,
cast(shop_labour_amt as double)  as sales
from main_t as a
left join
detail_list as b
on
a.store_num = b.store_num
and a.transaction_date = b.transaction_date
and a.transaction_time = b.transaction_time
and a.cashier_num = b.cashier_num
and a.cashier_register_seq_num = b.cashier_register_seq_num
and a.transmit_time = b.transmit_time
and a.transmit_date = b.transmit_date
where
a.rn = 1
and
a.shop_labour_amt > 0
)


select * from shop
union all
select * from store
;

with base_t as (
select
case when lms_id <> '0000000000000000000000000000' then 'Y'
else 'N' end as loyalty_flag,
case when product_number = 1939997 then 'Auto Shop'
when product_number = 1939995 then 'In Store'
else 'Other' end as labour_type,
*
from bw_customer_analytics.ay_lctp_detail_add_labour_v1
)

select substr(transdate_str, 1, 4) as p_month,
loyalty_flag,
labour_type,
count(distinct store_num,cashier_num, cashier_register_seq_num, transdate_str,op_num_len,operatorid) as unique_pos_visits,
count(distinct lms_id) as unique_lms_visits,
sum(sales) as total_labour
from base_t
group by
substr(transdate_str, 1, 4),
loyalty_flag,
labour_type
order by
p_month,
loyalty_flag,
labour_type;

select
case when lms_id <> '0000000000000000000000000000' then 'Y'
else 'N' end as loyalty_flag,
*
from bw_customer_analytics.ay_lctp_detail_add_labour_v1;


select distinct cast(product_num as bigint) as product_number,
        digital_product_p_cd as digital_product_p_code,
        merch_division_cd as DIVISION_CD,
        merch_lob_cd as LOB_CD,
        'N/A' as SUB_LOB_CD,
        merch_bus_cat_cd as CATEGORY_CD,
        merch_subcat_cd as SUBCATEGORY_CD,
        merch_hierarchy_fineline_cd as FINELINE_CD,
        brand_nm as BRAND_NAME,
        sub_brand_nm as SUB_BRAND_NAME,
        upper(substr(regexp_replace(brand_nm, ' ', ''), 1, 20)) as BRAND_NAME_CLEAN
        from eim_unencrypted.base_ctr_product_current_dim
        where merch_division_cd in ('AU','FX','GS', 'HA','NM','SP')
        and product_num_source_cd in ('IMS','MDM')
        and cast(product_num as bigint) in (1939995, 1939997);



select * from eim_unencrypted.base_ctr_product_current_dim
where  cast(product_num as bigint) in (1939995, 1939997);

        select * from eim_encrypted.base_ctc_loyalty_customer_dim
        where record_current_ind = 1;

select automotive_invoice_num, sum(extended_net_amt) as labour_total
from eim_encrypted.base_automotive_invoice_item_fct
where
ITEM_TYPE_CD IN ('S') --('I','S','O')
and auto_document_type_id = 2
and invoice_date in ('2021-12-31', '2022-01-02', '2022-01-03')
and automotive_invoice_num in ('20000100094197', '20000100094217', '20000100094213', '20000100094092', '20000100094226')

group by automotive_invoice_num ;


with costar as (
select
substr(regexp_replace(invoice_date, '-', ''), 3, 4) as p_month,
count(distinct automotive_invoice_num) as unique_costar_visits,
sum(extended_net_amt) as labour_costar_total,
sum(extended_net_tax_amt ) as labour_tax_costar_total
from eim_encrypted.base_automotive_invoice_item_fct
where
ITEM_TYPE_CD IN ('S')
and auto_document_type_id = 2
and invoice_date >= '2022-01-01'
group by
substr(regexp_replace(invoice_date, '-', ''), 3, 4)
),

pos as (
select substr(transdate_str, 1, 4) as p_month,
count(distinct store_num,cashier_num, cashier_register_seq_num, transdate_str,op_num_len,operatorid) as unique_pos_visits,
count(distinct lms_id) as unique_lms_visits,
sum(sales) as total_labour
from bw_customer_analytics.ay_lctp_detail_add_labour_v1
where product_number = 1939997
group by
substr(transdate_str, 1, 4)
order by
p_month)


select
costar.*,
pos.*
from
costar
full join
pos
on
costar.p_month = pos.p_month
order by pos.p_month
