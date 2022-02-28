with txn as (
select
    txn.transaction_id,
    txn.transaction_number,
    txn.retail_store_number,
    txn.transaction_code,
    txn.lane_number,
    txn.begin_timestamp,
    txn.operator_id,
    txn.transaction_type_code
from
    fgl_css_financial_encrypted_raw_plus.transaction as txn
where
regexp_replace(substring(txn.insert_tms, 1, 10), '-', '') between '20220216' and '20220217'
group by
    txn.transaction_id,
    txn.transaction_number,
    txn.retail_store_number,
    txn.transaction_code,
    txn.lane_number,
    txn.begin_timestamp,
    txn.operator_id,
    txn.transaction_type_code
),

lms as (
select
lms.transaction_id,
lms.transaction_date,
lms.card_number,
lms.properties_data
from
fgl_css_financial_encrypted_raw_plus.txn_loyalty_information as lms
where
regexp_replace(substring(lms.insert_tms, 1, 10), '-', '') between '20220216' and '20220217'
group by
lms.transaction_id,
lms.transaction_date,
lms.card_number,
lms.properties_data

),

ecom as (
select
ecom.transaction_id,
ecom.order_number,
ecom.order_timestamp,
ecom.consignment_code
from
    fgl_css_financial_encrypted_raw_plus.retail_transaction_online as ecom
where
    regexp_replace(substring(insert_tms, 1, 10), '-', '') between '20220216' and '20220217'
group by
ecom.transaction_id,
ecom.order_number,
ecom.order_timestamp,
ecom.consignment_code
),
     
item as (
select
    item.transaction_line_item_uid,
    item.actual_entry_price,
    item.discount_amount,
    item.item_uid,
    item.item_number,
    item.retail_txn_line_item_type_code,
    item.hierarchy_id,
    item.hierarchy_level,
    item.quantity,
    item.actual_unit_price,
    item.transaction_id,
    item.rtl_txn_line_item_seq_number,
    item.return_line_itm_id,
    item.ff_prorated_sku_price,
    item.regular_unit_price,
    item.regular_unit_price_type,
    item.gift_card_init_balance,
    item.gift_card_nr,
    item.language_code ,
    item.source_system_code,
    item.gift_card_auth_code,
    item.upc_number,
    item.item_name,
    item.voided_flag,
    item.card_entry_method_type,
    item.item_non_merchandise_code,
    item.item_type,
    item.serial_number,
    item.rtl_txn_line_item_status_code,
    item.card_upc_number,
    item.is_merchandised,
    item.receipt_sequence_number,
    item.gift_receipt_quantity ,
    item.cost,
    item.approved_below_cost_amount,
    item.base_price_change_applied_reason_uid ,
    item.sales_associate_operator_id ,
    item.style_uid,
    item.origin_store_number ,
    item.unresolved_associate_id,
    item.package_uid ,
    item.item_usage_code,
    item.manually_entered_price_flag,
    item.final_sale_code
from
    fgl_css_financial_encrypted_raw_plus.retail_txn_line_item as item
where
    regexp_replace(substring(item.insert_tms, 1, 10), '-', '') between '20220216' and '20220217'
group by
    item.transaction_line_item_uid,
    item.actual_entry_price,
    item.discount_amount,
    item.item_uid,
    item.item_number,
    item.retail_txn_line_item_type_code,
    item.hierarchy_id,
    item.hierarchy_level,
    item.quantity,
    item.actual_unit_price,
    item.transaction_id,
    item.rtl_txn_line_item_seq_number,
    item.return_line_itm_id,
    item.ff_prorated_sku_price,
    item.regular_unit_price,
    item.regular_unit_price_type,
    item.gift_card_init_balance,
    item.gift_card_nr,
    item.language_code ,
    item.source_system_code,
    item.gift_card_auth_code,
    item.upc_number,
    item.item_name,
    item.voided_flag,
    item.card_entry_method_type,
    item.item_non_merchandise_code,
    item.item_type,
    item.serial_number,
    item.rtl_txn_line_item_status_code,
    item.card_upc_number,
    item.is_merchandised,
    item.receipt_sequence_number,
    item.gift_receipt_quantity ,
    item.cost,
    item.approved_below_cost_amount,
    item.base_price_change_applied_reason_uid ,
    item.sales_associate_operator_id ,
    item.style_uid,
    item.origin_store_number ,
    item.unresolved_associate_id,
    item.package_uid ,
    item.item_usage_code,
    item.manually_entered_price_flag,
    item.final_sale_code
),

agg_item as (
select
    item.transaction_id,
    item.retail_txn_line_item_type_code,
    item.item_number,
    item.upc_number,
    round(avg(item.actual_entry_price), 2) as actual_entry_price,
    coalesce(round(avg(item.discount_amount), 2), 0.0) as discount_amount,
    round(avg(item.regular_unit_price), 2) as regular_unit_price,
    sum(item.quantity) as quantity,
    round(avg(item.cost), 2) as cost
from
    item
group by
    item.transaction_id,
    item.retail_txn_line_item_type_code,
    item.item_number,
    item.upc_number

)

select
        txn.retail_store_number,
        txn.transaction_id,
        txn.transaction_number,
        ecom.order_number,
        txn.begin_timestamp,
        txn.lane_number,
        txn.operator_id,
        agg_item.retail_txn_line_item_type_code,
        agg_item.item_number,
       agg_item.upc_number,
       agg_item.actual_entry_price,
       agg_item.regular_unit_price,
       agg_item.quantity,
       agg_item.cost,
       agg_item.discount_amount,
       lms.card_number,
       lms.properties_data,
       lms.transaction_date

from
    agg_item
left join
    txn
on agg_item.transaction_id = txn.transaction_id
left join
    ecom
on  agg_item.transaction_id = ecom.transaction_id
left join
    lms
on  agg_item.transaction_id = lms.transaction_id



     
     


     