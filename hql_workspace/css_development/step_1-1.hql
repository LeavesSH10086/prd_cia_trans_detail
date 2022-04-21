
create table bw_customer_analytics2.ay_css_pos_detail_v1 as

with txn as (
select
    txn.transaction_id,
    txn.transaction_number,
    txn.retail_store_number,
    txn.transaction_code,
    txn.lane_number,
    txn.begin_timestamp,
    txn.operator_id,
    txn.transaction_type_code,
    txn.fulfillment_system_code
from
    fgl_css_financial_encrypted_raw_plus.transaction as txn
where
    transaction_date between '2022-03-07' and '2022-03-07'
group by
    txn.transaction_id,
    txn.transaction_number,
    txn.retail_store_number,
    txn.transaction_code,
    txn.lane_number,
    txn.begin_timestamp,
    txn.operator_id,
    txn.transaction_type_code,
    txn.fulfillment_system_code
),

org_txn as (
select
org.transaction_id,
org.original_transaction_id,
org.transaction_discounted,
org.source_system_code,
org.transaction_date
from
    fgl_css_financial_encrypted_raw_plus.retail_transaction as org
where
    transaction_date between '2022-03-07' and '2022-03-07'
group by
org.transaction_id,
org.original_transaction_id,
org.transaction_discounted,
org.source_system_code,
org.transaction_date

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
transaction_date between '2022-03-07' and '2022-03-07'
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
    transaction_date between '2022-03-07' and '2022-03-07'
group by
ecom.transaction_id,
ecom.order_number,
ecom.order_timestamp,
ecom.consignment_code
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
    case
        when retail_txn_line_item_type_code = 'SALE' then sum(item.quantity)
        else sum(item.quantity * -1)
    end as quantity,
    round(avg(item.cost), 2) as cost,
    item.transaction_date
from
    (select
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
    item.final_sale_code,
    item.transaction_date
from
    fgl_css_financial_encrypted_raw_plus.retail_txn_line_item as item
where
    transaction_date between '2022-03-07' and '2022-03-07'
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
    item.final_sale_code,
    item.transaction_date) as item
group by
    item.transaction_id,
    item.retail_txn_line_item_type_code,
    item.item_number,
    item.upc_number,
    item.transaction_date

)


select
    txn.retail_store_number,
    agg_item.transaction_id,
    txn.transaction_number,

    org_txn.original_transaction_id,

    ecom.order_number,
    ecom.order_timestamp,
    ecom.consignment_code,

    txn.begin_timestamp,
    txn.lane_number,
    txn.operator_id,
    txn.transaction_type_code,
    txn.fulfillment_system_code,

    agg_item.retail_txn_line_item_type_code,
    agg_item.item_number,
    agg_item.upc_number,
    agg_item.actual_entry_price,
    agg_item.regular_unit_price,
    agg_item.quantity,
    agg_item.cost,
    agg_item.discount_amount,
    round(agg_item.actual_entry_price * agg_item.quantity, 2) as sales,

    lms.card_number,
    lms.properties_data,

    agg_item.transaction_date

from
    agg_item
left join
    txn
on agg_item.transaction_id = txn.transaction_id
left join
    org_txn
on agg_item.transaction_id = org_txn.transaction_id
left join
    ecom
on  agg_item.transaction_id = ecom.transaction_id
left join
    lms
on  agg_item.transaction_id = lms.transaction_id

;





SELECT 
distinct base_organization_unit_dim.sbu_cd, base_organization_unit_dim.organization_unit_status_cd,
	    case when base_organization_unit_dim.banner_cd = 'MKS' then 'MRK'
	         when base_organization_unit_dim.banner_cd = 'SC' then 'SPC'
	         else base_organization_unit_dim.banner_cd end as bnr,
	    case when base_organization_unit_dim.banner_cd = 'MKS' and base_organization_unit_dim.geographic_region_nm like 'Quebec%' then 'Lequipeur'
	         when base_organization_unit_dim.banner_cd = 'MKS' then 'MRK'
	         when base_organization_unit_dim.banner_cd = 'SC' then 'SPC'
	         else base_organization_unit_dim.banner_cd end as banner_final,
	    case when  base_organization_unit_dim.organization_unit_num like 'M%' then cast(substr(base_organization_unit_dim.organization_unit_num, 2,3) as int)
	         else cast(base_organization_unit_dim.organization_unit_num as int)
	         end as org_store_num
	    , base_organization_unit_dim.organization_unit_num,base_organization_unit_dim.organization_unit_nm, base_organization_unit_dim.geographic_region_nm
	FROM eim_unencrypted.base_organization_unit_dim
	WHERE base_organization_unit_dim.record_current_ind = 1
	-- and organization_unit_status_cd = 'A'
	and base_organization_unit_dim.organization_unit_type_id = 11
	and base_organization_unit_dim.banner_cd in ('CTR','CTP','SC','MKS','ATM')





