----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_1c_fgl_css_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT='2023-07-26' --hivevar NEW_BATCH_DT='2023-08-30'
----------------------------------------------------------------------------------

drop table if exists ${BW}.hz_temp_gc_coupon_test;

create table ${BW}.hz_temp_gc_coupon_test as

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
    transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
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
org.transaction_status,
org.transaction_date
from
    fgl_css_financial_encrypted_raw_plus.retail_transaction as org
where
    transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
and transaction_status = 'COMPLETED'
group by
org.transaction_id,
org.original_transaction_id,
org.transaction_discounted,
org.source_system_code,
org.transaction_status,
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
transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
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
ecom.consignment_code,
ecom.transaction_date
from
    fgl_css_financial_encrypted_raw_plus.retail_transaction_online as ecom
where
    transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
group by
ecom.transaction_id,
ecom.order_number,
ecom.order_timestamp,
ecom.consignment_code,
ecom.transaction_date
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
    case
        when retail_txn_line_item_type_code = 'SALE' then item.quantity
        else item.quantity * -1
    end as quantity,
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
    case when item.is_merchandised then 'Y' else 'N' end as is_merchandised,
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
    item.transaction_date,
    COUNT(distinct item.actual_entry_price) over (partition by -- Only when actual entry prices are different then 2+ else 1
        item.transaction_id,
        item.retail_txn_line_item_type_code,
        item.item_number,
        item.upc_number,
        item.item_usage_code,
        item.item_non_merchandise_code,
        item.transaction_date) as row_count
from
    fgl_css_financial_encrypted_raw_plus.retail_txn_line_item as item
where
        transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    and
      voided_flag is false
group by
    item.transaction_line_item_uid,
    item.actual_entry_price,
    item.discount_amount,
    item.item_uid,
    item.item_number,
    item.retail_txn_line_item_type_code,
    item.hierarchy_id,
    item.hierarchy_level,
    case
        when retail_txn_line_item_type_code = 'SALE' then item.quantity
        else item.quantity * -1
    end,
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
    case when item.is_merchandised then 'Y' else 'N' end,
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

        ),


agg_item as (
select
    item.transaction_id,
    item.retail_txn_line_item_type_code,
    item.item_number,
    item.upc_number,
    item.item_usage_code,
    item.is_merchandised,
    item.item_non_merchandise_code,

    round(abs(sum(item.actual_entry_price)/sum(item.quantity)), 3) as actual_entry_price,
    coalesce(avg(item.discount_amount), 0.0) as discount_amount,
    round(avg(item.regular_unit_price), 2) as regular_unit_price,
    sum(item.quantity) as quantity,
    round(avg(item.cost), 2) as cost,
    item.transaction_date
from
     item
where row_count > 1
group by
    item.transaction_id,
    item.retail_txn_line_item_type_code,
    item.item_number,
    item.upc_number,
    item.item_usage_code,
    item.is_merchandised,
    item.item_non_merchandise_code,
    item.transaction_date
union all
select
    item.transaction_id,
    item.retail_txn_line_item_type_code,
    item.item_number,
    item.upc_number,
    item.item_usage_code,
    item.is_merchandised,
    item.item_non_merchandise_code,

    round(avg(item.actual_entry_price),3) as actual_entry_price,
    coalesce(avg(item.discount_amount), 0.0) as discount_amount,
    round(avg(item.regular_unit_price), 2) as regular_unit_price,
    sum(item.quantity) as quantity,
    round(avg(item.cost), 2) as cost,
    item.transaction_date
from
     item
where row_count = 1
group by
    item.transaction_id,
    item.retail_txn_line_item_type_code,
    item.item_number,
    item.upc_number,
    item.item_usage_code,
    item.is_merchandised,
    item.item_non_merchandise_code,
    item.transaction_date
),

ecom_org as (
    select
        rt.transaction_id,
        rt.original_transaction_id,
        rt.transaction_date,
        ecom.order_number,
        ecom.consignment_code,
        ecom.order_timestamp
    from
    (
    select
        transaction_id,
        original_transaction_id,
        transaction_date
    from
    fgl_css_financial_encrypted_raw_plus.retail_transaction
    where
        original_transaction_id is not null

    and
        transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    group by
        transaction_id,
        original_transaction_id,
        transaction_date
        )as rt
    inner join (
    select
    ecom.transaction_id,
    ecom.order_number,
    ecom.order_timestamp,
    ecom.consignment_code,
    ecom.transaction_date
    from
        fgl_css_financial_encrypted_raw_plus.retail_transaction_online as ecom
    where
        transaction_date between date_sub('${LAST_BATCH_DT}', 30) and  '${NEW_BATCH_DT}'
    and
        order_timestamp is not null
    group by
    ecom.transaction_id,
    ecom.order_number,
    ecom.order_timestamp,
    ecom.consignment_code,
    ecom.transaction_date
    ) as ecom
    on rt.original_transaction_id = ecom.transaction_id
),

gift_redeem_details as (
    select 
        transaction_date,
        transaction_id,
        max(gift_card_redeem_flag) as gift_card_redeem_flag,
        collect_list(gift_card_redeem_detail) as gift_card_redeem_details
    from
        (
        select
            gift.transaction_date,
            tender.transaction_id,
            case
                when tender.tender_code = "GIFT_CARD" then "Y"
                else "N"
            end as gift_card_redeem_flag, 
            case 
                when tender.tender_code = "GIFT_CARD" then 
                    map(
                        "tender_uid", gift.tender_transaction_uid,
                        "amount_spent", cast(tender.tender_amount as decimal(5, 2)),
                        "remaining_balance", cast(gift.remaining_balance as decimal(5, 2)),
--                      "authorization_num", gift.authorization_code,
                        "card_entry_method", gift.card_entry_method_type
                    )
            end as gift_card_redeem_detail
        from 
            (
            select tender_transaction_uid, transaction_date, authorization_code, remaining_balance, card_entry_method_type
            from fgl_css_financial_encrypted_raw_plus.txn_tender_gift_card
            where transaction_date between '2023-10-01' and '2023-10-31'
            and authorization_code is not null
            ) gift
        join 
            (
            select tender_transaction_uid, tender_amount, transaction_id, transaction_date, tender_code
            from fgl_css_financial_encrypted_raw_plus.txn_tender
            where transaction_date between '2023-10-01' and '2023-10-31'
            and tender_code = "GIFT_CARD"
            and tender_amount > 0
            ) tender
        on gift.tender_transaction_uid = tender.tender_transaction_uid
        and gift.transaction_date = tender.transaction_date
        ) gift_tender
    group by transaction_date, transaction_id
),

gift_purchase_details as (
    select 
        transaction_date,
        transaction_id,
        max(gift_card_purchase_flag) as gift_card_purchase_flag,
        collect_list(gift_card_purchase_detail) as gift_card_purchase_details
    from 
        (
        select 
            transaction_id, 
            transaction_date,
            "Y" as gift_card_purchase_flag,
            map (
                "gift_card_num", gift_card_nr,
                "init_balance", cast(gift_card_init_balance as decimal(5, 2)),
--              "authorization_num", gift_card_auth_code,
                "card_upc_number", card_upc_number,
                "card_entry_method_type", card_entry_method_type
            ) as gift_card_purchase_detail
        from fgl_css_financial_encrypted_raw_plus.retail_txn_line_item
        where transaction_date between '2023-10-01' and '2023-10-31'
        and item_usage_code = "GIFT_CARD"
        ) gift_purchase
    group by transaction_date, transaction_id
),

coupon_info as (
    select transaction_id, transaction_date,
    case when coupon.coupon_code is not null then "Y" when coupon.coupon_code is null then "N" end as coupon_flag,
    collect_set(str_to_map(concat_ws(',',concat_ws(':','coupon_code',cast(coupon.coupon_code as string)), concat_ws(':','txn_applied_coupon_uid',cast(coupon.txn_applied_coupon_uid as string))))) as coupon_detail
    from fgl_css_financial_encrypted_raw_plus.txn_applied_coupon as coupon
    where transaction_date between '2023-10-01' and '2023-10-31'
    group by transaction_id, transaction_date, case when coupon.coupon_code is not null then "Y" when coupon.coupon_code is null then "N" end
)


select
    txn.retail_store_number,
    agg_item.transaction_id,
    txn.transaction_number,

    org_txn.original_transaction_id,

    coalesce(ecom.order_number, ecom_org.order_number) as order_number,
    coalesce(ecom.order_timestamp, ecom_org.order_timestamp) as order_timestamp,
    coalesce(ecom.consignment_code, ecom_org.consignment_code) as consignment_code,

    txn.begin_timestamp,
    txn.lane_number,
    txn.operator_id,
    txn.transaction_type_code,
    txn.fulfillment_system_code,

    agg_item.retail_txn_line_item_type_code,
    collect_set(agg_item.retail_txn_line_item_type_code) over (partition by agg_item.transaction_id, agg_item.transaction_date) as check_type,
    agg_item.item_number,
    agg_item.upc_number,
    agg_item.item_usage_code,
    agg_item.is_merchandised,
    agg_item.item_non_merchandise_code,
    agg_item.actual_entry_price,
    agg_item.regular_unit_price,
    agg_item.quantity,
    agg_item.cost,
    agg_item.discount_amount,
    round(agg_item.actual_entry_price * agg_item.quantity, 2) as sales,

    lms.card_number,
    lms.properties_data,
    
    case
        when gift_redeem_details.gift_card_redeem_flag is not null then gift_redeem_details.gift_card_redeem_flag
        else "N"
    end as gift_card_redeem_flag,
    gift_redeem_details.gift_card_redeem_details,
    case
        when gift_purchase_details.gift_card_purchase_flag is not null then gift_purchase_details.gift_card_purchase_flag
        else "N"
    end as gift_card_purchase_flag,
    gift_purchase_details.gift_card_purchase_details,
    
    case 
        when coupon_info.coupon_flag = "Y" then "Y"
        else "N"
    end as coupon_flag,
    case 
        when coupon_info.coupon_flag = "Y" then coupon_detail
        else null
    end as coupon_detail,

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
left join
    ecom_org
on  agg_item.transaction_id = ecom_org.transaction_id
left join
    gift_redeem_details
on agg_item.transaction_id = gift_redeem_details.transaction_id
left join
    gift_purchase_details
on agg_item.transaction_id = gift_purchase_details.transaction_id
left join
    coupon_info
on agg_item.transaction_id = coupon_info.transaction_id
;


----------------- Prepare for CIA -------------------------------
--
--
drop view if exists ${BW}.hz_temp_gc_coupon_view_test;

create view ${BW}.hz_temp_gc_coupon_view_test as
with main_t as (
select
main.retail_store_number as store_num,
main.transaction_id,
cast(cast(main.transaction_number as bigint) as string) as transaction_no,
main.original_transaction_id,
main.order_number as ecomm_order_id,
case when main.retail_store_number in ('484','494','6997')  then 'Y' else 'N' end as ecomm_store_flag,
main.order_timestamp,
main.consignment_code,
main.begin_timestamp,
main.lane_number as register_num,
cast(cast(main.operator_id as bigint) as string) as cashier_no,
case
    when size(sort_array(main.check_type)) = 1 and concat_ws("|", sort_array(main.check_type)) = concat_ws("|", array('SALE')) then 'SALE'
    when size(sort_array(main.check_type)) = 1 and concat_ws("|", sort_array(main.check_type)) = concat_ws("|", array('RETURN')) then 'RETURN'
    when size(sort_array(main.check_type)) = 2 and concat_ws("|", sort_array(main.check_type))  = concat_ws("|", array('RETURN', 'SALE'))  then 'EXCHANGE'
    else 'SALE' end as check_type,
case when main.retail_store_number in ('484','494','6997')  then main.order_number
    when  main.order_number is not null then main.order_number
    else main.transaction_number end as pos_str,
main.transaction_type_code,
main.fulfillment_system_code,
main.retail_txn_line_item_type_code,
main.item_number,
main.upc_number,
main.actual_entry_price,
main.regular_unit_price,
main.quantity,
main.cost,
main.discount_amount,
main.sales,
main.card_number,
main.properties_data,
main.item_usage_code,
main.is_merchandised,
main.item_non_merchandise_code,
main.transaction_date,
main.gift_card_redeem_flag,
main.gift_card_redeem_details,
main.gift_card_purchase_flag,
main.gift_card_purchase_details,
main.coupon_flag,
main.coupon_detail,
CASE
    WHEN main.sales < 0  THEN 'N'
    WHEN main.sales > 0  THEN 'P'
    WHEN main.sales = 0  THEN 'Z'
    ELSE 'U' END AS check_flag
from
    ${BW}.prd_css_pos_detail_tmp as main
    ),

stg_t as (
select
store_num,
transaction_id,
transaction_no,
original_transaction_id,
ecomm_order_id,
ecomm_store_flag,
order_timestamp,
consignment_code,
begin_timestamp,
register_num,
cashier_no,
check_type,
pos_str,
transaction_type_code,
fulfillment_system_code,
retail_txn_line_item_type_code,
item_number,
upc_number,
actual_entry_price,
regular_unit_price,
quantity,
cost,
discount_amount,
sales,
card_number,
properties_data,
item_usage_code,
is_merchandised,
item_non_merchandise_code,
transaction_date,
check_flag,
collect_set(check_flag) over (partition by transaction_id, transaction_date) as check_array,
gift_card_redeem_flag,
gift_card_redeem_details,
gift_card_purchase_flag,
gift_card_purchase_details,
coupon_flag,
coupon_detail
from main_t
    )

select
    store_num,
    transaction_id,
    transaction_no,
    original_transaction_id,
    ecomm_order_id,
    ecomm_store_flag,
    order_timestamp,
    consignment_code,
    begin_timestamp,
    register_num,
    cashier_no,
    check_type,
    pos_str,
    transaction_type_code,
    fulfillment_system_code,
    retail_txn_line_item_type_code,
    item_number,
    upc_number,
    actual_entry_price,
    regular_unit_price,
    quantity,
    cost,
    discount_amount,
    sales,
    card_number,
    properties_data,
    item_usage_code,
    is_merchandised,
    item_non_merchandise_code,
    transaction_date,
    check_flag,
    check_array,
    array_contains(check_array, "P") and array_contains(check_array, "N") as exchange_flag,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail,
    case
        when check_flag='N' then 0
        else sales end as exchange_sales
from stg_t


------------------------prdupcee------------------

-- DROP TABLE IF EXISTS ${BW}.prd_d_prdupcee_org;
-- create table ${BW}.prd_d_prdupcee_org as
-- select  *
-- from (select *,
--     max(partition_batch_ts)  OVER (PARTITION BY prd_upc, prd_lvl_child) as max_pdate
--     from fgl_pmm_unencrypted_raw.prdupcee) a
-- where a.max_pdate = partition_batch_ts
--     ;

-------------------------Product dim table-------------------------

-- DROP TABLE IF EXISTS ${BW}.ay_fgl_product_current_dim;
-- create table ${BW}.ay_fgl_product_current_dim as
-- select
-- distinct
-- cast(sku_src_sys_id as string) as pid,
-- regexp_replace(trim(sku_num), '^0+', '') as product_number ,
-- regexp_replace(trim(division_num), '^0+', '') as DIVISION_CD,
-- regexp_replace(trim(department_num), '^0+', '') as LOB_CD,
-- regexp_replace(trim(sub_department_num), '^0+', '') as SUB_LOB_CD,
-- regexp_replace(trim(class_num), '^0+', '') as CATEGORY_CD,
-- regexp_replace(trim(sub_class_num), '^0+', '') as SUBCATEGORY_CD,
-- regexp_replace(trim(style_num), '^0+', '') as FINELINE_CD,
-- brand_nm as BRAND_NAME,
--
-- cast(prim_upc_cd as string) as prd_upc,
-- '' as upc_type,
-- brand_type_nm as SUB_BRAND_NAME
--
-- from eim_unencrypted.base_fgl_product_dim
-- where
-- record_current_ind = 1   ;
