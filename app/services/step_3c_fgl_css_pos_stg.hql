----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_3c_fgl_css_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2023-08-20 --hivevar NEW_BATCH_DT=2023-08-29
----------------------------------------------------------------------------------
drop table if exists ${BW}.hz_temp_gc_coupon_ctfs_hash_tokens;

create table ${BW}.hz_temp_gc_coupon_ctfs_hash_tokens
as
with fgl_banner_store_list as (
select distinct banner_cd, store_num from bw_customer_analytics_preprod.prd_store_lookup
where banner_cd in ('PHL','SPC', 'ATM')
order by store_num
),

pos_banner as (
select
    fgl_banner_store_list.banner_cd as banner,
    pos.store_num,
    pos.transaction_id,
    pos.transaction_no,
    pos.original_transaction_id,
    pos.ecomm_order_id,
    pos.ecomm_store_flag,
    pos.order_timestamp,
    pos.consignment_code,
    pos.begin_timestamp,
    pos.register_num,
    pos.cashier_no,
    pos.check_type,
    pos.pos_str,
    pos.transaction_type_code,
    pos.fulfillment_system_code,
    pos.retail_txn_line_item_type_code,
    pos.item_number,
    pos.upc_number,
    pos.actual_entry_price,
    pos.regular_unit_price,
    pos.quantity,
    pos.cost,
    pos.discount_amount,
    pos.sales,
    pos.card_number,
    pos.properties_data,
    pos.item_usage_code,
    pos.is_merchandised,
    pos.item_non_merchandise_code,
    pos.transaction_date,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    pos.gift_card_redeem_flag,
    pos.gift_card_redeem_details,
    pos.gift_card_purchase_flag,
    pos.gift_card_purchase_details,
    pos.coupon_flag,
    pos.coupon_detail
from
    ${BW}.hz_temp_gc_coupon_view_test pos
    --${BW}.ylu_css_tmp_pos_detail_fgl pos
left join
fgl_banner_store_list
on fgl_banner_store_list.store_num = pos.store_num
),

non_ecomm as (
select
    'in-store' as txn_type,
    pos.banner,
    pos.store_num,
    pos.transaction_id,
    pos.transaction_no,
    pos.original_transaction_id,
    pos.ecomm_order_id,
    pos.ecomm_store_flag,
    pos.order_timestamp,
    pos.consignment_code,
    pos.begin_timestamp,
    pos.register_num,
    pos.cashier_no,
    pos.check_type,
    pos.pos_str,
    pos.transaction_type_code,
    pos.fulfillment_system_code,
    pos.retail_txn_line_item_type_code,
    pos.item_number,
    pos.upc_number,
    pos.actual_entry_price,
    pos.regular_unit_price,
    pos.quantity,
    pos.cost,
    pos.discount_amount,
    pos.sales,
    pos.card_number,
    pos.properties_data,
    pos.item_usage_code,
    pos.is_merchandised,
    pos.item_non_merchandise_code,
    pos.transaction_date,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    pos.gift_card_redeem_flag,
    pos.gift_card_redeem_details,
    pos.gift_card_purchase_flag,
    pos.gift_card_purchase_details,
    pos.coupon_flag,
    pos.coupon_detail,
    --coalesce(fgl.tender_details, phl.tender_details) as tender_details,
    coalesce(fgl.tokens, phl.tokens) as tokens,
    coalesce(fgl.lms_transaction_hash_ctfs, phl.lms_transaction_hash_ctfs) as lms_transaction_hash_ctfs,
    coalesce(fgl.ctfs_banner,phl.ctfs_banner) as ctfs_banner_new,
    cast(coalesce(fgl.cia_store_num,phl.ctfs_store_num) as int) as ctfs_store_num_new,
    coalesce(fgl.ctfs_tran_no,phl.ctfs_tran_no) as ctfs_tran_no_new,
    coalesce(fgl.ctfs_trans_dt,phl.ctfs_trans_dt) as ctfs_trans_dt_new,
    coalesce(fgl.ctfs_register_no,phl.ctfs_register_no) as ctfs_register_no_new,
    fgl.hybris_order_nbr
from (
select
    banner,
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
    exchange_flag,
    exchange_sales,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail
from pos_banner
where banner in ('SPC', 'ATM','PHL') and store_num not in ('494', '484', '6997')
and transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) pos
left join
(select
    ctfs_banner,
    ctfs_store_num,
    ctfs_tran_no,
    ctfs_trans_dt,
    ctfs_register_no,
    'NA' as hybris_order_nbr,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs
from
    ${BW}.prd_ctfs_stg_fglf_detail
    --${BW}.ylu_ctfs_stg_fglf_detail
where ctfs_banner = 'PHL'
and ctfs_trans_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) phl
on pos.banner = phl.ctfs_banner
and pos.store_num = phl.ctfs_store_num
and pos.transaction_no = phl.ctfs_tran_no
and pos.transaction_date = phl.ctfs_trans_dt
and pos.register_num = phl.ctfs_register_no
left join
(
select
     ctfs_banner,
     cia_store_num,
     ctfs_tran_no,
     ctfs_trans_dt,
     ctfs_register_no,
     hybris_order_nbr,
     tender_details,
     tokens,
     lms_transaction_hash_ctfs
from
    ${BW}.prd_ctfs_stg_fgl_detail
    --${BW}.ylu_ctfs_stg_fgl_2022_2023
where ctfs_banner in ('SPC', 'ATM') and hybris_order_nbr ='NA'
and cia_store_num not in ('494', '484')
and ctfs_trans_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) fgl
on pos.banner = fgl.ctfs_banner
and pos.store_num = fgl.cia_store_num
and pos.transaction_no = fgl.ctfs_tran_no
and pos.transaction_date = fgl.ctfs_trans_dt
and pos.register_num = fgl.ctfs_register_no
),

ecomm_initial as (
select
    'ecomm initial purchase' as txn_type,
    pos.banner,
    pos.store_num,
    pos.transaction_id,
    pos.transaction_no,
    pos.original_transaction_id,
    pos.ecomm_order_id,
    pos.ecomm_store_flag,
    pos.order_timestamp,
    pos.consignment_code,
    pos.begin_timestamp,
    pos.register_num,
    pos.cashier_no,
    pos.check_type,
    pos.pos_str,
    pos.transaction_type_code,
    pos.fulfillment_system_code,
    pos.retail_txn_line_item_type_code,
    pos.item_number,
    pos.upc_number,
    pos.actual_entry_price,
    pos.regular_unit_price,
    pos.quantity,
    pos.cost,
    pos.discount_amount,
    pos.sales,
    pos.card_number,
    pos.properties_data,
    pos.item_usage_code,
    pos.is_merchandised,
    pos.item_non_merchandise_code,
    pos.transaction_date,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    pos.gift_card_redeem_flag,
    pos.gift_card_redeem_details,
    pos.gift_card_purchase_flag,
    pos.gift_card_purchase_details,
    pos.coupon_flag,
    pos.coupon_detail,
    --ctfs.tender_details,
    ctfs.tokens,
    ctfs.lms_transaction_hash_ctfs,
    ctfs.ctfs_banner as ctfs_banner_new,
    ctfs.cia_store_num as ctfs_store_num_new,
    ctfs.ctfs_tran_no as ctfs_tran_no_new,
    ctfs.ctfs_trans_dt as ctfs_trans_dt_new,
    ctfs.ctfs_register_no as ctfs_register_no_new,
    ctfs.hybris_order_nbr
from (
select
    banner,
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
    exchange_flag,
    exchange_sales,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail

from pos_banner
where ecomm_order_id is not null
and banner in ('SPC', 'ATM', 'PHL') and store_num in ('494', '484','6997')
and quantity>0
and transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) pos
left join
(select
     ctfs_banner,
     cia_store_num,
     ctfs_tran_no,
     ctfs_trans_dt,
     ctfs_register_no,
     hybris_order_nbr,
     tender_details,
     tokens,
     lms_transaction_hash_ctfs

from
    ${BW}.prd_ctfs_stg_fgl_detail
    --${BW}.ylu_ctfs_stg_fgl_detail
where hybris_order_nbr !='NA' and cia_store_num in ('484', '494','6997')
and ctfs_ecomm_flag[0] = 'Y'
and online_purchase_only_ind[0] = 'Y'
and ecomm_rn_cnt [0]= 1
and ctfs_trans_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) ctfs
on pos.banner = ctfs.ctfs_banner
and regexp_replace(pos.ecomm_order_id, '^0*', '') = regexp_replace(ctfs.hybris_order_nbr, '^0*', '')
),

ecomm_return as (
select
    'ecomm return' as txn_type,
    pos.banner,
    pos.store_num,
    pos.transaction_id,
    pos.transaction_no,
    pos.original_transaction_id,
    pos.ecomm_order_id,
    pos.ecomm_store_flag,
    pos.order_timestamp,
    pos.consignment_code,
    pos.begin_timestamp,
    pos.register_num,
    pos.cashier_no,
    pos.check_type,
    pos.pos_str,
    pos.transaction_type_code,
    pos.fulfillment_system_code,
    pos.retail_txn_line_item_type_code,
    pos.item_number,
    pos.upc_number,
    pos.actual_entry_price,
    pos.regular_unit_price,
    pos.quantity,
    pos.cost,
    pos.discount_amount,
    pos.sales,
    pos.card_number,
    pos.properties_data,
    pos.item_usage_code,
    pos.is_merchandised,
    pos.item_non_merchandise_code,
    pos.transaction_date,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    pos.gift_card_redeem_flag,
    pos.gift_card_redeem_details,
    pos.gift_card_purchase_flag,
    pos.gift_card_purchase_details,
    pos.coupon_flag,
    pos.coupon_detail,
    --ctfs.tender_details,
    ctfs.tokens,
    ctfs.lms_transaction_hash_ctfs,
    ctfs.ctfs_banner as ctfs_banner_new,
    ctfs.cia_store_num as ctfs_store_num_new,
    ctfs.ctfs_tran_no as ctfs_tran_no_new,
    ctfs.ctfs_trans_dt as ctfs_trans_dt_new,
    ctfs.ctfs_register_no as ctfs_register_no_new,
    ctfs.hybris_order_nbr
from (
select
    banner,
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
    exchange_flag,
    exchange_sales,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail

from pos_banner
where ecomm_order_id is not null
and banner in ('SPC', 'ATM', 'PHL')
and store_num in ('494', '484','6997')
and quantity <= 0
and transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) pos
left join
(select 
     ctfs_banner,
     cia_store_num,
     ctfs_tran_no,
     ctfs_trans_dt,
     ctfs_register_no,
     hybris_order_nbr,
     tender_details,
     tokens,
     lms_transaction_hash_ctfs
from
    ${BW}.prd_ctfs_stg_fgl_detail
    --${BW}.ylu_ctfs_stg_fgl_detail
where hybris_order_nbr !='NA'
and ctfs_ecomm_flag[0] = 'Y'
and online_purchase_only_ind[0] = 'N'
and ctfs_trans_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) ctfs
on pos.banner = ctfs.ctfs_banner
and regexp_replace(pos.ecomm_order_id, '^0*', '') = regexp_replace(ctfs.hybris_order_nbr, '^0*', '')
and pos.transaction_date = ctfs.ctfs_trans_dt
),

final as (
select
    txn_type,
    banner,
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
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail
from non_ecomm
union all
select
    txn_type,
    banner,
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
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail
from ecomm_initial
union all
select
    txn_type,
    banner,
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
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail
from ecomm_return
)

select
    txn_type,
    banner,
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
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr,
    gift_card_redeem_flag,
    gift_card_redeem_details,
    gift_card_purchase_flag,
    gift_card_purchase_details,
    coupon_flag,
    coupon_detail
from final
;
