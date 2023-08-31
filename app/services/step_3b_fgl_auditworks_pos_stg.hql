
----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_3b_fgl_auditworks_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2022-01-01 --hivevar NEW_BATCH_DT=2022-03-24
----------------------------------------------------------------------------------

drop table if exists ${BW}.prd_fgl_auditworks_pos_detail_ctfs_hash_tokens;
create table ${BW}.prd_fgl_auditworks_pos_detail_ctfs_hash_tokens
as
with
fgl_banner_store_list as (
select distinct banner_cd, store_num from bw_customer_analytics_preprod.prd_store_lookup
where banner_cd in ('PHL','SPC', 'ATM')
order by store_num
),

pos_banner as (
select
    fgl_banner_store_list.banner_cd as banner,
    case when pos.store_num in ('494', '484', '6997') and sales<=0 then 'Y'
         when pos.store_num not in ('494', '484', '6997') then 'Y'
         else 'N' end as ecomm_return_flag_new,
    pos.store_num,
    pos.transaction_id,
    pos.transaction_no,
    pos.ecomm_order_id,
    pos.ecomm_flag,
    pos.ecomm_store_flag,
    pos.ecomm_return_flag,
    pos.pos_str,
    pos.day_dt,
    pos.p_trans_monthid,
    pos.str_date,
    pos.register_num,
    pos.cashier_no,
    pos.transaction_date,
    pos.pos_transaction_id,
    pos.line_action,
    pos.product_num,
    pos.upc_no,
    pos.transaction_unit_price_amt,
    pos.price,
    pos.partition_batch_ts,
    pos.units,
    pos.sales,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales
from
    bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl pos
    --bw_customer_analytics2.ylu_d_v_tmp_pos_detail_fgl pos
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
    pos.pos_str,
    pos.ecomm_order_id,
    pos.ecomm_return_flag,
    pos.transaction_no,
    pos.day_dt,
    pos.p_trans_monthid,
    pos.str_date,
    pos.register_num,
    pos.cashier_no,
    pos.transaction_date,
    pos.ecomm_flag,
    pos.ecomm_store_flag,
    pos.pos_transaction_id,
    pos.line_action,
    pos.product_num,
    pos.upc_no,
    pos.transaction_unit_price_amt,
    pos.price,
    pos.units,
    pos.sales,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    pos.ecomm_return_flag_new,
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
    ecomm_order_id,
    ecomm_flag,
    ecomm_store_flag,
    ecomm_return_flag,
    pos_str,
    day_dt,
    p_trans_monthid,
    str_date,
    register_num,
    cashier_no,
    transaction_date,
    pos_transaction_id,
    line_action,
    product_num,
    upc_no,
    transaction_unit_price_amt,
    price,
    partition_batch_ts,
    units,
    sales,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    ecomm_return_flag_new

from pos_banner
where
banner in ('SPC', 'ATM','PHL')
and
store_num not in ('494', '484', '6997')
and day_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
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
and
ctfs_trans_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) phl
on pos.banner = phl.ctfs_banner
and pos.store_num = phl.ctfs_store_num
and pos.transaction_no = phl.ctfs_tran_no
and pos.day_dt = phl.ctfs_trans_dt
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
    --${BW}.ylu_ctfs_stg_fgl_detail
where ctfs_banner in ('SPC', 'ATM') and hybris_order_nbr ='NA'
and cia_store_num not in ('494', '484')
and ctfs_trans_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) fgl
on pos.banner = fgl.ctfs_banner
and pos.store_num = fgl.cia_store_num
and pos.transaction_no = fgl.ctfs_tran_no
and pos.day_dt  = fgl.ctfs_trans_dt
and pos.register_num = fgl.ctfs_register_no
),

ecomm_initial as (
select
    'ecomm initial purchase' as txn_type,
    pos.banner,
    pos.store_num,
    pos.transaction_id,
    pos.pos_str,
    pos.ecomm_order_id,
    pos.ecomm_return_flag,
    pos.transaction_no,
    pos.day_dt,
    pos.p_trans_monthid,
    pos.str_date,
    pos.register_num,
    pos.cashier_no,
    pos.transaction_date,
    pos.ecomm_flag,
    pos.ecomm_store_flag,
    pos.pos_transaction_id,
    pos.line_action,
    pos.product_num,
    pos.upc_no,
    pos.transaction_unit_price_amt,
    pos.price,
    pos.units,
    pos.sales,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    pos.ecomm_return_flag_new,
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
    ecomm_order_id,
    ecomm_flag,
    ecomm_store_flag,
    ecomm_return_flag,
    pos_str,
    day_dt,
    p_trans_monthid,
    str_date,
    register_num,
    cashier_no,
    transaction_date,
    pos_transaction_id,
    line_action,
    product_num,
    upc_no,
    transaction_unit_price_amt,
    price,
    partition_batch_ts,
    units,
    sales,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    ecomm_return_flag_new
from pos_banner
where ecomm_order_id is not null
and banner in ('SPC', 'ATM', 'PHL')
and store_num in ('494', '484','6997')
and sales>=0
and day_dt  between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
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
    pos.pos_str,
    pos.ecomm_order_id,
    pos.ecomm_return_flag,
    pos.transaction_no,
    pos.day_dt,
    pos.p_trans_monthid,
    pos.str_date,
    pos.register_num,
    pos.cashier_no,
    pos.transaction_date,
    pos.ecomm_flag,
    pos.ecomm_store_flag,
    pos.pos_transaction_id,
    pos.line_action,
    pos.product_num,
    pos.upc_no,
    pos.transaction_unit_price_amt,
    pos.price,
    pos.units,
    pos.sales,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    pos.ecomm_return_flag_new,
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
    ecomm_order_id,
    ecomm_flag,
    ecomm_store_flag,
    ecomm_return_flag,
    pos_str,
    day_dt,
    p_trans_monthid,
    str_date,
    register_num,
    cashier_no,
    transaction_date,
    pos_transaction_id,
    line_action,
    product_num,
    upc_no,
    transaction_unit_price_amt,
    price,
    partition_batch_ts,
    units,
    sales,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    ecomm_return_flag_new
from pos_banner
where ecomm_order_id is not null
and banner in ('SPC', 'ATM', 'PHL')
and store_num in ('494', '484','6997')
and sales<0
and day_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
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
    bw_customer_analytics2.prd_ctfs_stg_fgl_detail
    --bw_customer_analytics2.ylu_ctfs_stg_fgl_detail
where hybris_order_nbr !='NA'
and ctfs_ecomm_flag[0] = 'Y'
and online_purchase_only_ind[0] = 'N'
and ctfs_trans_dt between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
) ctfs
on pos.banner = ctfs.ctfs_banner
and regexp_replace(pos.ecomm_order_id, '^0*', '') = regexp_replace(ctfs.hybris_order_nbr, '^0*', '')
and pos.day_dt  = ctfs.ctfs_trans_dt
),

final as (
select
    txn_type,
    banner,
    store_num,
    transaction_id,
    pos_str,
    ecomm_order_id,
    ecomm_return_flag,
    transaction_no,
    day_dt,
    p_trans_monthid,
    str_date,
    register_num,
    cashier_no,
    transaction_date,
    ecomm_flag,
    ecomm_store_flag,
    pos_transaction_id,
    line_action,
    product_num,
    upc_no,
    transaction_unit_price_amt,
    price,
    units,
    sales,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    ecomm_return_flag_new,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr
from non_ecomm
union all
select
    txn_type,
    banner,
    store_num,
    transaction_id,
    pos_str,
    ecomm_order_id,
    ecomm_return_flag,
    transaction_no,
    day_dt,
    p_trans_monthid,
    str_date,
    register_num,
    cashier_no,
    transaction_date,
    ecomm_flag,
    ecomm_store_flag,
    pos_transaction_id,
    line_action,
    product_num,
    upc_no,
    transaction_unit_price_amt,
    price,
    units,
    sales,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    ecomm_return_flag_new,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr
from ecomm_initial
union all
select
    txn_type,
    banner,
    store_num,
    transaction_id,
    pos_str,
    ecomm_order_id,
    ecomm_return_flag,
    transaction_no,
    day_dt,
    p_trans_monthid,
    str_date,
    register_num,
    cashier_no,
    transaction_date,
    ecomm_flag,
    ecomm_store_flag,
    pos_transaction_id,
    line_action,
    product_num,
    upc_no,
    transaction_unit_price_amt,
    price,
    units,
    sales,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    ecomm_return_flag_new,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr
from ecomm_return
)

select
    txn_type,
    banner,
    store_num,
    transaction_id,
    pos_str,
    ecomm_order_id,
    ecomm_return_flag,
    transaction_no,
    day_dt,
    p_trans_monthid,
    str_date,
    register_num,
    cashier_no,
    transaction_date,
    ecomm_flag,
    ecomm_store_flag,
    pos_transaction_id,
    line_action,
    product_num,
    upc_no,
    transaction_unit_price_amt,
    price,
    units,
    sales,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    ecomm_return_flag_new,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner_new,
    ctfs_store_num_new,
    ctfs_tran_no_new,
    ctfs_trans_dt_new,
    ctfs_register_no_new,
    hybris_order_nbr
from final
;
