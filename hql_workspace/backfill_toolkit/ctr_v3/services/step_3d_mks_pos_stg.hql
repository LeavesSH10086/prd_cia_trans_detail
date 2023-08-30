----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_3d_mks_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2023-08-20 --hivevar END_DT=2023-08-29
----------------------------------------------------------------------------------

drop table  if exists ${BW}.prd_marks_pos_detail_ctfs_hash_tokens;

create table  ${BW}.prd_marks_pos_detail_ctfs_hash_tokens
as
with non_ecomm as (
select
    'in-store' as txn_type,
    pos.banner,
    pos.p_banner,
    pos.store_num,
    pos.product_num,
    pos.pos_transaction_id,
    pos.register_num,
    pos.transaction_date,
    pos.ecomm_flag,
    pos.ecomm_order_id,
    pos.order_cancel_ind,
    pos.store_name,
    pos.store_province,
    pos.store_city,
    pos.store_status,
    pos.store_postal_code,
    pos.store_fsa,
    pos.quantity,
    pos.price,
    pos.sales,
    pos.transaction_unit_price_amt,
    pos.lms_transaction_id,
    pos.p_trans_monthid,
    pos.transaction_time,
    pos.cost,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    --coalesce(mks1.tender_details, mks2.tender_details) as tender_details,
    coalesce(mks1.tokens, mks2.tokens) as tokens,
    coalesce(mks1.lms_transaction_hash_ctfs, mks2.lms_transaction_hash_ctfs) as lms_transaction_hash_ctfs,
    coalesce(mks1.ctfs_banner,mks2.ctfs_banner) as ctfs_banner,
    cast(coalesce(mks1.cia_store_num,mks2.cia_store_num) as int) as cia_store_num,
    coalesce(mks1.pos_trans_num,mks2.pos_trans_num) as pos_trans_num,
    coalesce(mks1.ctfs_trans_dt,mks2.ctfs_trans_dt) as ctfs_trans_dt,
    coalesce(mks1.hybris_order_nbr, mks2.hybris_order_nbr) as hybris_order_nbr
from (
select
    banner,
    p_banner,
    store_num,
    product_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    lms_transaction_id,
    p_trans_monthid,
    transaction_time,
    cost,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales
from
    ${BW}.prd_stg_mks_pos_detail
    --${BW}.ylu_stg_mks_pos_detail
where ecomm_flag != 'Y' and store_num != '6344'
and transaction_date between '${START_DT}' and '${END_DT}'
) pos
left join
(select
    ctfs_banner,
    cia_store_num,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs
from
    ${BW}.prd_ctfs_stg_marks_detail
    --${BW}.ylu_ctfs_stg_marks_detail
where hybris_order_nbr ='NA' and ctfs_ecomm_flag[0] != 'Y'
and ctfs_trans_dt between '${START_DT}' and '${END_DT}') mks1
on pos.banner = mks1.ctfs_banner
and pos.store_num = mks1.cia_store_num
and pos.transaction_date = mks1.ctfs_trans_dt
and pos.pos_transaction_id = mks1.pos_trans_num
left join
(select
    ctfs_banner,
    cia_store_num,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    lms_transaction_id
from
    ${BW}.prd_ctfs_stg_marks_detail
    --${BW}.ylu_ctfs_stg_marks_detail
where hybris_order_nbr ='NA' and ctfs_ecomm_flag[0] != 'Y'
and ctfs_trans_dt between '${START_DT}' and '${END_DT}'
) mks2
on pos.banner = mks2.ctfs_banner
and pos.store_num = mks2.cia_store_num
and pos.transaction_date = mks2.ctfs_trans_dt
and substr(pos.pos_transaction_id, -5,5) = substr(mks2.pos_trans_num, -5,5)
and pos.lms_transaction_id = mks2.lms_transaction_id
),
ecomm_initial as (
select
    'ecomm initial purchase' as txn_type,
    pos.banner,
    pos.p_banner,
    pos.store_num,
    pos.product_num,
    pos.pos_transaction_id,
    pos.register_num,
    pos.transaction_date,
    pos.ecomm_flag,
    pos.ecomm_order_id,
    pos.order_cancel_ind,
    pos.store_name,
    pos.store_province,
    pos.store_city,
    pos.store_status,
    pos.store_postal_code,
    pos.store_fsa,
    pos.quantity,
    pos.price,
    pos.sales,
    pos.transaction_unit_price_amt,
    pos.lms_transaction_id,
    pos.p_trans_monthid,
    pos.transaction_time,
    pos.cost,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    --ctfs.tender_details,
    ctfs.tokens,
    ctfs.lms_transaction_hash_ctfs,
    ctfs.ctfs_banner,
    ctfs.cia_store_num ,
    ctfs.pos_trans_num,
    ctfs.ctfs_trans_dt,
    ctfs.hybris_order_nbr
from (
select
    banner,
    p_banner,
    store_num,
    product_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    lms_transaction_id,
    p_trans_monthid,
    transaction_time,
    cost,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales
from
    ${BW}.prd_stg_mks_pos_detail
    --${BW}.ylu_stg_mks_pos_detail

where ecomm_flag = 'Y'
and store_num = '6344'
and quantity>=0 and sales >=0
and transaction_date between '${START_DT}' and '${END_DT}'
) pos
left join
(select
    ctfs_banner,
    cia_store_num,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs
from
    ${BW}.prd_ctfs_stg_marks_detail
    --${BW}.ylu_ctfs_stg_marks_detail
where hybris_order_nbr !='NA' and cia_store_num = '6344'
and ctfs_ecomm_flag[0] = 'Y'
and online_purchase_only_ind[0] = 'Y'
and ecomm_rn_cnt[0] = 1
and ctfs_trans_dt between '${START_DT}' and '${END_DT}'
) ctfs
on pos.banner = ctfs.ctfs_banner
and regexp_replace(pos.ecomm_order_id, '^0*', '') = regexp_replace(ctfs.hybris_order_nbr, '^0*', '')
),

ecomm_return as (
select
    'ecomm return' as txn_type,
    pos.banner,
    pos.p_banner,
    pos.store_num,
    pos.product_num,
    pos.pos_transaction_id,
    pos.register_num,
    pos.transaction_date,
    pos.ecomm_flag,
    pos.ecomm_order_id,
    pos.order_cancel_ind,
    pos.store_name,
    pos.store_province,
    pos.store_city,
    pos.store_status,
    pos.store_postal_code,
    pos.store_fsa,
    pos.quantity,
    pos.price,
    pos.sales,
    pos.transaction_unit_price_amt,
    pos.lms_transaction_id,
    pos.p_trans_monthid,
    pos.transaction_time,
    pos.cost,
    pos.check_flag,
    pos.check_array,
    pos.exchange_flag,
    pos.exchange_sales,
    --ctfs.tender_details,
    ctfs.tokens,
    ctfs.lms_transaction_hash_ctfs,
    ctfs.ctfs_banner,
    ctfs.cia_store_num ,
    ctfs.pos_trans_num,
    ctfs.ctfs_trans_dt,
    ctfs.hybris_order_nbr
from (
select
    banner,
    p_banner,
    store_num,
    product_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    lms_transaction_id,
    p_trans_monthid,
    transaction_time,
    cost,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales
from
    ${BW}.prd_stg_mks_pos_detail
    --${BW}.ylu_stg_mks_pos_detail
where
ecomm_flag = 'Y'
and store_num = '6344'
and !(quantity>=0 and sales >=0)
-- and quantity < 0 and sales < 0
and transaction_date between '${START_DT}' and '${END_DT}'
) pos
left join
(select
    ctfs_banner,
    cia_store_num,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs
from
    ${BW}.prd_ctfs_stg_marks_detail
    --${BW}.ylu_ctfs_stg_marks_detail
where hybris_order_nbr !='NA'
and ctfs_ecomm_flag[0] = 'Y'
and online_purchase_only_ind[0] = 'N'
and ctfs_trans_dt between '${START_DT}' and '${END_DT}'
) ctfs
on pos.banner = ctfs.ctfs_banner
and regexp_replace(pos.ecomm_order_id, '^0*', '') = regexp_replace(ctfs.hybris_order_nbr, '^0*', '')
and pos.transaction_date = ctfs.ctfs_trans_dt
),

final as (
select
    txn_type,
    banner,
    p_banner,
    store_num,
    product_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    lms_transaction_id,
    p_trans_monthid,
    transaction_time,
    cost,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner,
    cia_store_num ,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr
from non_ecomm
union all
select
    txn_type,
    banner,
    p_banner,
    store_num,
    product_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    lms_transaction_id,
    p_trans_monthid,
    transaction_time,
    cost,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner,
    cia_store_num ,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr
from ecomm_initial
union all
select
    txn_type,
    banner,
    p_banner,
    store_num,
    product_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    lms_transaction_id,
    p_trans_monthid,
    transaction_time,
    cost,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner,
    cia_store_num ,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr
from ecomm_return
)

select
    txn_type,
    banner,
    p_banner,
    store_num,
    product_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    lms_transaction_id,
    p_trans_monthid,
    transaction_time,
    cost,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    ctfs_banner,
    cia_store_num ,
    pos_trans_num,
    ctfs_trans_dt,
    hybris_order_nbr
from final
;
