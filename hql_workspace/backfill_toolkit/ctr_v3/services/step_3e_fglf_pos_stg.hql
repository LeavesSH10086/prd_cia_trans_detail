
----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_3e_fglf_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2023-08-20 --hivevar END_DT=2023-08-29
----------------------------------------------------------------------------------

drop table if exists ${BW}.prd_fglf_pos_detail_ctfs_hash_tokens;

create table ${BW}.prd_fglf_pos_detail_ctfs_hash_tokens
as
with pos_detail as (
select
    barcode,
    item_id,
    store_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    cast(transtime as int) as transaction_time,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    cost,
    lms_transaction_id,
    p_trans_monthid,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales
    from
        ${BW}.prd_v_fglf_pos_detail
        --${BW}.ylu_v_fglf_pos_detail
    where transaction_date >= '${START_DT}'
    and transaction_date <= '${END_DT}'
),

ctfs as (
select
    ctfs_banner,
    ctfs_trans_dt,
    cia_store_num,
    ctfs_register_no,
    ctfs_tran_no,
    ctfs_store_num,
    isf_flag,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    cast(cast(ctfs_store_num as int) as string) as ctfs_store_num_new
from
    ${BW}.prd_ctfs_stg_fglf_detail
    --${BW}.ylu_ctfs_stg_fglf_detail
where ctfs_banner != 'PHL'
),

pos_detail_hash as (
select
    pos_detail.barcode,
    pos_detail.item_id,
    pos_detail.store_num,
    pos_detail.pos_transaction_id,
    pos_detail.register_num,
    pos_detail.transaction_date,
    pos_detail.transaction_time,
    pos_detail.ecomm_flag,
    pos_detail.ecomm_order_id,
    pos_detail.order_cancel_ind,
    pos_detail.quantity,
    pos_detail.price,
    pos_detail.sales,
    pos_detail.transaction_unit_price_amt,
    pos_detail.cost,
    pos_detail.lms_transaction_id,
    pos_detail.p_trans_monthid,
    pos_detail.check_flag,
    pos_detail.check_array,
    pos_detail.exchange_flag,
    pos_detail.exchange_sales,
    -- pos_detail.banner ,
    ctfs.ctfs_banner,
    ctfs.ctfs_store_num_new,
    ctfs.ctfs_trans_dt,
    ctfs.ctfs_register_no,
    ctfs.ctfs_tran_no,
    --ctfs.tender_details,
    ctfs.tokens,
    ctfs.lms_transaction_hash_ctfs
from pos_detail
left join ctfs
on
-- pos_detail_banner.banner = ctfs.ctfs_banner
-- and
pos_detail.transaction_date = ctfs.ctfs_trans_dt
and pos_detail.store_num = ctfs.ctfs_store_num_new
and substr(pos_detail.pos_transaction_id[0],-5,5) = ctfs.ctfs_tran_no
and substr(pos_detail.register_num,-3,3) = ctfs.ctfs_register_no
)

select
    barcode,
    item_id,
    store_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    transaction_time,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    quantity,
    price,
    sales,
    transaction_unit_price_amt,
    cost,
    lms_transaction_id,
    p_trans_monthid,
    check_flag,
    check_array,
    exchange_flag,
    exchange_sales,
    --banner ,
    ctfs_banner,
    ctfs_store_num_new,
    ctfs_trans_dt,
    ctfs_register_no,
    ctfs_tran_no,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs
from pos_detail_hash