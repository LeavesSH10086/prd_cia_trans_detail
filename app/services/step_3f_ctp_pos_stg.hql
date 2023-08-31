----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_3f_ctp_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2023-08-20 --hivevar END_DT=2023-08-29
----------------------------------------------------------------------------------

drop table if exists ${BW}.prd_ctp_pos_detail_ctfs_hash_tokens;

create table ${BW}.prd_ctp_pos_detail_ctfs_hash_tokens
as
with ctfs as (
select
    ctfs_banner,
    ctfs_trans_dt,
    cia_store_num,
    terminal_id,
    auth_id_rsp,
    ctfs_seq_num,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs
from
    ${BW}.prd_ctfs_stg_ctp_detail
    --${BW}.ylu_ctfs_stg_ctp_detail
where ctfs_trans_dt between '${START_DT}' and '${END_DT}'
),

pos_setup as (
select
    banner,
    p_banner,
    store_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    product_num,
    p_trans_monthid,
    lms_transaction_id,
    auth_num,
    ctfs_sequence_number,
    order_cancel_ind,
    quantity,
    price,
    sales,
    cost,
    gas_flag,
    deal_num,
    deal_year,
    transaction_unit_price_amt,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa
from
    ${BW}.prd_ctp_pos_detail
    --${BW}.ylu_ctp_pos_detail
where p_banner in ('CTP', 'HUS') and transaction_date between '${START_DT}' and '${END_DT}'
)

select
    pos_setup.banner,
    pos_setup.p_banner,
    pos_setup.store_num,
    pos_setup.pos_transaction_id,
    pos_setup.register_num,
    pos_setup.transaction_date,
    pos_setup.ecomm_flag,
    pos_setup.ecomm_order_id,
    pos_setup.product_num,
    pos_setup.p_trans_monthid,
    pos_setup.lms_transaction_id,
    pos_setup.auth_num,
    pos_setup.ctfs_sequence_number,
    pos_setup.order_cancel_ind,
    pos_setup.quantity,
    pos_setup.price,
    pos_setup.sales,
    pos_setup.cost,
    pos_setup.gas_flag,
    pos_setup.deal_num,
    pos_setup.deal_year,
    pos_setup.transaction_unit_price_amt,
    pos_setup.store_name,
    pos_setup.store_province,
    pos_setup.store_city,
    pos_setup.store_status,
    pos_setup.store_postal_code,
    pos_setup.store_fsa,
    ctfs.ctfs_banner,
    ctfs.ctfs_trans_dt,
    ctfs.cia_store_num,
    ctfs.auth_id_rsp,
    ctfs.ctfs_seq_num,
    --ctfs.tender_details,
    ctfs.tokens,
    ctfs.lms_transaction_hash_ctfs

from pos_setup
left join ctfs
on ctfs.ctfs_banner = pos_setup.p_banner
and ctfs.ctfs_trans_dt = pos_setup.transaction_date
and ctfs.cia_store_num = pos_setup.store_num
and ctfs.auth_id_rsp = pos_setup.auth_num
and ctfs.ctfs_seq_num = pos_setup.ctfs_sequence_number


