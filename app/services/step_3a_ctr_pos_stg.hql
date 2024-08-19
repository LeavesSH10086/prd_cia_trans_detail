
----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2023-12-05 --hivevar END_DT=2023-12-12  --hivevar ENV=qat
----------------------------------------------------------------------------------

-- drop table if exists  ${BW}.${ENV}_ctr_pos_detail_ctfs_hash_tokens;
drop table if exists  bw_customer_analytics2.hz_epcl_ctr_pos_detail_ctfs_hash_tokens;

-- create table  ${BW}.${ENV}_ctr_pos_detail_ctfs_hash_tokens
create table  bw_customer_analytics2.hz_epcl_ctr_pos_detail_ctfs_hash_tokens
as
with
pty_store_list as (
select distinct store_num from bw_customer_analytics_preprod.prd_store_lookup
where banner_cd = 'PTY'
order by store_num
),

pos as (
select
        a.lms_id,
        a.pos_transaction_id,
        a.loyalty_card_num,
        a.upc,
        a.store_num,
        a.cashier_num,
        a.cashier_register_seq_num,
        a.transdate_str,
        a.op_num_len,
        a.operatorid,
        a.product_number,
        a.transaction_unit_price_amt,
        a.price,
        a.cost,
        a.deal_num,
        a.deal_year,
        a.national_deal_num,
        a.national_deal_year,
        a.ecomm_order_id,
        a.order_cancel_ind,
        a.costar_invoice_num,
        a.ecomm_flag,
        a.quantity,
        a.sales,
        a.check_flag,
        a.transaction_date,
        a.transaction_time,
        a.check_array,
        a.exchange_flag,
        a.exchange_sales,
        regexp_replace(a.store_num, '^0*', '') as store_num_str,
        regexp_replace(substr(cashier_num, -4,4), '^0*', '') as cashier_str_pos,
        regexp_replace(substr(cashier_register_seq_num, -4,4), '^0*', '') as register_id,
        case when regexp_replace(a.ecomm_order_id, '^0*', '') = '' then null else regexp_replace(a.ecomm_order_id, '^0*', '') end as ecomm_order_id_str,
        case when pty_store_list.store_num is not null then 'PTY' else 'CTR' end as banner
from
--      ${BW}.${ENV}_ctr_pos_detail
    bw_customer_analytics2.hz_epcl_ctr_pos_detail
as a
left join pty_store_list
on regexp_replace(a.store_num, '^0*', '') = pty_store_list.store_num

),

instore as (
select
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cashier_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,deal_year,national_deal_num,national_deal_year,
    ecomm_order_id,
    order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_time,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    store_num_str,
    cashier_str_pos,
    register_id,
    ecomm_order_id_str,
    banner,
    cia_store_num,
    cashier_str,
    ctfs_register_id,
    ctfs_trans_dt,
    hybris_order_nbr,
    ctfs_banner
from
(select
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cashier_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,deal_year,national_deal_num,national_deal_year,
    ecomm_order_id,
    order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_time,
    check_array,
    exchange_flag,
    exchange_sales,
    store_num_str,
    cashier_str_pos,
    register_id,
    ecomm_order_id_str,
    banner
from pos
where ecomm_order_id_str is null and
transaction_date between '${START_DT}' and '${END_DT}') pos_non_ecomm
left join
(select
    cia_store_num,
    cashier_str,
    ctfs_register_id,
    ctfs_trans_dt,
    ctfs_banner,
    hybris_order_nbr,
    retrieval_reference_nr,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs
from
     ${BW}.${ENV}_ctfs_stg_ctr_detail
where hybris_order_nbr is null
and ctfs_trans_dt between '${START_DT}' and '${END_DT}'
) ctfs_non_ecomm
on pos_non_ecomm.store_num_str = ctfs_non_ecomm.cia_store_num
and pos_non_ecomm.cashier_str_pos = ctfs_non_ecomm.cashier_str
and pos_non_ecomm.register_id = ctfs_non_ecomm.ctfs_register_id
and pos_non_ecomm.transdate_str =  regexp_replace(ctfs_non_ecomm.ctfs_trans_dt, '-','')
and pos_non_ecomm.banner = ctfs_non_ecomm.ctfs_banner
and substr(pos_non_ecomm.cashier_num, 3, 6) = substr(ctfs_non_ecomm.retrieval_reference_nr[0], 3, 6)
),

ecomm as (
select
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cashier_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,deal_year,national_deal_num,national_deal_year,
    ecomm_order_id,
    order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_time,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    store_num_str,
    cashier_str_pos,
    register_id,
    ecomm_order_id_str,
    banner,
    cia_store_num,
    cashier_str,
    ctfs_register_id,
    ctfs_trans_dt,
    hybris_order_nbr,
    ctfs_banner
from
(select
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cashier_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,deal_year,national_deal_num,national_deal_year,
    ecomm_order_id,
    order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_time,
    check_array,
    exchange_flag,
    exchange_sales,
    store_num_str,
    cashier_str_pos,
    register_id,
    ecomm_order_id_str,
    banner
from pos
where ecomm_order_id_str is not null
and transaction_date between '${START_DT}' and '${END_DT}'
) pos_ecomm
left join
(select
    cia_store_num,
    cashier_str,
    ctfs_register_id,
    ctfs_trans_dt,
    ctfs_banner,
    hybris_order_nbr,
    tender_details,
    tokens,
    lms_transaction_hash_ctfs
from
     ${BW}.${ENV}_ctfs_stg_ctr_detail
where hybris_order_nbr is not null
and
ctfs_trans_dt between '${START_DT}' and '${END_DT}') ctfs_ecomm
on pos_ecomm.transdate_str = regexp_replace(ctfs_ecomm.ctfs_trans_dt, '-','')
and pos_ecomm.banner = ctfs_ecomm.ctfs_banner
and pos_ecomm.ecomm_order_id_str = regexp_replace(ctfs_ecomm.hybris_order_nbr,'^0*', '')
),

final as (
select
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cashier_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,deal_year,national_deal_num,national_deal_year,
    ecomm_order_id,
    order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_time,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    store_num_str,
    cashier_str_pos,
    register_id,
    ecomm_order_id_str,
    banner,
    cia_store_num,
    cashier_str,
    ctfs_register_id,
    ctfs_trans_dt,
    hybris_order_nbr,
    ctfs_banner
from instore
union all
select
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cashier_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,deal_year,national_deal_num,national_deal_year,
    ecomm_order_id,
    order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_time,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    store_num_str,
    cashier_str_pos,
    register_id,
    ecomm_order_id_str,
    banner,
    cia_store_num,
    cashier_str,
    ctfs_register_id,
    ctfs_trans_dt,
    hybris_order_nbr,
    ctfs_banner
from ecomm
)

select
    banner,
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cashier_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,deal_year,national_deal_num,national_deal_year,
    ecomm_order_id,
    order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_time,
    check_array,
    exchange_flag,
    exchange_sales,
    --tender_details,
    tokens,
    lms_transaction_hash_ctfs,
    store_num_str,
    cashier_str_pos,
    register_id,
    ecomm_order_id_str,
    cia_store_num,
    cashier_str,
    ctfs_register_id,
    ctfs_trans_dt,
    hybris_order_nbr,
    ctfs_banner
from final
;



