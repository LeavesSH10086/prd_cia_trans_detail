----------------------------------------------------------------------------------
-- Test issuance:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_1d_mks_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT='2023-08-20' --hivevar NEW_BATCH_DT='2023-08-29'
----------------------------------------------------------------------------------

drop table if exists ${BW}.prd_stg_mks_pos_detail;

create table ${BW}.prd_stg_mks_pos_detail as
with ecom_txn as (
select
    distinct
    pos_transaction_id,
    coalesce(ecomm_order_id,header_trk_num) as ecomm_order_id
    from
    eim_encrypted.base_mks_sales_fct
    where
    transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    and
    (ecomm_order_id is not null
    or
     header_trk_num is not null)
    ),

store as (
select
    lpad(cast(a.store_num as string), 4, '0') as store_num,
    a.store_name,
    a.store_province,
    a.store_city,
    a.store_status,
    a.store_postal_code,
    a.store_fsa,
    a.banner as store_banner
    from (
    select
        distinct
        store_num,
        store_name, state_province as store_province, city as store_city,
        store_status, postal_code as store_postal_code, FSA as store_fsa,
        case
        when sbu_cd = 'CTR' and store_num = '6997' then 'PHL'
        else banner_cd end as banner,
        ROW_NUMBER() OVER (PARTITION BY store_num, banner_cd ORDER BY banner_cd, store_num,store_status) as rownumber
    from
        bw_customer_analytics_preprod.prd_store_lookup
    where  banner_cd = 'MRK'
    ) as a
    where a.rownumber = 1
    ),

main_t as (
select
    'MRK' as banner,
    'MRK' as p_banner,
    main.product_num,
    main.product_line_id,
    case
        when main.store_num = '0344' then '6344'
        else main.store_num
    end as store_num,
    main.transaction_date,
    main.transaction_tm,
    main.source_transaction_num as pos_transaction_id,
    main.register_num,
    main.cashier_num,
    main.tran_seq_num,
    case
        when main.item_transaction_qty > 0 then item_transaction_qty
        when main.item_return_qty < 0  then item_return_qty
        else 0
    end as quantity,
    case
        when main.item_price = 0 then round(main.item_extended_retail/(main.item_transaction_qty + main.item_return_qty), 2)
        else round(main.item_price,2)
    end as price,
    case
        when (item_transaction_qty + item_return_qty) = 0 then 0
        when item_transaction_qty > 0 and item_price <> 0 then round((item_price - abs(mrkdown_amt_retail)/item_transaction_qty) , 2)
        when item_transaction_qty > 0 and item_price = 0 then round((item_extended_retail/(item_transaction_qty + item_return_qty) - (abs(mrkdown_amt_retail)/item_transaction_qty)) , 2)
        when item_return_qty <  0 and item_price <> 0 then round((item_price + (abs(mrkdown_amt_retail)/item_return_qty)), 2)
        when item_return_qty <  0 and item_price = 0 then round((item_extended_retail/(item_transaction_qty + item_return_qty) + (abs(mrkdown_amt_retail)/item_return_qty)), 2)
        else round( abs(item_total_retail) / abs(item_transaction_qty + item_return_qty), 2)
    end as transaction_unit_price_amt,
    main.item_total_retail as sales,
    'NA' as  order_cancel_ind,
    ecom_txn.ecomm_order_id,
    main.lms_transaction_id,
    main.loyalty_card_num,
    main.item_cost,
    main.item_extended_cost,
    main.item_total_cost,
    main.item_extended_retail,
    main.mrkdown_amt_retail,
    main.mrkdown_amt_cost,
    case
        when main.store_num = '0344' then 'Y'
        else 'N'
    end as ecomm_flag,
    regexp_replace(transaction_date, '-', '') as yyyymmdd,
    case
        when main.store_num = '0344' and main.transaction_date < '2018-12-17' then '999'
        when main.store_num = '0344' and main.transaction_date >= '2018-12-17' then '9999'
        else lpad(cast(register_num as string), 4, '0')
    end as terminal_id,
    case
        when main.store_num = '0344' and main.transaction_date < '2018-12-17' then coalesce(substring(ecomm_order_id, 2, 8), lpad(cast(source_transaction_num as string), 9 ,'0'))
        when main.store_num = '0344' and main.transaction_date >= '2018-12-17' then coalesce(cast(ecomm_order_id as string), lpad(cast(source_transaction_num as string), 9 ,'0'))
        else lpad(cast(source_transaction_num as string), 9 ,'0')
    end as tran_num,
    store.store_name,
    store.store_province,
    store.store_city,
    store.store_status,
    store.store_postal_code,
    store.store_fsa
    from
        eim_encrypted.base_mks_sales_item_fct as main
    left join
        ecom_txn
    on
        main.pos_transaction_id = ecom_txn.pos_transaction_id
    left join
        store
    on
        main.store_num = store.store_num
    where
    main.transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    ),

agg_t as (
select
    banner,
    p_banner,
    product_num,
    store_num,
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
    sum(quantity) as quantity,
    round(avg(price), 2) as price,
    sum(sales) as sales,
    round(abs(sum(transaction_unit_price_amt)/sum(quantity)), 3) as transaction_unit_price_amt,
    case
        when lms_transaction_id = '' then concat(banner,store_num,terminal_id, yyyymmdd, tran_num)
        else coalesce(lms_transaction_id, concat(banner,store_num,terminal_id, yyyymmdd, tran_num))
    end as lms_transaction_id,
    substring(yyyymmdd, 1, 6) as p_trans_monthid,
    transaction_tm as transaction_time,
    round(avg(item_cost),2) as cost
    from main_t
    group by
    banner,
    p_banner,
    product_num,
    store_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    ecomm_flag,
    ecomm_order_id,
    order_cancel_ind,
    case
        when lms_transaction_id = '' then concat(banner,store_num,terminal_id, yyyymmdd, tran_num)
        else coalesce(lms_transaction_id, concat(banner,store_num,terminal_id, yyyymmdd, tran_num))
    end,
    substring(yyyymmdd, 1, 6),
    transaction_tm,
    store_name,
    store_province,
    store_city,
    store_status,
    store_postal_code,
    store_fsa
),

stg_t as (
    select
    banner,
    p_banner,
    product_num,
    store_num,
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
    case
        when sales > 0 then 'P'
        when sales < 0 then 'N'
        when sales = 0 then 'Z'
        else 'U'
    end as check_flag
    from agg_t
),

stg_t_2 as (
    select
    banner,
    p_banner,
    product_num,
    store_num,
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
    collect_set(check_flag) over (partition by store_num, transaction_date, register_num, pos_transaction_id, lms_transaction_id) as check_array
    from
    stg_t
)

select
    banner,
    p_banner,
    product_num,
    store_num,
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
    array_contains(check_array, "P") and array_contains(check_array, "N")  as exchange_flag,
    case
        when check_flag='N' then 0
        else sales
    end as exchange_sales
from stg_t_2