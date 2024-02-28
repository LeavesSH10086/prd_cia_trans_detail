-- TMP_FGL_POS_DETAIL: bw_customer_analytics2.prd_d_tmp_fgl_pos_detail
-- V_TMP_POS_DETAIL_FGL: bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl
-- STORE_LOOKUP: bw_customer_analytics2.store_lookup
------------------------------------------------------------------------------------------------------------------------
-- 2022-04-22
-- ADDING END DATE FOR CSS DATA --> Removed, End date has missing data for partition date batch
-- ADDING PHL ECOMM STORE
-- Editor: Alston
------------------------------------------------------------------------------------------------------------------------
----------------------------------------------------------------------------------
-- Test issuance:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/issuance_fix/step_1_fgl_auditworks_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20220101000000 --hivevar NEW_BATCH_TS=20220401000000
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/services/step_1b_fgl_auditworks_setup.hql.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20230726000000 --hivevar NEW_BATCH_TS=20230830000000
-- beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1b_fgl_auditworks_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar BATCH_START_TS=20231205000000 --hivevar NEW_BATCH_TS=20231212000000 --hivevar ENV=qat
----------------------------------------------------------------------------------

drop table if exists ${BW}.${ENV}_d_av_transaction_header;
create table ${BW}.${ENV}_d_av_transaction_header as
SELECT
*,
ROW_NUMBER() OVER (PARTITION BY av_transaction_id ORDER BY partition_batch_ts desc) as o_rn
from fgl_auditworks_encrypted_raw.av_transaction_header a
where
      a.partition_batch_ts >=  ${BATCH_START_TS}
  and a.TRANSACTION_VOID_FLAG < 1;


drop table if exists ${BW}.${ENV}_d_av_transaction_line;
create table ${BW}.${ENV}_d_av_transaction_line as
select
*,
max(partition_batch_ts) OVER (PARTITION BY av_transaction_id ORDER BY partition_batch_ts desc) as latest_partition_batch_ts
from  fgl_auditworks_encrypted_raw.av_transaction_line  b

            where b.line_object_type = 1
            and b.line_action in (1,2)
            and b.partition_batch_ts >=  ${BATCH_START_TS}
            and b.line_void_flag = 0
            and b.VOIDING_REVERSAL_FLAG = 1;

drop table if exists ${BW}.${ENV}_d_av_merchandise_detail;
create table ${BW}.${ENV}_d_av_merchandise_detail as
select *,
            max(partition_batch_ts) over (partition by av_transaction_id) as latest_partition_batch_ts
     from fgl_auditworks_unencrypted_raw.av_merchandise_detail
     where partition_batch_ts >=  ${BATCH_START_TS};


drop table if exists ${BW}.${ENV}_d_tmp_fgl_pos_detail;

create table ${BW}.${ENV}_d_tmp_fgl_pos_detail as
        select store.*,
             regexp_replace(trim(prd.pos_identifier), '^0+','') as product_num,
             regexp_replace(cast(prd.upc_no as string), '^0+','') as upc_no,
             coalesce(prd.units, 0) as quantity,
             prd.sold_at_price as transaction_unit_price_amt,
             prd.ticket_price as price,
             prd.partition_batch_ts,
             case when line_action = 1 then coalesce(prd.sold_at_price, 0) * coalesce(prd.units, 0)
                    else coalesce(prd.sold_at_price, 0) *  coalesce(prd.units, 0) *-1 end
                 as sales
        from
            (select a.store_no  as store_num
                , a.av_transaction_id as transaction_id
                , a.entry_date_time
                , case
                      when cast(a.store_no as int) in (484,494,6997)
                        and length(regexp_extract(transaction_remark, '(.*?)(Order Number)(.*?)(\\d+)(.*?)',4)) >=8
                        then cast(regexp_extract(transaction_remark, '(.*?)(Order Number)(.*?)(\\d+)(.*?)',4) as string)
                     when cast(a.store_no as int) in (484,494,6997)
                        and length(regexp_extract(transaction_remark, '(.*?)(RMA)(.*?)(\\d+)(.*?)',4))>=8
                        then substr(regexp_extract(transaction_remark, '(.*?)(RMA)(.*?)(\\d+)(.*?)',4), 1, 9)
                     else transaction_no end as pos_str
                , case when transaction_remark like '%Order%' then cast(regexp_extract(transaction_remark, '(.*?)(Order Number)(.*?)(\\d+)(.*?)',4) as string)
                       when transaction_remark like '%RMA%' then substr(regexp_extract(transaction_remark, '(.*?)(RMA)(.*?)(\\d+)(.*?)',4), 1, 9)
                       end as ecomm_order_id
                , case when transaction_remark like '%RMA%' then 'Y' else 'N' end as ecomm_return_flag
                , transaction_no
                , to_date(substring(a.transaction_date, 1, 10)) as day_dt
                , regexp_replace(substring(a.transaction_date, 1, 7), '-', '') as p_trans_monthid
                , regexp_replace(substring(a.transaction_date, 1, 10), '-', '') as str_date
                , a.register_no as register_num
                , a.cashier_no
                , from_unixtime(unix_timestamp(a.transaction_date, 'yyyy-MM-dd HH:mm:ss')) as transaction_date
                , case when length(split(split(transaction_remark,'[\|]')[0],':')[1])  > 1 then 'Y'
                    else 'N' end as ecomm_flag
                , case when store_no in ('484','494','6997')  then 'Y' else 'N' end as ecomm_store_flag
                , case
                     when a.store_no in ('484','494','6997')
                        then cast(substr((regexp_replace(transaction_remark, '\\D', '')) ,1,9) as bigint)
                     else a.transaction_no end as pos_transaction_id
                , b.line_action
                , b.gross_line_amount
                , b.pos_discount_amount
                , b.line_id
            from ${BW}.${ENV}_d_av_transaction_header a
                join (select * from ${BW}.${ENV}_d_av_transaction_line where partition_batch_ts = latest_partition_batch_ts) b
                on a.av_transaction_id = b.av_transaction_id
            where a.o_rn = 1
            and b.line_object_type = 1
            and b.line_action in (1,2)
            --and trim(lower(a.transaction_remark)) not like 'consignment%'
            -- and date_format(a.entry_date_time, 'yyyyMMdd') >= '2017-12-07'
            and a.TRANSACTION_VOID_FLAG < 1
            and b.line_void_flag = 0
            and b.VOIDING_REVERSAL_FLAG = 1
            ) store
        left join (select * from ${BW}.${ENV}_d_av_merchandise_detail where latest_partition_batch_ts = partition_batch_ts) prd
        on store.transaction_id=prd.av_transaction_id and store.line_id=prd.line_id
        where prd.partition_batch_ts >= ${BATCH_START_TS} and  prd.partition_batch_ts <= 21000101000000
        and prd.units < 10000
        and prd.pos_identifier_type = 1
        ;

create or replace view ${BW}.${ENV}_d_v_tmp_pos_detail_fgl as
with main_t as (
select store_num,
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
    (sum(transaction_unit_price_amt * quantity) / sum(quantity)) as transaction_unit_price_amt,
    sum(price * quantity) / sum(quantity) as price,
    partition_batch_ts
, cast(sum(a.quantity) as double) as units
, round(cast(sum(a.sales) as double), 2) as sales
from ${BW}.${ENV}_d_tmp_fgl_pos_detail a
GROUP BY store_num,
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
    line_action,
    transaction_date,
    ecomm_flag,
    ecomm_store_flag,
    pos_transaction_id,
    product_num,
    upc_no,
    partition_batch_ts
    ),

stg_t as (
select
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
    partition_batch_ts,
    units,
    sales,
    CASE
    WHEN sales < 0  THEN 'N'
    WHEN sales > 0  THEN 'P'
    WHEN sales = 0  THEN 'Z'
    ELSE 'U' END AS check_flag
    from main_t
),

stg_t_2 as (
select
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
    partition_batch_ts,
    units,
    sales,
    check_flag,
    collect_set(check_flag) over (partition by store_num, transaction_id, transaction_date, register_num,cashier_no) as check_array
    from stg_t
)


select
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
    partition_batch_ts,
    units,
    sales,
    check_flag,
    check_array,
    array_contains(check_array, "P") and array_contains(check_array, "N") as exchange_flag,
    case
        when check_flag='N' then 0
        else sales end as exchange_sales
    from stg_t_2

;



-- create or replace view ${BW}.${ENV}_d_v_tmp_pos_detail_fgl as
--     select store_num,
--             transaction_id,
--             pos_str,
--             ecomm_order_id,
--             ecomm_return_flag,
--             transaction_no,
--             day_dt,
--             p_trans_monthid,
--             str_date,
--             register_num,
--             cashier_no,
--             transaction_date,
--             ecomm_flag,
--             ecomm_store_flag,
--             pos_transaction_id,
--             line_action,
--             product_num,
--             upc_no,
--             (sum(transaction_unit_price_amt * quantity) / sum(quantity)) as transaction_unit_price_amt,
--             sum(price * quantity) / sum(quantity) as price,
--             partition_batch_ts
--         , cast(sum(a.quantity) as double) as units
--         , round(cast(sum(a.sales) as double), 2) as sales
--     from ${BW}.${ENV}_d_tmp_fgl_pos_detail a
--     GROUP BY store_num,
--             transaction_id,
--             pos_str,
--             ecomm_order_id,
--             ecomm_return_flag,
--             transaction_no,
--             day_dt,
--             p_trans_monthid,
--             str_date,
--             register_num,
--             cashier_no,
--             line_action,
--             transaction_date,
--             ecomm_flag,
--             ecomm_store_flag,
--             pos_transaction_id,
--             product_num,
--             upc_no,
--             --transaction_unit_price_amt,
--             --price,
--             partition_batch_ts
--     ;


DROP TABLE IF EXISTS ${BW}.${ENV}_d_prdupcee;
create table ${BW}.${ENV}_d_prdupcee as
select  *
from (select *,
    max(partition_batch_ts)  OVER (PARTITION BY prd_upc, prd_lvl_child) as max_pdate
    from fgl_pmm_unencrypted_raw.prdupcee) a
where a.max_pdate = partition_batch_ts
    ;