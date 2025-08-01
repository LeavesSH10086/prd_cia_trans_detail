----------------------------------------------------------------------------------
-- Test issuance:
-- beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1e_fglf_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20231205000000 --hivevar NEW_BATCH_TS=20231212000000 --hivevar ENV=qat
------------------------------------------------------------------------------------
drop table ${BW}.${ENV}_d_tmp_fglf_pos_detail;

create table ${BW}.${ENV}_d_tmp_fglf_pos_detail as

with main as (
            select * from (
                    select *,
                            row_number() over
                                            (
                                                partition by
                                                linenum, barcode, itemid, round(price, 2), transdate, transtime, store, variantid, businessdate, channel, inventlocationid
                                                order by
                                                cast(netamount as double) asc
                                            ) as dedup
                    from fgl_dynamics_encrypted_raw.retailtransactionsalestrans
                    where
                    partition_batch_ts >= GREATEST(${BATCH_START_TS}, 20250522123502)
                    and terminalid not in (
                        '3396-203', '3396-230', '3396-231', '3396-232', '3396-233', '3396-234', '3396-235', '3396-236', '3396-237', '3396-238', '3396-239',
                        '3395-203', '3395-230', '3395-231', '3395-232', '3395-233', '3395-234', '3395-235', '3395-236', '3395-237', '3395-238', '3395-239'
                        )
                    ) c
            where ((c.dedup = 1) or (c.dedup  is null))
),

ecomm as (
          select distinct
                 transactionid,
                 fglecommordernumber,
                 store,
                 transdate,
                 transtime,
                 terminal,
                 channel
          from fgl_dynamics_encrypted_raw.retailtransactiontable
          where partition_batch_ts >= ${BATCH_START_TS}
          and lower(dataareaid) = 'fgls'
),

info as (
        select distinct
               information,
               transactionid,
               store,
               transdate,
               transtime,
               terminal,
               channel
        from fgl_dynamics_encrypted_raw.retailtransactioninfocodetrans
        where partition_batch_ts >= ${BATCH_START_TS} and partition_batch_ts <> 20250522052058
        and lower(infocodeid) = 'ly' and lower(dataareaid) = 'fgls'
)

select
       regexp_replace(trim(main.barcode), '^0+','') as barcode,
       cast(trim(main.itemid) as bigint) as item_id,
       cast(trim(main.store) as int) as store_num,
       collect_set(main.transactionid) as pos_transaction_id,
       main.terminalid as register_num,
       to_date(main.transdate) as transaction_date,
       from_unixtime(main.transtime, 'HHmmss') as transtime,
       case when main.store in (3396, 3395) then 'Y' else 'N' end as ecomm_flag,
       ecomm.fglecommordernumber as ecomm_order_id,
       cast(Null as string) as order_cancel_ind,
       sum(-1 * main.qty) as quantity,
       sum(main.price * (-1 * main.qty)) / sum(-1 * main.qty) as price,
       sum(main.netamount * -1) as sales,
       sum(main.netamount * -1) / sum(-1 * main.qty) as transaction_unit_price_amt,
       sum(main.costamount * main.qty) / sum(main.qty) as cost,
       coalesce(trim(info.information), main.transactionid) as lms_transaction_id,
       concat(substr(main.transdate, 1, 4),
       substr(main.transdate, 6, 2)) as p_trans_monthid
from main
left join ecomm

on main.transactionid = ecomm.transactionid
and main.store = ecomm.store
and main.transdate = ecomm.transdate
and main.transtime = ecomm.transtime
and main.terminalid = ecomm.terminal
and main.channel = ecomm.channel

left join info

on main.transactionid = info.transactionid
and main.store = info.store
and main.transdate = info.transdate
and main.transtime = info.transtime
and main.terminalid = info.terminal
and main.channel = info.channel

group by main.transactionid,
       main.barcode,
       main.itemid,
       main.transdate,
       from_unixtime(main.transtime, 'HHmmss'),
       main.terminalid,
       info.information,
       main.store,
       ecomm.fglecommordernumber
;


---------------------- Prepare for Exchange flag --------------

drop view if exists  ${BW}.${ENV}_v_fglf_pos_detail;

create view  ${BW}.${ENV}_v_fglf_pos_detail as
    with main_t as (
    select
    barcode,
    item_id,
    store_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    transtime,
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
    CASE
        WHEN sales < 0  THEN 'N'
        WHEN sales > 0  THEN 'P'
        WHEN sales = 0  THEN 'Z'
        ELSE 'U' END AS check_flag
    from  ${BW}.${ENV}_d_tmp_fglf_pos_detail
    ),

    stg_t as (
    select
    barcode,
    item_id,
    store_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    transtime,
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
    collect_set(check_flag) over (partition by lms_transaction_id) as check_array
    from
        main_t
    )

select
    barcode,
    item_id,
    store_num,
    pos_transaction_id,
    register_num,
    transaction_date,
    transtime,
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
    array_contains(check_array, "P") and array_contains(check_array, "N") as exchange_flag,
    case
        when check_flag='N' then 0
        else sales end as exchange_sales
    from
        stg_t;


--------------------gift card and coupon--------------------
drop table if exists ${BW}.${ENV}_fglf_gift_redeem_details;

create table ${BW}.${ENV}_fglf_gift_redeem_details (
    pos_transaction_id array<string>,
    gift_card_redeem_flag string,
    gift_card_redeem_details array<map<string,string>>
);


drop table if exists ${BW}.${ENV}_fglf_gift_purchase_details;

create table ${BW}.${ENV}_fglf_gift_purchase_details (
    pos_transaction_id array<string>,
    gift_card_purchase_flag string,
    gift_card_purchase_details array<map<string,string>>
);


drop table if exists ${BW}.${ENV}_fglf_coupon_details;

create table ${BW}.${ENV}_fglf_coupon_details (
    pos_transaction_id array<string>,
    coupon_flag string,
    coupon_details array<map<string,string>>
);