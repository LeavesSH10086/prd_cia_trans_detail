----------------------------------------------------------------------------------
-- Test issuance:
-- beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1e_fglf_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20231205000000 --hivevar NEW_BATCH_TS=20231212000000 --hivevar ENV=qat
------------------------------------------------------------------------------------
drop table ${BW}.${ENV}_d_tmp_fglf_pos_detail;

create table ${BW}.${ENV}_d_tmp_fglf_pos_detail as
select
       regexp_replace(trim(b.barcode), '^0+','') as barcode,
       cast(trim(b.itemid) as bigint) as item_id,
       cast(trim(b.store) as int) as store_num,
       collect_set(b.transactionid) as pos_transaction_id,
       b.terminalid as register_num,
       to_date(b.transdate) as transaction_date,
       from_unixtime(b.transtime, 'HHmmss') as transtime,
       case when b.store = 3396 then 'Y' else 'N' end as ecomm_flag,
       collect_set(cast(Null as string)) as ecomm_order_id,
       cast(Null as string) as order_cancel_ind,
       sum(-1 * b.qty) as quantity,
       sum(b.price * (-1 * b.qty)) / sum(-1 * b.qty) as price,
       sum(b.netamount * -1) as sales,
       sum(b.netamount * -1) / sum(-1 * b.qty) as transaction_unit_price_amt,
       sum(b.costamount * b.qty) / sum(b.qty) as cost,
       coalesce(trim(a.information), b.transactionid) as lms_transaction_id,
       concat(substr(b.transdate, 1, 4), substr(b.transdate, 6, 2)) as p_trans_monthid
    from (select
        distinct
        information,
        transactionid ,
        store,
        transdate,
        transtime,
        terminal,
        channel
      from fgl_dynamics_encrypted_raw.retailtransactioninfocodetrans
        where partition_batch_ts >= ${BATCH_START_TS}
        -- and type = 2
        and lower(infocodeid) = 'ly' and lower(dataareaid) = 'fgls'

        --- added this line as solution to fix duplicate issue from 'retailtransactioninfocodetrans' table
        -- and substring(retailtransactioninfocodetrans.businessdate, 1, 10) == substring(transdate,1,10)
        )  a
    right  join
     (select
        *,
        row_number() over
            (
            partition by
                linenum, barcode, itemid, round(price, 2), transdate, transtime, store,  variantid, businessdate, channel, inventlocationid
            order by
                cast(netamount as double) asc
            ) as dedup
        from fgl_dynamics_encrypted_raw.retailtransactionsalestrans
        where partition_batch_ts >= ${BATCH_START_TS}

         )b
    on a.transactionid = b.transactionid
    and a.store = b.store
    and a.transdate = b.transdate
    and a.transtime = b.transtime
    and a.terminal = b.terminalid
    and a.channel = b.channel

-- removed these lines : b.rn=1 doesn't allow the second scanned item to show up in the join table.
where ((b.dedup = 1) or (b.dedup  is null))

group by b.transactionid,
       b.barcode,
       b.itemid,
       b.transdate,
       from_unixtime(b.transtime, 'HHmmss'),
       b.terminalid,
       a.information,
       b.store;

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