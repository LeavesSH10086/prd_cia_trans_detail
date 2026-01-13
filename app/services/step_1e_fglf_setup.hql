----------------------------------------------------------------------------------
-- Test issuance:
-- beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1e_fglf_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20231205000000 --hivevar NEW_BATCH_TS=20231212000000 --hivevar ENV=qat
------------------------------------------------------------------------------------
drop table ${BW}.${ENV}_d_tmp_fglf_pos_detail;

create table ${BW}.${ENV}_d_tmp_fglf_pos_detail as

with base AS (
            select
                    c.*
            from (
                    select

                    a.*,
                          row_number() over (
                              partition by a.linenum, a.barcode, a.itemid, ROUND(a.price, 2), a.transdate, a.transtime, a.store, a.variantid, a.businessdate, a.channel, a.inventlocationid
                              order by cast(a.netamount AS double) asc
                          ) AS dedup
                    from fgl_dynamics_encrypted_raw.retailtransactionsalestrans a
                    where a.partition_batch_ts >= greatest(${BATCH_START_TS}, 20250522123502)
                    and a.terminalid not in (
                          '3396-203', '3396-230', '3396-231', '3396-232', '3396-233', '3396-234', '3396-235', '3396-236', '3396-237', '3396-238', '3396-239',
                          '3395-203', '3395-230', '3395-231', '3395-232', '3395-233', '3395-234', '3395-235', '3395-236', '3395-237', '3395-238', '3395-239'
                      )
                ) c
            where c.dedup = 1 or c.dedup is null
),

dirparty as (
            select  recid,
                    case when upper(name) like '%3396_CM%' or upper(name) like '%3396_GMC%' then '3396_ECOMM_GMC'
                         when upper(name) like '%3395_CM%' or upper(name) like '%3395_GMC%' then '3395_ECOMM_GMC'
                         else name
                    end as name

            from (
                select  recid,
                        name,
                        row_number() over (partition by recid order by partition_batch_ts desc) as rn
                from (
                        select  distinct
                                    recid,
                                    name,
                                    partition_batch_ts
                        from fgl_dynamics_encrypted_raw.dirpartytable
                        where partition_batch_ts between 20180609000000 and 20250429060001 --delta data

                        union all

                        select distinct
                                recid,
                                name,
                                partition_batch_ts
                        from fgl_dynamics_encrypted_raw.dirpartytable
                        where partition_batch_ts >= ${NEW_BATCH_TS} --full load
                     ) a
                ) b
            where rn = 1
),

cust_prev as (
            select  custgroup,
                    fglcustomerstatus,
                    party,
                    accountnum
            from (
                    select  custgroup,
                            fglcustomerstatus,
                            party,
                            accountnum,
                            row_number() over (partition by custgroup, fglcustomerstatus, accountnum order by partition_batch_ts desc) as rn
                    from (
                            select distinct
                                        custgroup,
                                        fglcustomerstatus,
                                        party,
                                        accountnum,
                                        partition_batch_ts
                            from fgl_dynamics_encrypted_raw.custtable
                            where partition_batch_ts between 20180609000000 and 20250429060000 --delta data

                            union all

                            select distinct
                                        custgroup,
                                        fglcustomerstatus,
                                        party,
                                        accountnum,
                                        partition_batch_ts
                            from fgl_dynamics_encrypted_raw.custtable
                            where partition_batch_ts >= greatest(${BATCH_START_TS},${NEW_BATCH_TS}) -- full load, this change is for both backfill and ongoing
                            ) base
                    ) a
            where rn = 1
),

joint as (
            select  custgroup,
                    fglcustomerstatus,
                    party,
                    accountnum,
                    name
            from cust_prev
            left join
                   dirparty
            on cust_prev.party = dirparty.recid
),
-- result of cust to have the name of each transaction and see if these are ecomm in-store fulfillments
cust AS (
        select
            accountnum,
            collect_set(custgroup) as custgroup,
            collect_set(cast(fglcustomerstatus as int)) as fglcustomerstatus,
            collect_set(party) as party,
            collect_set(name) as name
        from joint
        group by accountnum
),

main as (
            SELECT DISTINCT
                --   cust.recid,
                  cust.name,
                --   cust.accountnum,
                --   base.custaccount,
                  cast(CASE
                        WHEN array_contains(cust.custgroup, 'Détail') AND base.store IN (3395, 3396) THEN 1 --'ECOMM'
                        WHEN array_contains(cust.custgroup, 'Détail') AND array_contains(cust.fglcustomerstatus, 1) AND (
                            array_contains(cust.name, '3396_ECOMM_GMC') OR array_contains(cust.name, '3395_ECOMM_GMC')
                        ) THEN 1 --'ECOMM'
                        ELSE 0 --'B&M'
                  END AS INT) AS FGLSALESCHANNEL,
                  cast(CASE
                        WHEN array_contains(cust.custgroup, 'Détail') AND array_contains(cust.fglcustomerstatus, 1)
                            AND array_contains(cust.name, '3395_ECOMM_GMC') THEN 1 --'Trio Hockey'
                        WHEN array_contains(cust.custgroup, 'Détail') AND base.store IN (3395, 3396) THEN 2 --'Ecomm FGL'
                        WHEN array_contains(cust.custgroup, 'Détail') AND array_contains(cust.fglcustomerstatus, 1)
                            AND array_contains(cust.name, '3396_ECOMM_GMC') THEN 3 --'Sports Experts'
                        ELSE 0 --'Non-défini/Undefined'
                  END AS INT) AS FGLECOMMBANNER,
                  CAST(CASE
                        WHEN array_contains(cust.custgroup, 'Détail') AND array_contains(cust.fglcustomerstatus, 1)
                            AND (array_contains(cust.name, '3396_ECOMM_GMC') OR array_contains(cust.name, '3395_ECOMM_GMC')) THEN 1 --'GMC-SFS'
                        WHEN array_contains(cust.custgroup, 'Détail') = 'Détail' AND (base.STORE IN (3395, 3396)) THEN 2 --'ENT/WHS'
                        WHEN array_contains(cust.custgroup, 'Détail') = 'Détail' AND array_contains(cust.fglcustomerstatus, 1)
                            AND (array_contains(cust.name, '3396_ECOMM_GMC') OR array_contains(cust.name, '3395_ECOMM_GMC')) THEN 3 --'CM/SPU'
                        ELSE 0 --'Non-défini/Undefined'
                  END AS INT) AS FGLFULFILMENTMODE,
                  base.linenum,
                  base.barcode,
                  base.itemid,
                  ROUND(base.price, 2) as price,
                  base.transdate,
                  base.transtime,
                  base.store,
                  base.variantid,
                  base.businessdate,
                  base.channel,
                  base.inventlocationid,
                  CAST(base.netamount AS double) as netamount,
                  base.costamount,
                  base.partition_batch_ts,
                  base.terminalid,
                  base.transactionid,
                  base.qty

            from base
            left join cust
            ON lower(cust.accountnum) = lower(base.custaccount)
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

-- to get loyalty transaction id from info code table for loyalty transactions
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
        where ((partition_batch_ts >= ${BATCH_START_TS} and partition_batch_ts <= 20250501000000 and substring(transdate, 1, 10) <= '2025-04-30')
            or (partition_batch_ts >= greatest(20250522104153, ${BATCH_START_TS}) and substring(transdate, 1, 10) > '2025-04-30')) -- this is to extract data on 2024-07-08 and 2024-07-08 and correct information code
        and lower(infocodeid) = 'ly' and lower(dataareaid) = 'fgls'
),

final as (
        select
              --main.name,
              regexp_replace(trim(main.barcode), '^0+','') as barcode,
              cast(trim(main.itemid) as bigint) as item_id,
              cast(trim(main.store) as int) as store_num,
              collect_set(main.transactionid) as pos_transaction_id,
              main.terminalid as register_num,
              to_date(main.transdate) as transaction_date,
              from_unixtime(main.transtime, 'HHmmss') as transtime,
              case  when main.store in (3396, 3395) then 'Y'
                    when array_contains(main.name, '3396_ECOMM_GMC') then 'Y'
                    when array_contains(main.name,'3395_ECOMM_GMC') then 'Y'
                    else 'N'
              end as ecomm_flag,
              ecomm.fglecommordernumber as ecomm_order_id,
              cast(Null as string) as order_cancel_ind,
              sum(-1 * main.qty) as quantity,
              sum(main.price * (-1 * main.qty)) / sum(-1 * main.qty) as price,
              sum(main.netamount * -1) as sales,
              sum(main.netamount * -1) / sum(-1 * main.qty) as transaction_unit_price_amt,
              sum(main.costamount * main.qty) / sum(main.qty) as cost,
              coalesce(trim(info.information), main.transactionid) as lms_transaction_id,
              concat(substr(main.transdate, 1, 4), substr(main.transdate, 6, 2)) as p_trans_monthid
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

        group by
              main.name,
              main.transactionid,
              main.barcode,
              main.itemid,
              main.transdate,
              from_unixtime(main.transtime, 'HHmmss'),
              main.terminalid,
              info.information,
              main.store,
              ecomm.fglecommordernumber
)

select * from final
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