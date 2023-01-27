--drop table ${BW}.prd_d_tmp_fglf_pos_detail;

--create table ${BW}.prd_d_tmp_fglf_pos_detail as
create table bw_customer_analytics2.kp_fgl_query_fix as
select
       regexp_replace(trim(b.barcode), '^0+','') as barcode, ---------------------------------------------------
       cast(trim(b.itemid) as bigint) as item_id, -----------------------------------------
       cast(trim(b.store) as int) as store_num,
       collect_set(b.transactionid) as pos_transaction_id,
       b.terminalid as register_num,
       to_date(b.transdate) as transaction_date,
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
from (
select *,
ROW_NUMBER() OVER (PARTITION BY  transdate, transtime, transactionid, terminal, store ORDER BY partition_batch_ts desc) as rownumber
from fgl_dynamics_encrypted_raw.retailtransactioninfocodetrans
where partition_batch_ts >= ${BATCH_START_TS}
-- and type = 2
and lower(infocodeid) = 'ly' and lower(dataareaid) = 'fgls'

--- added line as solution to fix
and substring(retailtransactioninfocodetrans.businessdate, 1, 10) == substring(transdate,1,10))  a

right  join
(select *,ROW_NUMBER() OVER (PARTITION BY barcode, itemid, store, transactionid, terminalid, transdate, transtime ORDER BY partition_batch_ts desc) as rn
from fgl_dynamics_encrypted_raw.retailtransactionsalestrans )b

on a.transactionid = b.transactionid
and a.store = b.store
and a.transdate = b.transdate
and a.transtime = b.transtime
and a.terminal = b.terminalid
and a.channel = b.channel
where b.partition_batch_ts >= ${BATCH_START_TS}
--and b.transactionid = '083110120221015006495'

-- removed these lines : b.rn=1 doesn't allow the second scanned iten to show up on the join table.
-- and ((a.rownumber = 1) or (a.rownumber is null))
-- and ((b.rn = 1) or (b.rn  is null))

group by b.transactionid,
b.barcode,
b.itemid,
b.transdate,
b.terminalid,
a.information,
b.store;

-- beeline -f/home/kanika.deepakparikh/workstation/hoc_dataValidation/query_fix2.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20220929000000 --hivevar NEW_BATCH_TS=20221104000000
