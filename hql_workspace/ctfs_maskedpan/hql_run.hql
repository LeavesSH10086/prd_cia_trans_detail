------------------------------------------------------------------------------------------------------------
-- Production:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/ctfs_maskedpan/hql_run.hql
------------------------------------------------------------------------------------------------------------


drop table if exists bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1_lctp;

create table bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1_lctp as
select p_trans_dateid, lms_transaction_id, customerid, cardnumber, omc_final_flag, lms_transaction_hash_ctfs_col from
    (select DISTINCT
    p_trans_dateid,  lms_transaction_id, customerid, cardnumber, lms_transaction_hash_ctfs,
    case when (omc_flag = 'Y') then 'Y'
        when (tender_details[0]['ctfs_tender_type'] in
        ('Options Low Limit', 'Options Gold Mastercard',
        'Options Base MasterCard', 'Triangle World MasterCard', 'Triangle World Elite MasterCard',
        'Options Visa Card', 'Options Visa Card Gold'))
           then 'Y'
        when (tender_details[1]['ctfs_tender_type'] in
        ('Options Low Limit', 'Options Gold Mastercard',
        'Options Base MasterCard', 'Triangle World MasterCard', 'Triangle World Elite MasterCard',
        'Options Visa Card', 'Options Visa Card Gold'))
           then 'Y'
        else 'N' end as omc_final_flag
    from
        bw_customer_analytics_preprod.prd_cia_transaction_summary
    where
        p_banner = 'CTR'
        and
        p_trans_dateid between '20230101' and '20231011'
    ) a
lateral view explode(lms_transaction_hash_ctfs) b as lms_transaction_hash_ctfs_col
;

drop table if exists bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1_ctfs;

create table bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1_ctfs as

select DISTINCT ctfs_trans_dt, bin_num as bin_num_col, lms_transaction_hash_ctfs_col
from bw_customer_analytics2.prd_ctfs_stg_ctr_detail
lateral view explode(lms_transaction_hash_ctfs) a as lms_transaction_hash_ctfs_col
-- lateral view explode(bin_num) b as bin_num_col
;


drop table if exists bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1;

create table bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1 as with
stg as (
select
 lctp.p_trans_dateid,
 lctp.lms_transaction_id,
 lctp.customerid,
 lctp.cardnumber,
 lctp.omc_final_flag,
 lctp.lms_transaction_hash_ctfs_col,
 ctfs.bin_num_col,
 case
 when array_contains(ctfs.bin_num_col, '549440') then 'Y'
 when array_contains(ctfs.bin_num_col, '515531') then 'Y'
 when array_contains(ctfs.bin_num_col, '515515') then 'Y' else 'N' end as mp_flag
from bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1_lctp as lctp
left join
bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1_ctfs as ctfs
where
    lctp.lms_transaction_hash_ctfs_col = ctfs.lms_transaction_hash_ctfs_col
and
    lctp.p_trans_dateid = replace(ctfs_trans_dt, '-','')
)


select
p_trans_dateid,
lms_transaction_id,
customerid,
cardnumber,
omc_final_flag,
collect_set(lms_transaction_hash_ctfs_col) as lms_transaction_hash,
collect_set(bin_num_col) as bin_list,
collect_set(mp_flag) as mp_stg_flag
from stg
group by p_trans_dateid,
lms_transaction_id, customerid, cardnumber,
omc_final_flag;

-- mp_flag bin_num -- ('549440', '515531', '515515') -- mp_flag = 'Y' other wise --> 'N'
-- TRANSACTION_DATE, LMS_TXN_ID, omc_flag, ARRAY(tender_details), ARRAY(lms_transaction_hash_ctfs_col), ARRAY(mp_flag)
-- TRANSACTION_DATE, LMS_TXN_ID, OMC_FINAL_FLAG, MP_FINAL_FLAG


-- Final:
-- Month, total_OMC_paid_txn, total_OMC_Moblie_paid_txn,total_OMC_paid_sales, total_OMC_Moblie_paid_sales

drop table if exists bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_final_2023_v1;

create table bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_final_2023_v1 as
with sales_fct as (
select
    p_trans_dateid,
    lms_transaction_id,
sum(pos_sales) as total_sales
from
    bw_customer_analytics_preprod.prd_cia_transaction_summary
where
    p_banner = 'CTR'
    and
    p_trans_dateid between '20230101' and '20231011'
group by
    p_trans_dateid,
    lms_transaction_id

),

stg as (
select
a.p_trans_dateid,
a.lms_transaction_id,a.customerid,a.cardnumber,
a.omc_final_flag,
case when array_contains(a.mp_stg_flag, 'Y') then 'Y' else 'N' end as mp_final_flag,
b.total_sales
from bw_customer_analytics2.ay_yl_adhoc_mobile_payment_check_2023_v1 as a
left join
sales_fct as b
on a. p_trans_dateid = b.p_trans_dateid
and a.lms_transaction_id = b.lms_transaction_id
)


select
a.P_MONTH,
a.total_OMC_paid_txn,
a.total_OMC_paid_customerid,
a.total_OMC_paid_cardnumber,
a.total_OMC_paid_sales,
b.total_OMC_Moblie_paid_txn,
b.total_OMC_Moblie_paid_customerid,
b.total_OMC_Moblie_paid_cardnumber,
b.total_OMC_Moblie_paid_sales
from
(select
substr(p_trans_dateid, 1, 6) as P_MONTH,
count(distinct lms_transaction_id) as total_OMC_paid_txn,
count(distinct customerid) as total_OMC_paid_customerid,
count(distinct cardnumber) as total_OMC_paid_cardnumber,
sum(total_sales) as total_OMC_paid_sales
from stg
where omc_final_flag = 'Y'
    group by substr(p_trans_dateid, 1, 6) ) as a
left join

(select
substr(p_trans_dateid, 1, 6) as P_MONTH,
count(distinct lms_transaction_id) as total_OMC_Moblie_paid_txn,
count(distinct customerid) as total_OMC_Moblie_paid_customerid,
count(distinct cardnumber) as total_OMC_Moblie_paid_cardnumber,
sum(total_sales) as total_OMC_Moblie_paid_sales
from stg
where omc_final_flag = 'Y' and mp_final_flag = 'Y'
    group by substr(p_trans_dateid, 1, 6) ) as b
on a. P_MONTH = b.P_MONTH



;


-- Month, total_OMC_paid_txn, total_OMC_Moblie_paid_txn,total_OMC_paid_sales, total_OMC_Moblie_paid_sales
