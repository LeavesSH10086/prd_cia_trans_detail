------------------------------------------------------------------------------------------------------------
-- Production:
-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/ctfs_maskedpan/step_2b_ctfs_stg_md5.hql
------------------------------------------------------------------------------------------------------------
drop table if exists bw_customer_analytics2.prd_ctfs_stg_ctr_detail;

create table bw_customer_analytics2.prd_ctfs_stg_ctr_detail

as
with base as (
        select
                ctfs_banner,
                ctfs_trans_dt,
                cia_store_num,
                tender_details_col,
                tokens_col,
                bin_num_col,
                cashier_str,
                ctfs_register_id,
                hybris_order_nbr,
                isf_flag,
                retrieval_reference_nr,
                MD5(CONCAT(
                    coalesce(stor_nbr, ''), '*',
                    coalesce(tran_date, ''), '*',
                    coalesce(operator_id, ''), '*',
                    coalesce(tran_no, ''), '*'))  as lms_transaction_hash_ctfs
        from (
            select
                  ctfs_banner,
                  ctfs_trans_dt,
                  cia_store_num,
                  tender_details,
                  tokens,
                  bin_num,
                  cast(cast(substr(ctfs_cashier_id, -4, 4) as int) as string) as cashier_str,
                  ctfs_register_id,
                  case when hybris_order_nbr is not null then lpad(cast(hybris_order_nbr as string), 13, '0')
                      else hybris_order_nbr end as hybris_order_nbr,
                  isf_flag,
                  retrieval_reference_nr,
                  lpad(cast(cia_store_num as string), 4, '0') as stor_nbr,
                  substr(replace(ctfs_trans_dt, '-',''), 3, 6) as tran_date,
                  case when hybris_order_nbr is not null then '4164803000' else substr(trim(retrieval_reference_nr), 2, 7) end as operator_id,
                  substr(trim(retrieval_reference_nr), 9, 4) as tran_no
            from
                 bw_customer_analytics2.prd_ctfs_total_ctr_detail
                 ) t
        LATERAL VIEW explode(tender_details) a AS tender_details_col
        LATERAL VIEW explode(tokens) b AS tokens_col
        LATERAL VIEW explode(bin_num) c AS bin_num_col
)

select ctfs_banner,
      ctfs_trans_dt,
      cia_store_num,
      cashier_str,
      ctfs_register_id,
      collect_set(retrieval_reference_nr) as retrieval_reference_nr,
      hybris_order_nbr,
      collect_set(tender_details_col) as tender_details,
      isf_flag,
      collect_set(tokens_col) as tokens,
      collect_set(bin_num_col) as bin_num,
      collect_set(lms_transaction_hash_ctfs) as lms_transaction_hash_ctfs
from base
group by
ctfs_banner,ctfs_trans_dt,cia_store_num,cashier_str,ctfs_register_id,hybris_order_nbr,isf_flag
;
---------------------------------------------------------------------------------------------------------------------
--
-- drop table if exists bw_customer_analytics2.prd_ctfs_stg_fgl_detail;
-- create table bw_customer_analytics2.prd_ctfs_stg_fgl_detail
-- as
-- with base as (
--         select
--                 ctfs_banner,
--                 ctfs_trans_dt,
--                 cia_store_num,
--                 case when ctfs_banner = 'PHL' then regexp_replace(substr(trim(retrieval_reference_nr), -9, 9), '^0*', '')
--                         else hybris_order_nbr end as hybris_order_nbr,
--                 ctfs_tran_no,
--                 ctfs_register_no,
--                 cast(ctfs_store_num as string) as ctfs_store_num,
--                 isf_flag,
--                 retrieval_reference_nr,
--                 tender_details_col,
--                 tokens_col,
--                 MD5(CONCAT(
--                     coalesce(stor_nbr, ''), '*',
--                     coalesce(tran_date, ''), '*',
--                     coalesce(register_no, ''), '*',
--                     coalesce(tran_no, ''), '*'))   as lms_transaction_hash_ctfs
--         from (
--             select
--                   ctfs_banner,
--                   ctfs_trans_dt,
--                   cia_store_num,
--                   hybris_order_nbr,
--                   ctfs_tran_no, -- join with pos_txn_id
--                   ctfs_register_no, -- join with register_id
--                   ctfs_store_num,
--                   isf_flag,
--                   retrieval_reference_nr,
--                   tender_details,
--                   tokens,
--                   lpad(cast(cia_store_num as string), 4, '0') as stor_nbr,
--                   replace(ctfs_trans_dt, '-','') as tran_date,
--                   CASE WHEN ctfs_store_num in ('0484', '0494') THEN '999'
--                       ELSE substr(trim(retrieval_reference_nr), 5, 3)
--                       END as register_no,
--                   CASE WHEN ctfs_store_num in ('0484', '0494') THEN hybris_order_nbr
--                       ELSE substr(trim(retrieval_reference_nr), 8, 5)
--                       END as tran_no
--             from
--                 bw_customer_analytics2.prd_ctfs_total_fgl_detail
--                 ) t
--         LATERAL VIEW explode(tender_details) a AS tender_details_col
--         LATERAL VIEW explode(tokens) b AS tokens_col
-- ),
--
-- base_t as (
-- select *,
--         case when hybris_order_nbr is not null and hybris_order_nbr !='NA' then 'Y' else 'N' end as ctfs_ecomm_flag_col,
--         case when tender_details_col['ctfs_transtype'] in ('SALE', 'DEFERRED SALE') then 'Y' else 'N' end as online_purchase_only_ind_col,
--         row_number() over (partition by tender_details_col['ctfs_transtype'], hybris_order_nbr order by ctfs_trans_dt) as ecomm_rn_cnt_col
-- from base
-- )
--
-- select
--       ctfs_banner,
--       ctfs_trans_dt,
--       cia_store_num,
--       hybris_order_nbr,
--       ctfs_tran_no,
--       ctfs_register_no,
--       ctfs_store_num,
--       collect_set(retrieval_reference_nr) as retrieval_reference_nr,
--       isf_flag,
--       collect_set(tender_details_col) as tender_details,
--       collect_set(tokens_col) as tokens,
--       collect_set(ctfs_ecomm_flag_col) as ctfs_ecomm_flag,
--       collect_set(online_purchase_only_ind_col) as online_purchase_only_ind,
--       collect_set(ecomm_rn_cnt_col) as ecomm_rn_cnt,
--       collect_set(lms_transaction_hash_ctfs) as lms_transaction_hash_ctfs
-- from base_t
-- group by
-- ctfs_banner,ctfs_trans_dt,cia_store_num,hybris_order_nbr,ctfs_tran_no,ctfs_register_no,ctfs_store_num,isf_flag
-- ;
-- ---------------------------------------------------------------------------------
-- drop table if exists bw_customer_analytics2.prd_ctfs_stg_fglf_detail;
-- create table bw_customer_analytics2.prd_ctfs_stg_fglf_detail
-- as
-- with base as (
--         select
--                 ctfs_banner,
--                 ctfs_trans_dt,
--                 cia_store_num,
--                 ctfs_register_no, --ctfs_ref3
--                 case when ctfs_banner = 'PHL' then regexp_replace(substr(trim(retrieval_reference_nr), 9, 4), '^0*', '')
--                      else ctfs_tran_no end as ctfs_tran_no, --ctfs_ref5
--                 ctfs_store_num,
--                 isf_flag,
--                 retrieval_reference_nr,
--                 tender_details_col,
--                 tokens_col,
--                 MD5(CONCAT(
--                     coalesce(ctfs_store_num, ''), '*',
--                     coalesce(trandate, ''), '*',
--                     coalesce(register_no, ''), '*',
--                     coalesce(tran_no, ''), '*'))  as lms_transaction_hash_ctfs
--         from (
--             select
--                   ctfs_banner,
--                   ctfs_trans_dt,
--                   cia_store_num,
--                   ctfs_tran_no, -- join with pos_txn_id
--                   ctfs_register_no, -- join with register_no
--                   ctfs_store_num,
--                   isf_flag,
--                   retrieval_reference_nr,
--                   tender_details,
--                   tokens,
--                   replace(ctfs_trans_dt, '-','') as trandate,
--                   substr(trim(retrieval_reference_nr), 5, 3) as register_no,
--                   substr(trim(retrieval_reference_nr), 8, 5) as tran_no
--             from
--                 bw_customer_analytics2.prd_ctfs_total_fglf_detail
--                  ) t
--         LATERAL VIEW explode(tender_details) a AS tender_details_col
--         LATERAL VIEW explode(tokens) b AS tokens_col
-- )
--
-- select
--       ctfs_banner,
--       ctfs_trans_dt,
--       cia_store_num,
--       ctfs_register_no, --ctfs_ref3
--       ctfs_tran_no, --ctfs_ref5
--       ctfs_store_num,
--       isf_flag,
--       collect_set(retrieval_reference_nr) as retrieval_reference_nr,
--       collect_set(tender_details_col) as tender_details,
--       collect_set(tokens_col) as tokens,
--       collect_set(lms_transaction_hash_ctfs) as lms_transaction_hash_ctfs
-- from base
-- group by
-- ctfs_banner,ctfs_trans_dt,cia_store_num,ctfs_tran_no,ctfs_register_no,ctfs_store_num,isf_flag
-- ;
-- ----------------------------------------------------------------------------------
--
-- drop table if exists bw_customer_analytics2.prd_ctfs_stg_marks_detail;
-- create table bw_customer_analytics2.prd_ctfs_stg_marks_detail
-- as
-- with ctfs_instore_mks as (
-- SELECT *,
--                  MD5(CONCAT(
--                  coalesce(stor_nbr, ''), '*',
--                  coalesce(trandate, ''), '*',
--                  coalesce(register_no, ''), '*',
--                  coalesce(tran_no, ''), '*')) as lms_transaction_hash_ctfs
-- FROM (
--     SELECT *,
--             replace(ctfs_trans_dt, '-','') as trandate,
--             substr(ctfs_store_num,2,3) as stor_nbr,
--           substr(trim(retrieval_reference_nr), 5, 3) AS register_no,
--           substr(trim(retrieval_reference_nr), 8, 5) AS tran_no
--     FROM
--         bw_customer_analytics2.prd_ctfs_total_marks_detail
--     WHERE  substr(cia_store_num, 2, 3) != '344'
--     ) CTFS
-- ),
--
-- ctfs_ecomm_return_exchange_mks as (
-- SELECT *,
--      MD5(CONCAT(
--      coalesce(stor_nbr, ''), '*',
--      coalesce(trandate, ''), '*',
--      coalesce(register_no, ''), '*',
--      coalesce(tran_no, ''), '*')) as lms_transaction_hash_ctfs
-- FROM (
--     SELECT *,
--             replace(ctfs_trans_dt, '-','') as trandate,
--             substr(ctfs_store_num,2,3) as stor_nbr,
--           '999' AS register_no,
--           cast(hybris_order_nbr as string) AS tran_no
--     FROM
--         bw_customer_analytics2.prd_ctfs_total_marks_detail
--     WHERE substr(cia_store_num, 2, 3) = '344'
--     AND ctfs_transtype not in ('SALE', 'DEFERRED SALE')
--     ) CTFS
-- ),
--
-- ctfs_ecomm_initial_purchase_mks as (
-- SELECT *,
--      MD5(CONCAT(
--      coalesce(stor_nbr, ''), '*',
--      coalesce(trandate, ''), '*',
--      coalesce(register_no, ''), '*',
--      coalesce(tran_no, ''), '*')) as lms_transaction_hash_ctfs
-- FROM (
--     SELECT *,
--           substr(cia_store_num, 2, 3) as stor_nbr,
--           replace(ctfs_trans_dt, '-','') as trandate,
--           '999' AS register_no,
--           cast(hybris_order_nbr as string) AS tran_no
--     FROM
--         bw_customer_analytics2.prd_ctfs_total_marks_detail
--     WHERE substr(cia_store_num, 2, 3) = '344'
--     AND ctfs_transtype in ('SALE', 'DEFERRED SALE')
--     ) CTFS
-- ),
-- union_t as (
-- select * from ctfs_instore_mks
-- union all
-- select * from ctfs_ecomm_return_exchange_mks
-- union all
-- select * from ctfs_ecomm_initial_purchase_mks
-- ),
--
-- base as (
--       select
--               ctfs_banner,
--               ctfs_trans_dt,
--               cia_store_num,
--               hybris_order_nbr,
--               pos_trans_num,
--               ctfs_store_num,
--               retrieval_reference_nr,
--               tender_details_col,
--               isf_flag,
--               tokens_col,
--               lms_transaction_id,
--               lms_transaction_hash_ctfs
--         from
--              union_t
--         LATERAL VIEW explode(tender_details) a AS tender_details_col
--         LATERAL VIEW explode(tokens) b AS tokens_col
-- ),
--
-- base_t as (
-- select *,
--         case when hybris_order_nbr is not null and hybris_order_nbr !='NA' then 'Y' else 'N' end as ctfs_ecomm_flag_col,
--         case when tender_details_col['ctfs_transtype'] in ('SALE', 'DEFERRED SALE') then 'Y' else 'N' end as online_purchase_only_ind_col,
--         row_number() over (partition by tender_details_col['ctfs_transtype'], hybris_order_nbr order by ctfs_trans_dt) as ecomm_rn_cnt_col
-- from base
-- )
--
-- select
--       ctfs_banner,
--       ctfs_trans_dt,
--       cia_store_num,
--       ctfs_store_num,
--       hybris_order_nbr,
--       pos_trans_num,
--       collect_set(retrieval_reference_nr) as retrieval_reference_nr,
--       isf_flag,
--       collect_set(tender_details_col) as tender_details,
--       collect_set(tokens_col) as tokens,
--       collect_set(ctfs_ecomm_flag_col) as ctfs_ecomm_flag,
--       collect_set(online_purchase_only_ind_col) as online_purchase_only_ind,
--       collect_set(ecomm_rn_cnt_col) as ecomm_rn_cnt,
--       lms_transaction_id,
--       collect_set(lms_transaction_hash_ctfs) as lms_transaction_hash_ctfs
-- from base_t
-- group by
-- ctfs_banner,ctfs_trans_dt,cia_store_num,hybris_order_nbr,pos_trans_num,ctfs_store_num,isf_flag,lms_transaction_id
-- ;
-- ----------------------------------------------------------------------------------
--
-- drop table if exists bw_customer_analytics2.prd_ctfs_stg_ctp_detail;
-- create table bw_customer_analytics2.prd_ctfs_stg_ctp_detail
-- as
-- with base as (
--       select
--               ctfs_banner,
--               ctfs_trans_dt,
--               cia_store_num,
--               terminal_id,
--               auth_id_rsp,
--               ctfs_seq_num,
--               tender_details_col,
--               isf_flag,
--               tokens_col,
--               lpad(ctfs_seq_num, 4, '0') as ctfs_seq_num_md5
--         from
--             bw_customer_analytics2.prd_ctfs_total_ctp_detail
--         LATERAL VIEW explode(tender_details) a AS tender_details_col
--         LATERAL VIEW explode(tokens) b AS tokens_col
-- )
--
-- select
--       ctfs_banner,
--       ctfs_trans_dt,
--       cia_store_num,
--       terminal_id,
--       auth_id_rsp,
--       ctfs_seq_num,
--       collect_set(tender_details_col) as tender_details,
--       isf_flag,
--       collect_set(tokens_col) as tokens,
--       collect_set(MD5(CONCAT(coalesce(terminal_id, ''), '*',
--                 coalesce(cia_store_num, ''), '*',
--                 coalesce(cast(ctfs_trans_dt as string), ''), '*',
--                 coalesce(auth_id_rsp, ''), '*',
--                 coalesce(ctfs_seq_num_md5, ''), '*'))) as lms_transaction_hash_ctfs
-- from base
-- group by
-- ctfs_banner,ctfs_trans_dt,cia_store_num,terminal_id,auth_id_rsp,ctfs_seq_num,isf_flag
;