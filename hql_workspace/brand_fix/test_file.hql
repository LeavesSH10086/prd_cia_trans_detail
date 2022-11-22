drop table if exists  bw_customer_analytics2.ay_test_spark_lateral;

create table bw_customer_analytics2.ay_test_spark_lateral as
with base as (
        select
        ctfs_banner,ctfs_trans_dt,cia_store_num,cast(cast(substr(ctfs_cashier_id, -4, 4) as int) as string) as cashier_str,
        ctfs_register_id,hybris_order_nbr,isf_flag,
        tender_details_col,
        tokens_col
        from bw_customer_analytics.prd_ctfs_total_ctr
         LATERAL VIEW explode(tender_details) a AS tender_details_col
         LATERAL VIEW explode(tokens) b AS tokens_col
        where
        ctfs_banner = 'CTR'
        and
        ctfs_trans_dt = '2022-09-12'
        and
        cia_store_num = '70'
        and cast(cast(substr(ctfs_cashier_id, -4, 4) as int) as string)  = '4312'
        and ctfs_register_id = '110'
        and hybris_order_nbr is null
        and isf_flag = 'N')

        select ctfs_banner,ctfs_trans_dt,cia_store_num,cashier_str,
        ctfs_register_id,hybris_order_nbr,
        collect_set(tender_details_col) as tender_details,
        isf_flag,
        collect_set(tokens_col) as tokens
        from base
        group by
        ctfs_banner,ctfs_trans_dt,cia_store_num,cashier_str,
        ctfs_register_id, hybris_order_nbr,isf_flag;

-- beeline -f /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/brand_fix/test_file.hql