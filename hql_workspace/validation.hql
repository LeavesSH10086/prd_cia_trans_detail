

drop table bw_customer_analytics_preprod.prd_cia_transaction_detail;

create table bw_customer_analytics_preprod.prd_cia_transaction_detail like
bw_customer_analytics_preprod.cia_transaction_detail

MSCK REPAIR TABLE bw_customer_analytics_preprod.prd_cia_transaction_detail;

-- hdfs dfs -cp /business_workspace/encrypted/customer_analytics_preprod/database/cia_transaction_detail/* /business_workspace/encrypted/cu
-- stomer_analytics_preprod/database/prd_cia_transaction_detail


drop table bw_customer_analytics_preprod.prd_cia_transaction_summary;

CREATE TABLE bw_customer_analytics_preprod.prd_cia_transaction_summary
LIKE bw_customer_analytics_preprod.cia_transaction_summary


-- hdfs dfs -cp /business_workspace/encrypted/customer_analytics_preprod/database/cia_transaction_summary/* /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary

MSCK REPAIR TABLE bw_customer_analytics_preprod.prd_cia_transaction_summary;





create table bw_customer_analytics_preprod.prd_cia_transaction_detail like
bw_customer_analytics_preprod.cia_transaction_detail;



create table bw_customer_analytics_preprod.prd_cia_transaction_detail_ctr like
bw_customer_analytics_preprod.cia_transaction_detail_ctr;


drop table bw_customer_analytics_preprod.prd_cia_transaction_detail;

create table bw_customer_analytics_preprod.prd_cia_transaction_detail like
bw_customer_analytics_preprod.cia_transaction_detail



SHOW CREATE TABLE bw_customer_analytics2.v_tmp_pos_detail_fgl;







CREATE VIEW `bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl` AS select `a`.`store_num`,

            `a`.`transaction_id`,

            `a`.`pos_str`,

            `a`.`ecomm_order_id`,

            `a`.`ecomm_return_flag`,

            `a`.`transaction_no`,

            `a`.`day_dt`,

            `a`.`p_trans_monthid`,

            `a`.`str_date`,

            `a`.`register_num`,

            `a`.`cashier_no`,

            `a`.`transaction_date`,

            `a`.`ecomm_flag`,

            `a`.`ecomm_store_flag`,

            `a`.`pos_transaction_id`,

            `a`.`line_action`,

            `a`.`product_num`,

            `a`.`upc_no`,

            (sum(`a`.`transaction_unit_price_amt` * `a`.`quantity`) / sum(`a`.`quantity`)) as `transaction_unit_price_amt`,

            sum(`a`.`price` * `a`.`quantity`) / sum(`a`.`quantity`) as `price`,

            `a`.`partition_batch_ts`

        , cast(sum(`a`.`quantity`) as double) as `units`

        , cast(sum(`a`.`sales`) as double) as `sales`

    from `bw_customer_analytics2`.`prd_d_tmp_fgl_pos_detail` `a`

    GROUP BY `a`.`store_num`,

            `a`.`transaction_id`,

            `a`.`pos_str`,

            `a`.`ecomm_order_id`,

            `a`.`ecomm_return_flag`,

            `a`.`transaction_no`,

            `a`.`day_dt`,

            `a`.`p_trans_monthid`,

            `a`.`str_date`,

            `a`.`register_num`,

            `a`.`cashier_no`,

            `a`.`line_action`,

            `a`.`transaction_date`,

            `a`.`ecomm_flag`,

            `a`.`ecomm_store_flag`,

            `a`.`pos_transaction_id`,

            `a`.`product_num`,

            `a`.`upc_no`,

            `a`.`partition_batch_ts`
