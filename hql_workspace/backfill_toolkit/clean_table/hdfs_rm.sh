

hdfs dfs -rm -r hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/bk_cia_transaction_detail_2021/
hdfs dfs -rm -r hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/bk_cia_transaction_detail_2021_ctr/
hdfs dfs -rm -r hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/bk_cia_transaction_detail_2022_ctr/

hdfs dfs -rm -r hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/

hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_stg_cia_transaction_summary_test_old
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_stg_cia_transaction_summary_test_new
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_stg_cia_transaction_summary_test_new1
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_stg_cia_transaction_summary_test_new2
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_stg_cia_transaction_summary_test_new3
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_stg_cia_transaction_summary_test_new4
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_stg_cia_transaction_summary_test_new5
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_cia_transaction_summary_test_new6
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_cia_transaction_summary_test_new7
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_cia_transaction_summary_test_new8
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/ncr_cia_transaction_summary_hash


DROP TABLE IF EXISTS bw_customer_analytics_preprod.

;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_stg_cia_transaction_summary_test_old;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_stg_cia_transaction_summary_test_new;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_stg_cia_transaction_summary_test_new1;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_stg_cia_transaction_summary_test_new2;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_stg_cia_transaction_summary_test_new3;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_stg_cia_transaction_summary_test_new4;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_stg_cia_transaction_summary_test_new5;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_cia_transaction_summary_test_new6;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_cia_transaction_summary_test_new7;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_cia_transaction_summary_test_new8;
DROP TABLE IF EXISTS bw_customer_analytics_preprod.ncr_cia_transaction_summary_hash;