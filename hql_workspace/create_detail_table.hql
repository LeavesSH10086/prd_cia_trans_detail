SHOW CREATE TABLE bw_customer_analytics_preprod.cia_transaction_detail;

-- hdfs dfs -rm -r /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail
DROP TABLE bw_customer_analytics_preprod.prd_cia_transaction_detail;

CREATE EXTERNAL TABLE `bw_customer_analytics_preprod.prd_cia_transaction_detail`(
  `banner` string,
  `store_num` string,
  `lms_transaction_id` string,
  `loyalty_card_num` string,
  `transactiontype` string,
  `product_number` string,
  `digital_product_p_code` string,
  `transaction_unit_price_amt` double,
  `price` double,
  `cost` double,
  `deal_num` string,
  `deal_year` string,
  `ecomm_order_id` string,
  `order_cancel_ind` string,
  `ecomm_flag` string,
  `quantity` double,
  `sales` double,
  `transaction_time` int,
  `transaction_date` date,
  `weight` double,
  `store_name` string,
  `store_province` string,
  `store_city` string,
  `store_status` string,
  `store_postal_code` string,
  `store_fsa` string,
  `division_cd` string,
  `lob_cd` string,
  `sub_lob_cd` string,
  `category_cd` string,
  `subcategory_cd` string,
  `fineline_cd` string,
  `brand_name` string,
  `sub_brand_name` string,
  `other_bonuscode_detail` array<map<string,string>>,
  `product_bonuscode_detail` array<map<string,string>>,
  `other_loyaltycurrency_earned` double,
  `product_loyaltycurrency_earned` double,
  `total_loyaltycurrency_earned` double,
  `loyaltycurrency_redeemed` double)z
PARTITIONED BY (
  `p_banner` string,
  `p_trans_monthid` string,
  `p_trans_dateid` string)
STORED AS PARQUET
LOCATION
  'hdfs://hadoopprod/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail'
TBLPROPERTIES("external.table.purge"="true");

MSCK REPAIR TABLE bw_customer_analytics_preprod.prd_cia_transaction_detail;