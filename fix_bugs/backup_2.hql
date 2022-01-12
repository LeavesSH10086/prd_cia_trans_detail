create table bw_customer_analytics_preprod.test_cia_transaction_detail like bw_customer_analytics_preprod.prd_cia_transaction_detail;



hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=CTR/

hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTR/p_trans_dateid=20211008/part-00100-e1ecdac8-7a3a-4fc1-97f3-01f0cf658912.c000.snappy.parquet






hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTR/p_trans_dateid=20211008/part-00100-e1ecdac8-7a3a-4fc1-97f3-01f0cf658912.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=CTR/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTR/p_trans_dateid=20211015/part-00102-0e357dc5-2bcc-465e-be4b-1e7740a80923.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=CTR/p_trans_dateid=20211015/

hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211008/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211008/



hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211015/
hdfs dfs -mkdir -p /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211015/

hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211008/part-00144-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet


hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211008/part-00144-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211008/part-00091-894ab93a-4c2b-4ee8-a455-36117bf17577.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211008/part-00179-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211008/part-00181-b3ad6a57-8e07-49f2-8ded-821f64ad3723.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211008/part-00055-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211008/part-00152-1f2d28f6-de9e-49c4-83e6-05b4be73a20c.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211008/part-00137-b3ad6a57-8e07-49f2-8ded-821f64ad3723.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211008/part-00022-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211008/part-00140-a8494eb0-1530-4b96-adcd-30406200fb1c.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211008/part-00185-e1ecdac8-7a3a-4fc1-97f3-01f0cf658912.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211008/part-00051-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211008/part-00054-894ab93a-4c2b-4ee8-a455-36117bf17577.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211008/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211008/part-00010-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211008/



-rw-r--r--   4 yanwy.weiran hdfs      74361 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211008/part-00144-4a1ddbdd-7718-4c7a-bc5c-a11a11e44851.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs      74659 2021-11-17 11:58 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211008/part-00144-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs     177362 2021-11-17 11:57 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211008/part-00091-894ab93a-4c2b-4ee8-a455-36117bf17577.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs     177598 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211008/part-00091-8e565ad0-ea10-45c0-9fff-1eb05f809040.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs      47062 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211008/part-00179-4a1ddbdd-7718-4c7a-bc5c-a11a11e44851.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs      46914 2021-11-17 11:58 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211008/part-00179-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs   20829586 2021-11-17 11:55 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211008/part-00181-b3ad6a57-8e07-49f2-8ded-821f64ad3723.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs   20837453 2021-11-17 12:41 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211008/part-00181-c66aab01-4089-4032-8cfa-5983dca336b9.c000.snappy.parquet
Found 1 items
-rw-r--r--   4 yanwy.weiran hdfs   51143693 2021-11-17 12:42 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTR/p_trans_dateid=20211008/part-00100-21b8f634-47dc-47ec-a893-9457c318e3d5.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs      33803 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211008/part-00055-4a1ddbdd-7718-4c7a-bc5c-a11a11e44851.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs      33773 2021-11-17 11:58 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211008/part-00055-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs   24912852 2021-11-17 12:44 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211008/part-00152-164d4a8b-5368-4e42-a45d-2af56da1876e.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs   24912852 2021-11-17 11:59 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211008/part-00152-1f2d28f6-de9e-49c4-83e6-05b4be73a20c.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs     219526 2021-11-17 11:55 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211008/part-00137-b3ad6a57-8e07-49f2-8ded-821f64ad3723.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs     219121 2021-11-17 12:41 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211008/part-00137-c66aab01-4089-4032-8cfa-5983dca336b9.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs      41737 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211008/part-00022-4a1ddbdd-7718-4c7a-bc5c-a11a11e44851.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs      41388 2021-11-17 11:58 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211008/part-00022-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs    4164730 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211008/part-00140-365b30fd-8177-48f0-a46a-277a6f28d16f.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs    4156950 2021-11-17 11:58 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211008/part-00140-a8494eb0-1530-4b96-adcd-30406200fb1c.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs    1970537 2021-11-17 12:42 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211008/part-00185-21b8f634-47dc-47ec-a893-9457c318e3d5.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs    1969045 2021-11-17 11:56 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211008/part-00185-e1ecdac8-7a3a-4fc1-97f3-01f0cf658912.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs    1764108 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211008/part-00051-4a1ddbdd-7718-4c7a-bc5c-a11a11e44851.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs    1754978 2021-11-17 11:58 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211008/part-00051-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs    4517052 2021-11-17 11:57 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211008/part-00054-894ab93a-4c2b-4ee8-a455-36117bf17577.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs    4519409 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211008/part-00054-8e565ad0-ea10-45c0-9fff-1eb05f809040.c000.snappy.parquet
Found 2 items
-rw-r--r--   4 yanwy.weiran hdfs     124436 2021-11-17 12:43 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211008/part-00010-4a1ddbdd-7718-4c7a-bc5c-a11a11e44851.c000.snappy.parquet
-rw-r--r--   4 yanwy.weiran hdfs     124657 2021-11-17 11:58 /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211008/part-00010-a28e16e6-3d79-453e-bc42-a2d9332ba463.c000.snappy.parquet

(base) [yanwy.weiran@p9cpwpds6e1 ~]$  hdfs dfs -ls /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=*/p_trans_dateid=20211015/

Found 2 items
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211015/part-00002-4547564c-2658-4a12-9b56-5c1208a437f1.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATF/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211015/part-00122-a959fb7e-d5e7-4e97-a789-f2d4b5709f9e.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=ATM/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211015/part-00023-4547564c-2658-4a12-9b56-5c1208a437f1.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=BM/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211015/part-00003-778fb137-6014-4b75-8382-57d133e804ea.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=CTP/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211015/part-00069-4547564c-2658-4a12-9b56-5c1208a437f1.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EH/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211015/part-00160-17394ee7-d04b-4405-9f45-10c4aad44e12.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=EXT/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211015/part-00012-778fb137-6014-4b75-8382-57d133e804ea.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=HUS/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211015/part-00177-4547564c-2658-4a12-9b56-5c1208a437f1.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=INT/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211015/part-00088-1fa8e257-0ce8-4b2c-ba3e-7209c77f69cc.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=MRK/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211015/part-00131-0e357dc5-2bcc-465e-be4b-1e7740a80923.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=PTY/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211015/part-00103-4547564c-2658-4a12-9b56-5c1208a437f1.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SEF/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211015/part-00075-a959fb7e-d5e7-4e97-a789-f2d4b5709f9e.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SPC/p_trans_dateid=20211015/
hdfs dfs -mv /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211015/part-00019-4547564c-2658-4a12-9b56-5c1208a437f1.c000.snappy.parquet /business_workspace/encrypted/customer_analytics_preprod/database/bk_prd_cia_transaction_summary/p_banner=SRF/p_trans_dateid=20211015/



hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c
hdfs dfs -mv  c




