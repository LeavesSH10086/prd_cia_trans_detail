
import sys, os

sys.path.append(os.getcwd())

from pyspark import SparkConf, SparkContext

from pyspark.sql import HiveContext, SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta
from pyspark.sql.types import IntegerType, DoubleType, ArrayType, StringType, DateType, LongType,MapType

if __name__ == '__main__':
    print("starting Roll Back")

    conf = SparkConf()
    conf.setAppName("bk cia detail 2 years")
    print("This is the name of the script: ", sys.argv[0])

    minExecutors = 25
    maxExecutors = 200

    conf.set("spark.shuffle.service.enabled", True)
    conf.set("spark.dynamicAllocation.enabled", True)
    conf.set("spark.dynamicAllocation.minExecutors", minExecutors)
    conf.set("spark.dynamicAllocation.maxExecutors", maxExecutors)
    conf.set("spark.dynamicAllocation.enabled", True)

    conf.set("spark.executor.memory", "20g")
    conf.set("spark.driver.memory", "30g")
    conf.set("spark.driver.cores", 4)

    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")

    hc = HiveContext(sc)

    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    # hc.setConf("parquet.avro.write-old-list-structure", "false")

    hc.sql("SET hive.mapred.supports.subdirectories=true")
    hc.sql("SET mapreduce.input.fileinputformat.input.dir.recursive=true")


    col_list = [col('banner').cast(StringType()),
                col('store_num').cast(StringType()),
                col('lms_transaction_id').cast(StringType()),
                col('loyalty_card_num').cast(StringType()),
                col('transactiontype').cast(StringType()),
                col('product_number').cast(StringType()),
                col('digital_product_p_code').cast(StringType()),
                col('upc_no').cast(StringType()),
                col('transaction_unit_price_amt').cast(DoubleType()),
                col('price').cast(DoubleType()),
                col('cost').cast(DoubleType()),
                col('deal_num').cast(StringType()),
                col('deal_year').cast(StringType()),
                col('national_deal_num').cast(StringType()),
                col('national_deal_year').cast(StringType()),
                col('ecomm_order_id').cast(StringType()),
                col('order_cancel_ind').cast(StringType()),
                col('ecomm_flag').cast(StringType()),
                col('quantity').cast(DoubleType()),
                col('sales').cast(DoubleType()),
                col('transaction_time').cast(IntegerType()),
                col('transaction_date').cast(DateType()),
                col('weight').cast(DoubleType()),
                col('store_name').cast(StringType()),
                col('store_province').cast(StringType()),
                col('store_city').cast(StringType()),
                col('store_status').cast(StringType()),
                col('store_postal_code').cast(StringType()),
                col('store_fsa').cast(StringType()),
                col('division_cd').cast(StringType()),
                col('lob_cd').cast(StringType()),
                col('alt_lob_cd').cast(StringType()),
                col('sub_lob_cd').cast(StringType()),
                col('category_cd').cast(StringType()),
                col('subcategory_cd').cast(StringType()),
                col('fineline_cd').cast(StringType()),
                col('brand_name').cast(StringType()),
                col('sub_brand_name').cast(StringType()),
                col('other_bonuscode_detail'),
                col('product_bonuscode_detail'),
                col('other_loyaltycurrency_earned').cast(DoubleType()),
                col('product_loyaltycurrency_earned').cast(DoubleType()),
                col('total_loyaltycurrency_earned').cast(DoubleType()),
                col('loyaltycurrency_redeemed').cast(DoubleType()),
                col('gift_card_redeem_flag').cast(StringType()),
                col('gift_card_redeem_details').cast(ArrayType(MapType(StringType(), StringType()))),
                col('gift_card_purchase_flag').cast(StringType()),
                col('gift_card_purchase_details').cast(ArrayType(MapType(StringType(), StringType()))),
                col('coupon_flag').cast(StringType()),
                col('coupon_details').cast(ArrayType(MapType(StringType(), StringType()))),
                col('p_banner').cast(StringType()),
                col('p_trans_monthid').cast(StringType()),
                col('p_trans_dateid').cast(StringType()),
                col('tokens').cast(ArrayType(StringType())),
                col('lms_transaction_hash_ctfs').cast(ArrayType(StringType()))
                ]

    main_table = hc.sql("""
    select  
-- banner ,
-- store_num ,
-- lms_transaction_id , --
-- loyalty_card_num ,
-- transactiontype ,
-- product_number , --
-- digital_product_p_code ,
-- upc_no ,
-- transaction_unit_price_amt ,
-- price ,
-- cost ,
-- deal_num ,
-- deal_year ,
-- national_deal_num ,
-- national_deal_year ,
-- ecomm_order_id ,
-- order_cancel_ind ,
-- ecomm_flag ,
-- quantity ,
-- sales ,
-- transaction_time , --
-- transaction_date , --
-- weight ,
-- store_name ,
-- store_province ,
-- store_city ,
-- store_status ,
-- store_postal_code ,
-- store_fsa ,
-- division_cd ,
-- lob_cd ,
-- alt_lob_cd ,
-- sub_lob_cd ,
-- category_cd ,
-- subcategory_cd ,
-- fineline_cd ,
-- brand_name ,
-- sub_brand_name ,
-- other_bonuscode_detail ,
-- product_bonuscode_detail ,
-- other_loyaltycurrency_earned ,
-- product_loyaltycurrency_earned ,
-- total_loyaltycurrency_earned ,
-- loyaltycurrency_redeemed ,
-- tokens ,
-- lms_transaction_hash_ctfs ,
-- gift_card_redeem_flag ,
-- gift_card_redeem_details ,
-- gift_card_purchase_flag ,
-- gift_card_purchase_details ,
-- coupon_flag ,
-- coupon_details ,
-- p_banner ,
-- p_trans_monthid ,
-- p_trans_dateid 
    *
    from
    bw_customer_analytics_preprod.qat_cia_transaction_detail 
    -- where p_banner IN 
    --('CTR', 'PTY')
    -- ('SPC', 'ATM', 'PHL')
    -- ('MRK')
    -- ('CTP')
    -- ('ATF',
    -- 'BM',
    -- 'INT',
    -- 'SRF',
    -- '__HIVE_DEFAULT_PARTITION__',
    -- 'EH',
    -- 'HOC',
    -- 'SEF')
    -- where p_trans_dateid BETWEEN '20200101' AND '20211231' 
    where p_trans_dateid BETWEEN '20200101' AND '20240318' 
    -- where p_trans_dateid BETWEEN '20220101' AND '20240318' 
    """)

    tbl_path = '/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail'

    # main_table.select(*col_list).printSchema()

    (main_table
     # .select(*col_list)
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode('append')
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     # .option('dropFieldIfAllNull', True)
     .parquet(tbl_path)
     )


# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/write_to_final_v3.py
# spark-submit --master yarn /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/write_to_final_v3.py