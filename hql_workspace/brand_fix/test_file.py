'''

'''

import sys, os

sys.path.append(os.getcwd())

from pyspark import SparkConf, SparkContext

from pyspark.sql import HiveContext, SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta
from pyspark.sql.types import StringType, IntegerType

if __name__ == '__main__':
    print("starting back up")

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
    hc.sql("SET hive.mapred.supports.subdirectories=true")
    hc.sql("SET mapreduce.input.fileinputformat.input.dir.recursive=true")

    main_table = hc.sql("""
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
        ctfs_register_id, hybris_order_nbr,isf_flag
    """)

    (main_table
     .write.mode('overwrite')
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .saveAsTable('bw_customer_analytics2.ay_test_spark_lateral'))

    # SHOW CREATE TABLE bw_customer_analytics_preprod.cia_transaction_summary
# conda deactivate;
# clean space:
# hdfs dfs -rm -r hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/bk_cia_transaction_detail_2021/

# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/brand_fix/test_file.py