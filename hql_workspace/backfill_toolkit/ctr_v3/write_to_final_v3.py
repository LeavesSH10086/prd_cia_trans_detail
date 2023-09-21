
import sys, os

sys.path.append(os.getcwd())

from pyspark import SparkConf, SparkContext

from pyspark.sql import HiveContext, SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta
from pyspark.sql.types import StringType, IntegerType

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
    hc.sql("SET hive.mapred.supports.subdirectories=true")
    hc.sql("SET mapreduce.input.fileinputformat.input.dir.recursive=true")

    main_table = hc.sql("""
    select * from
    -- bw_customer_analytics2.ay_test_product_issuance_ctr
    -- bw_customer_analytics2.ay_test_product_issuance_fgl
    -- bw_customer_analytics2.ay_test_product_issuance_mks
    -- bw_customer_analytics2.ay_test_product_issuance_ctp
    bw_customer_analytics2.ay_test_product_issuance_fglf
    where p_banner IN 
    --('CTR', 'PTY')
    -- ('SPC', 'ATM', 'PHL')
    -- ('MRK')
    -- ('CTP')
    ('ATF',
    'BM',
    'INT',
    'SRF',
    '__HIVE_DEFAULT_PARTITION__',
    'EH',
    'HOC',
    'SEF')
    and p_trans_dateid BETWEEN '20220101' AND '20230831' 
    """)

    tbl_path = '/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail'

    (main_table
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode('append')
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet(tbl_path)
     )


# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/write_to_final_v3.py