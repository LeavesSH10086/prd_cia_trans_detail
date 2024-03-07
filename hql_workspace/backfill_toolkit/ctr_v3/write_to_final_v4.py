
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


    main_table = hc.sql("""
    select  
    *
    from
    -- bw_customer_analytics_preprod.bk_cia_transaction_detail_20200101_20211231
    bw_customer_analytics_preprod.bk_cia_transaction_detail_20220101_20240124 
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
    where p_trans_dateid BETWEEN '20220101' AND '20240124' 
    -- where p_trans_dateid BETWEEN '20220101' AND '20240301' 
    """)

    tbl_path = '/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail'

    # main_table.select(*col_list).printSchema()

    (main_table
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode('append')
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet(tbl_path)
     )


# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/write_to_final_v3.py
# spark-submit --master yarn /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v3/write_to_final_v4.py