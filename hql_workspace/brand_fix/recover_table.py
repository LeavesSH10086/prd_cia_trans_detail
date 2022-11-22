'''
PHL NEED TO OVERWRITE
MRK NEED TO CHECK
Date range: 2020-01-01 to 2022-05-30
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
    select * from bw_customer_analytics_preprod.bk_cia_transaction_detail_2021_ctr
    where p_banner IN ('CTR', 'PTY')
    and p_trans_dateid between '20210101' and '20211231'
    """)

    tbl_path = 'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail'
    mode = 'append'

    (main_table
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode(mode)
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet(tbl_path))


    # (main_table
    #  .write.mode('overwrite')
    #  .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
    #  .option("maxRecordsPerFile", 1000000)
    #  .saveAsTable('bw_customer_analytics_preprod.bk_cia_transaction_detail_2021_ctr'))

    # SHOW CREATE TABLE bw_customer_analytics_preprod.cia_transaction_summary
# conda deactivate;
# clean space:
# hdfs dfs -rm -r hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/bk_cia_transaction_detail_2021/

# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/brand_fix/recover_table.py