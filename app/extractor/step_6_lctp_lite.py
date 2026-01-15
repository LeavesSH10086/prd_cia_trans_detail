'''
For daily iHUB refresh
Date range: 2023-01-01 to date
'''

import sys, os

sys.path.append(os.getcwd())

from pyspark import SparkConf, SparkContext

from pyspark.sql import HiveContext, SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta, date
from pyspark.sql.types import StringType, IntegerType

if __name__ == '__main__':
    print("starting back up")

    conf = SparkConf()
    conf.setAppName("Prepare LCTP Detail for Last 35 days")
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

    today = date.today()
    start_date = today - timedelta(days=35)
    today_str = today.strftime('%Y%m%d')
    start_date_str = start_date.strftime('%Y%m%d')

    print(f"------------------------The dates are from {start_date_str} to {today_str}---------------------------")
    print(f"------------------------where p_trans_dateid between '{start_date_str}' and '{today_str}'-----------------------------")

    main_table = hc.sql(f"""
                        select * from bw_customer_analytics_preprod.prd_cia_transaction_detail
                        where 
                        p_trans_dateid between '{start_date_str}' and '{today_str}'
                        """)

    (main_table.repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode('append')
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
    .parquet(
        'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail_lit')
    )

    hc.sql("""MSCK REPAIR TABLE bw_customer_analytics_preprod.prd_cia_transaction_detail_lit""")

    # SHOW CREATE TABLE bw_customer_analytics_preprod.cia_transaction_summary
# conda deactivate;
# clean space:
# hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail_lit

# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/app/extractor/step_6_lctp_lite.py