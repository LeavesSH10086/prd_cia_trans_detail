"""
To split time wasting step seperately
spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_5_create_final_table.py O 20231205000000 50 350 qat
"""
# import constants
# import utils

import sys
from pyspark import SparkConf, SparkContext

import sys, os

sys.path.append(os.getcwd())

from pyspark.sql import HiveContext
from pyspark.sql.functions import *
from datetime import datetime, timedelta
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, DoubleType, ArrayType, StringType, DateType, LongType
import time
import subprocess

# import modules.constants as constants
# sys.path.append("/home/yanwy.weiran/projects/prd_cia_trans_detail/")
# sys.path.append("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
# from app.configuration.config import CiaTransDetailConfig
# from app.transformer import utils
# sys.path.remove("/home/yanwy.weiran/projects/prd_cia_trans_detail/")
# sys.path.remove("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
### For QAT
sys.path.append("/home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/")
sys.path.append("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
from app.configuration.config import CiaTransDetailConfig
from app.transformer import utils
sys.path.remove("/home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/")
sys.path.remove("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")





if __name__ == '__main__':
    start_time = time.time()
    conf = SparkConf()
    conf.setAppName("step5_ctp_product_issuance")
    print("This is the name of the script: ", sys.argv[0])
    print("initial_load: {}".format(str(sys.argv[1])))
    print("minExecutors: {}".format(str(sys.argv[3])))
    print("maxExecutors: {}".format(sys.argv[4]))
    print("last_batch_ts: {}".format(sys.argv[2]))
    minExecutors = int(sys.argv[3])
    maxExecutors = int(sys.argv[4])
    load_type = str.upper(sys.argv[1])
    last_batch_ts = sys.argv[2]

    print("Environment Variables: {}".format(sys.argv[5]))
    # ENV: prd / qat
    env_code = sys.argv[5]

    conf.set("spark.shuffle.service.enabled", True)
    conf.set("spark.dynamicAllocation.enabled", True)
    conf.set("spark.dynamicAllocation.minExecutors", minExecutors)
    conf.set("spark.dynamicAllocation.maxExecutors", maxExecutors)

    conf.set("spark.executor.memory", "30g")
    conf.set("spark.driver.memory", "8g")
    conf.set("spark.executor.cores", 5)
    conf.set("spark.driver.cores", 5)
    conf.set('spark.yarn.executor.memoryOverhead', '689')
    conf.set('spark.yarn.driver.memoryOverhead', '1024')

    # conf.set("spark.executor.memory", "18g")
    # conf.set("spark.executor.instances", 20)
    # conf.set("spark.driver.memory", "50g")
    # conf.set("spark.executor.cores", 5)
    conf.set("spark.driver.cores", 8)

    # conf.set("spark.yarn.executor.memoryOverhead", "")

    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    # sc.setCheckpointDir("/tmp")
    # os.system('yarn application -movetoqueue {app} -queue default'.format(app=sc.applicationId))
    hc = HiveContext(sc)

    hc.setConf("spark.sql.autoBroadcastJoinThreshold", -1)
    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    hc.setConf("spark.sql.parquet.writeLegacyFormat", "true")
    hc.setConf("spark.sql.broadcastTimeout", "36000")

    constants = CiaTransDetailConfig()

    dbname, tblname = constants.TRANSACTION_DETAIL[env_code].lower().split('.')

    if load_type == 'O':
        suffix = ''
        mode = 'append'
    elif load_type == 'I':
        suffix = '_backfill_ctp_20141028_20171130'
        mode = 'overwrite'
    elif load_type == 'D':
        suffix = '_backfill_ctp_20171201_20181231'
        mode = 'overwrite'

    print(dbname)
    print(tblname)
    print(suffix)

    # hc.sql("""drop table bw_customer_analytics_preprod.{tbl}{suf}""".format(tbl=tblname, suf=suffix))

    # (hc.sql("""CREATE EXTERNAL TABLE IF NOT EXISTS bw_customer_analytics_preprod.{tbl}{suf}
    #                 (
    #                   banner string,
    #                   store_num string,
    #                   lms_transaction_id string, --
    #                   loyalty_card_num string,
    #                   epcl_profileid string,
    #                   enrollment_status string,
    #                   epcl_cardstatus string,
    #                   suspendedflag string,
    #                   transactiontype string,
    #                   product_number string, --
    #                   digital_product_p_code string,
    #                   upc_no string,
    #                   transaction_unit_price_amt double,
    #                   price double,
    #                   cost double,
    #                   deal_num string,
    #                   deal_year string,
    #                   national_deal_num string,
    #                   national_deal_year string,
    #                   ecomm_order_id string,
    #                   order_cancel_ind string,
    #                   ecomm_flag string,
    #                   quantity double,
    #                   sales double,
    #                   transaction_time int, --
    #                   transaction_date date, --
    #                   weight double,
    #                   store_name string,
    #                   store_province string,
    #                   store_city string,
    #                   store_status string,
    #                   store_postal_code string,
    #                   store_fsa string,
    #                   division_cd string,
    #                   lob_cd string,
    #                   alt_lob_cd string,
    #                   sub_lob_cd string,
    #                   category_cd string,
    #                   subcategory_cd string,
    #                   fineline_cd string,
    #                   brand_name string,
    #                   sub_brand_name string,
    #                   other_bonuscode_detail array<map<string,string>>,
    #                   product_bonuscode_detail array<map<string,string>>,
    #                   other_loyaltycurrency_earned double,
    #                   product_loyaltycurrency_earned double,
    #                   total_loyaltycurrency_earned double,
    #                   loyaltycurrency_redeemed double,
    #                   tokens array<string>,
    #                   lms_transaction_hash_ctfs array<string>,
    #                   gift_card_redeem_flag string,
    #                   gift_card_redeem_details array<map<string,string>>,
    #                   gift_card_purchase_flag string,
    #                   gift_card_purchase_details array<map<string,string>>,
    #                   coupon_flag string,
    #                   coupon_details array<map<string,string>>)
    #                 PARTITIONED BY (
    #                   p_banner string,
    #                   p_trans_monthid string,
    #                   p_trans_dateid string)
    #                 STORED AS PARQUET
    #                 LOCATION
    #                   'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/{tbl}{suf}'
    #                 TBLPROPERTIES ('external.table.purge'='false')
    #
    #                   """.format(
    #     tbl=tblname, suf=suffix)))

    # For EPCL, remove the temporary code and uncomment above original code once finished.
    hc.sql("""drop table if exists bw_customer_analytics2.hz_epcl_test_case_cia_transaction_detail""")
    (hc.sql("""CREATE EXTERNAL TABLE IF NOT EXISTS bw_customer_analytics2.hz_epcl_test_case_cia_transaction_detail
                        (
                          banner string,
                          store_num string,
                          lms_transaction_id string, --
                          loyalty_card_num string,
                          epcl_profileid string,
                          enrollment_status string,
                          epcl_cardstatus string,
                          suspendedflag string,
                          transactiontype string,
                          product_number string, --
                          digital_product_p_code string,
                          upc_no string,
                          transaction_unit_price_amt double,
                          price double,
                          cost double,
                          deal_num string,
                          deal_year string,
                          national_deal_num string,
                          national_deal_year string,
                          ecomm_order_id string,
                          order_cancel_ind string,
                          ecomm_flag string,
                          quantity double,
                          sales double,
                          transaction_time int, --
                          transaction_date date, --
                          weight double,
                          store_name string,
                          store_province string,
                          store_city string,
                          store_status string,
                          store_postal_code string,
                          store_fsa string,
                          division_cd string,
                          lob_cd string,
                          alt_lob_cd string,
                          sub_lob_cd string,
                          category_cd string,
                          subcategory_cd string,
                          fineline_cd string,
                          brand_name string,
                          sub_brand_name string,
                          other_bonuscode_detail array<map<string,string>>,
                          product_bonuscode_detail array<map<string,string>>,
                          other_loyaltycurrency_earned double,
                          product_loyaltycurrency_earned double,
                          total_loyaltycurrency_earned double,
                          loyaltycurrency_redeemed double,
                          tokens array<string>,
                          lms_transaction_hash_ctfs array<string>,
                          gift_card_redeem_flag string,
                          gift_card_redeem_details array<map<string,string>>,
                          gift_card_purchase_flag string,
                          gift_card_purchase_details array<map<string,string>>,
                          coupon_flag string,
                          coupon_details array<map<string,string>>)
                        PARTITIONED BY (
                          p_banner string,
                          p_trans_monthid string,
                          p_trans_dateid string)
                        STORED AS PARQUET
                        LOCATION
                          'hdfs://prd/business_workspace/encrypted/customer_analytics2/database/hz_epcl_test_case_cia_transaction_detail'
                        TBLPROPERTIES ('external.table.purge'='false')

                          """))

    # hc.sql('''MSCK REPAIR TABLE {tbl}{suffix}'''.format(tbl=constants.TRANSACTION_DETAIL[env_code], suffix=suffix))
    hc.sql('''MSCK REPAIR TABLE bw_customer_analytics2.hz_epcl_test_case_cia_transaction_detail''')

    print("--- %s seconds before sc.stop()---" % (time.time() - start_time))

    sc.stop()
    print("--- %s seconds after sc.stop()---" % (time.time() - start_time))


# ongoing:
# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/app/extractor/step_6_create_final_table.py O 20220406000000 30 300
