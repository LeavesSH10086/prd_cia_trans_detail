"""
To split time wasting step seperately
spark-submit --master yarn /prd_cia_trans_detail/app/extractor/step_4_precursor.py 20230101000000 qat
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
sys.path.append("/home/ye.lu/projects/prd_cia_trans_detail/")
sys.path.append("/home/ye.lu/airflow/dags/prd_cia_trans_detail/")
from app.configuration.config import CiaTransDetailConfig
from app.transformer import utils
sys.path.remove("/home/ye.lu/projects/prd_cia_trans_detail/")
sys.path.remove("/home/ye.lu/airflow/dags/prd_cia_trans_detail/")
### For QAT
# sys.path.append("/home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/")
# sys.path.append("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
# from app.configuration.config import CiaTransDetailConfig
# from app.transformer import utils
# sys.path.remove("/home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/")
# sys.path.remove("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")

class BuildNotEarnStagingTbl:
    def __init__(self,last_batch_ts):
        self.last_batch_ts = last_batch_ts
        self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
        self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

        acct_dim = self.get_lms_account_dim()
        self.account_dim = acct_dim

    def get_lms_account_dim(self):
        w = Window.partitionBy('cardnumber').orderBy(col('account_dt').desc())

        lms_account = (
            hc.sql(
                """
                select cardnumber, epcl_profileid, enrollment_status, epcl_cardstatus, suspendedflag, 
                to_date(batch_ts) as account_dt
                from epsilon_lms_encrypted_raw.lms_customer_account
                where to_date(concat(substr(partition_batch_ts,1,4), '-', substr(partition_batch_ts,5,2),'-',substr(partition_batch_ts,7,2))) >= date_sub(to_date('{date}'), 4)
                """.format(date=self.new_batch_dt)
            ).withColumn('row_num', row_number().over(w))
            .filter(col('row_num') == lit(1))
            .drop('row_num')
            # .repartition(1200, ["account_dt", 'cardnumber'])
            # .sortWithinPartitions(["account_dt", 'cardnumber'])
        )

        return lms_account

    def get_not_earn_lms_txn(self):

        lms_account = self.account_dim

        not_earn_lms_txn_tmp = (hc.sql("""
            select distinct
                lms_txn_cardnumber as lms_txn_cardnumber, 
                lms_txn_final_trans_num as lms_txn_final_trans_num,
                lms_txn_transactiontype as lms_txn_transactiontype,
                lms_txn_banner as lms_txn_banner 
            from (
                select distinct 
                    cardnumber as lms_txn_cardnumber,
                    case 
                        when transnumber like '%CNL%' then original_transaction_num
                        when originating_transnumber like '%CNL%' then transnumber
                        else originating_transnumber
                    end as lms_txn_final_trans_num,
                    transactiontype as lms_txn_transactiontype,
                    banner as lms_txn_banner
                from epsilon_lms_encrypted_raw.lms_transaction_summary
                where partition_batch_ts > {last_batch_ts} 
                  and partition_batch_ts <= {new_batch_ts}
                  and record_type = 2
            ) lms_txn
            left join (
                select distinct
                    cardnumber as lms_point_cardnumber,                                                 
                    case 
                        when transnumber like '%CNL%' then original_transaction_num
                        when originating_transnumber like '%CNL%' then transnumber
                        else originating_transnumber
                    end as lms_point_final_trans_num,
                    transactiontype as lms_point_transactiontype,
                    banner as lms_point_banner
                from epsilon_lms_encrypted_raw.lms_point_detail
                where partition_batch_ts > {last_batch_ts}
                  and partition_batch_ts <= {new_batch_ts}
                  and record_type = 2
            ) lms_point
            on lms_txn.lms_txn_final_trans_num = lms_point.lms_point_final_trans_num
            where lms_point.lms_point_cardnumber is null
        """.format(last_batch_ts=self.last_batch_ts, new_batch_ts=self.new_batch_ts)))

        not_earn_lms_txn = (not_earn_lms_txn_tmp.join(lms_account,
                                                      [not_earn_lms_txn_tmp['lms_txn_cardnumber'] == lms_account[
                                                          'cardnumber']], 'left')
                            .select(not_earn_lms_txn_tmp['lms_txn_cardnumber'].alias('cardnumber'),
                                    not_earn_lms_txn_tmp['lms_txn_final_trans_num'].alias('lms_id'),
                                    not_earn_lms_txn_tmp['lms_txn_transactiontype'].alias('transaction_type'),
                                    not_earn_lms_txn_tmp['lms_txn_banner'].alias('txn_banner'),
                                    lms_account['epcl_profileid'].alias('epcl_profile_id'),
                                    lms_account['enrollment_status'].alias('epcl_enrollment_status'),
                                    lms_account['epcl_cardstatus'].alias('epcl_card_status'),
                                    lms_account['suspendedflag'].alias('suspended_flag'),
                                    )
                            )

        return not_earn_lms_txn



if __name__ == '__main__':
    start_time = time.time()
    conf = SparkConf()
    conf.setAppName("step4_precursor")
    print("This is the name of the script: ", sys.argv[0])
    print("last_batch_ts: {}".format(sys.argv[1]))
    minExecutors = 50
    maxExecutors = 350
    last_batch_ts = sys.argv[1]

    print("Environment Variables: {}".format(sys.argv[2]))
    # ENV: prd / qat
    env_code = sys.argv[2]

    conf.set("spark.shuffle.service.enabled", True)
    conf.set("spark.dynamicAllocation.enabled", True)
    conf.set("spark.dynamicAllocation.minExecutors", minExecutors)
    conf.set("spark.dynamicAllocation.maxExecutors", maxExecutors)
    conf.set("spark.hive.mapred.supports.subdirectories", True)
    conf.set("spark.hadoop.mapreduce.input.fileinputformat.input.dir.recursive", True)

    conf.set("spark.executor.memory", "100g")
    conf.set("spark.driver.memory", "150g")
    conf.set("spark.executor.cores", 4)
    conf.set("spark.driver.cores", 5)

    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    hc = HiveContext(sc)
    hc.setConf("spark.sql.parquet.writeLegacyFormat", "true")
    hc.setConf("spark.sql.autoBroadcastJoinThreshold", -1)
    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")

    # running main method
    not_earn_lms_txn = BuildNotEarnStagingTbl(last_batch_ts).get_not_earn_lms_txn()

    # saving the staging tbl
    constants = CiaTransDetailConfig()

    # This tbl does not have a version for different environments
    dbname, tblname = constants.NOT_EARN_LMS_TXN.lower().split('.')

    # delete table before populating so we only keep a fresh copy per run
    print(f"DROPPING TABLE {dbname}.{tblname}")
    hc.sql(f"""DROP TABLE IF EXISTS bw_customer_analytics2.{tblname}""")
    tbl_path = f'hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{tblname}'
    subprocess.call(["hdfs", "dfs", "-rm", "-r", tbl_path])

    #saving it
    print(f'"{tbl_path}" is being Saved')
    (not_earn_lms_txn
     .sortWithinPartitions('txn_banner')
     .write
     .saveAsTable(f'bw_customer_analytics2.{tblname}',
                  format='parquet',
                  mode='overwrite',
                  path=f'hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{tblname}')
     )

    print("--- %s seconds before sc.stop()---" % (time.time() - start_time))
    print("Succesfully loaded not_earn_lms_txn tbl")
    sc.stop()



