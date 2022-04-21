# Testing:
# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/css_development/sql_test_file.py O 20220325000000 15 120

import sys, os
sys.path.append(os.getcwd())
from pyspark import SparkConf, SparkContext
from pyspark.sql import HiveContext
from pyspark.sql.functions import *
from pyspark.sql.functions import length as str_length
from datetime import datetime, timedelta
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, DoubleType, ArrayType, StringType, DateType, LongType
import time
import subprocess

# import modules.constants as constants
sys.path.append("/home/yanwy.weiran/projects/prd_cia_trans_detail/")
sys.path.append("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
from app.configuration.constants import CiaTransDetailConfig
from app.transformer import utils

sys.path.remove("/home/yanwy.weiran/projects/prd_cia_trans_detail/")
sys.path.remove("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")


class BuildTransactionSku:
    def __init__(self, load_type, last_batch_ts):
        """

        :param load_type: Initial, Delta and Ongoing
            - 'I':  LMS : 20141028~20171218
                    POS : 201410128~20171218
            - 'D':  LMS : 20171218~20181225
                    POS : 20171218~20181225
            Need to check if date it between 20181225~20220325 for switching the Auditworks / CSS
            - 'A':  LMS : 20181225~current
                    POS : 20181225~20220325
            - 'O':  LMS : 20181225~current
                    POS : 20220325~current
        :param last_batch_ts:
        """
        ################################################################################################################
        # This is legacy setting
        ################################################################################################################
        self.load_type = load_type

        if self.load_type == 'O':
            ############################################################################################################
            # From here adding new logic for CSS
            ############################################################################################################
            self.last_batch_ts = last_batch_ts  # Start date with 14 digits %Y%m%d%H%M%S
            self.last_batch_dt = datetime.strptime(self.last_batch_ts, "%Y%m%d%H%M%S").strftime(
                "%Y-%m-%d")  # Start date YYYY-DD-MM

            if self.check_date():
                # if true, the script should run Auditworks + CSS
                print('Auditworks + CSS')

                # String date
                self.adtwks_end_ts = '20220325000000'
                self.adtwks_end_dt = '2022-03-24'
                self.css_start_ts = '20220325000000'
                self.css_start_dt = '2022-03-25'
                # End date
                self.new_batch_ts = str(datetime.now().strftime("%Y%m%d000000"))  # End date: today 20220404160629
                self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")  # End date YYYY-DD-MM
                print('Auditworks date range: ' + self.last_batch_dt + '-- ' + self.adtwks_end_dt )
                print('CSS date range: ' + self.css_start_dt + '-- ' + self.new_batch_dt)

            else:
                print('CSS Only')
                print('CSS date range:')

                self.new_batch_ts = str(datetime.now().strftime("%Y%m%d000000"))  # End date: today 20220404160629
                self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")  # End date YYYY-DD-MM

                print('CSS date range: ' + self.last_batch_dt + '-- ' + self.new_batch_dt)
        else:
            print('no function for this version, only support On going type')

    def check_date(self):
        """
        Check start date and end date, if we need add Auditworks
        if start date between 2018-12-25 and 2022-03-24 then use Auduitworks then append with CSS
        if start date after 2022-03-25 then use CSS
        :return:
            beyond 2022-03-24 --> True
            after 2022-03-25 --> False
        """
        # Start date:
        start_date = datetime.strptime(self.last_batch_dt, '%Y-%m-%d')
        if start_date < datetime(2022, 3, 25):
            return True
        else:
            return False

    def css_fgl_pos_detail(self, start_date):
        """
        Step 1, check if it's mix or pure css before call this function
        Step 2, define start date for css -- Need provide new date
        Step 3,
        :return:
        """

        fgl = (hc.sql(
            """
            select  
                    main_t.store_num
            from  bw_customer_analytics2.ay_css_tmp_pos_detail_fgl as main_t
            where 
            main_t.transaction_date between '2022-03-25' and  '2022-04-14' 
            and main_t.is_merchandised = 'Y'
            """
        )
        )

        return fgl

    def test_func(self):

        if self.check_date():
            # if true, the script should run Auditworks + CSS
            print('++++++ Trigger Auditworks + CSS')
            print('++++++ Trigger Auditworks date range: ' + self.last_batch_dt + '-- ' + self.adtwks_end_dt)
            print('++++++ Trigger CSS date range: ' + self.css_start_dt + '-- ' + self.new_batch_dt)

            fgl_auditworks = (self.fgl_pos_detail(end_dt=self.adtwks_end_dt)
                              .withColumn('dt', to_date(col('transaction_date')))
                              .withColumn('total_sales',
                                          when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
                                               round(sum(col('sales')).over(w), 2))
                                          .otherwise(lit(0)))
                              .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                          .otherwise(round((col('sales') / col('total_sales')), 6))
                                          )
                              .drop('total_sales')
                              )

            fgl_css = (self.css_fgl_pos_detail(self.css_start_dt)
                       .withColumn('dt', to_date(col('transaction_date')))
                       .withColumn('total_sales',
                                   when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
                                        round(sum(col('sales')).over(w), 2))
                                   .otherwise(lit(0)))
                       .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                   .otherwise(round((col('sales') / col('total_sales')), 6))
                                   )
                       .drop('total_sales')
                       )

            fgl = fgl_auditworks.unionByName(fgl_css)



        else:
            print('+++++ Trigger CSS Only')
            print('+++++ Trigger CSS date range: ' + self.last_batch_dt + '-- ' + self.new_batch_dt)

            fgl = (self.css_fgl_pos_detail(self.last_batch_dt)
                   # .withColumn('dt', to_date(col('transaction_date')))
                   # .withColumn('total_sales',
                   #             when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
                   #                  round(sum(col('sales')).over(w), 2))
                   #             .otherwise(lit(0)))
                   # .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                   #             .otherwise(round((col('sales') / col('total_sales')), 6))
                   #             )
                   # .drop('total_sales')
                   )

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        (fgl
         .write
         .saveAsTable('bw_customer_analytics2.ay_test_css_fgl_v1',
                      format='orc',
                      mode='overwrite',
                      path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_css_fgl_v1')
         )

        # Checked & founded ...

        ################################################################################################################
        # Write test table End
        ################################################################################################################

    @staticmethod
    def time_func(func):
        def wrapper():
            start_time = time.time()

            func()

            print("--- %s seconds before sc.stop()---" % (time.time() - start_time))
            sc.stop()
            print("--- %s seconds after sc.stop()---" % (time.time() - start_time))

        return wrapper

if __name__ == '__main__':
    conf = SparkConf()
    conf.setAppName("Test step 4")
    print("This is the name of the script: ", sys.argv[0])
    print("initial_load: {}".format(str(sys.argv[1])))
    print("minExecutors: {}".format(str(sys.argv[3])))
    print("maxExecutors: {}".format(sys.argv[4]))
    print("last_batch_ts: {}".format(sys.argv[2]))
    minExecutors = int(sys.argv[3])
    maxExecutors = int(sys.argv[4])
    load_type = str.upper(sys.argv[1])
    last_batch_ts = sys.argv[2]

    conf.set("spark.shuffle.service.enabled", True)
    conf.set("spark.dynamicAllocation.enabled", True)
    conf.set("spark.dynamicAllocation.minExecutors", minExecutors)
    conf.set("spark.dynamicAllocation.maxExecutors", maxExecutors)

    conf.set("spark.executor.memory", "10g")
    # conf.set("spark.executor.instances", 25)
    conf.set("spark.driver.memory", "25g")
    conf.set("spark.executor.cores", 5)
    conf.set("spark.driver.cores", 5)

    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    # sc.setCheckpointDir("/tmp")
    hc = HiveContext(sc)
    hc.setConf("spark.sql.parquet.writeLegacyFormat", "true")
    hc.setConf("spark.sql.autoBroadcastJoinThreshold", -1)
    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")

    constants = CiaTransDetailConfig()

    product_issuance = BuildTransactionSku(load_type, last_batch_ts).test_func()

    ################################################################################################################
    # Write test table Start
    ################################################################################################################
    # (product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.ay_test_product_issuance_fgl_mks',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_product_issuance_fgl_mks')
    #  )

    # Checked & founded ...

    ################################################################################################################
    # Write test table End
    ################################################################################################################

