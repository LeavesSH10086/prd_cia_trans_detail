"""
spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4f_ctp_prdt_issuance.py O 20231205000000 50 350 qat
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
from pyspark.sql.types import IntegerType, DoubleType, ArrayType, StringType, DateType, LongType, MapType
import time
import subprocess

# import modules.constants as constants
<<<<<<< HEAD
sys.path.append("/home/ye.lu/projects/prd_cia_trans_detail/")
sys.path.append("/home/ye.lu/airflow/dags/prd_cia_trans_detail/")
from app.configuration.config import CiaTransDetailConfig
from app.transformer import utils
sys.path.remove("/home/ye.lu/projects/prd_cia_trans_detail/")
sys.path.remove("/home/ye.lu/airflow/dags/prd_cia_trans_detail/")
=======
HOME = os.environ['HOME']
sys.path.append(f"{HOME}/projects/qat_lctp/prd_cia_trans_detail/")
sys.path.append(f"{HOME}/airflow/dags/prd_cia_trans_detail/")
from app.configuration.config import CiaTransDetailConfig
from app.transformer import utils
sys.path.remove(f"{HOME}/projects/qat_lctp/prd_cia_trans_detail/")
sys.path.remove(f"{HOME}/airflow/dags/prd_cia_trans_detail/")
>>>>>>> a1488785a6b3a2a1d815e4a45940a43ad7f0ce3b
### For QAT
# sys.path.append("/home/ye.lu/projects/qat_lctp/prd_cia_trans_detail/")
# sys.path.append("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
# from app.configuration.config import CiaTransDetailConfig
# from app.transformer import utils
# sys.path.remove("/home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/")
# sys.path.remove("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")

# constants
EPCL_SWITCH_DATE = (2024, 9, 17)
EPCL_START_TS = '20240917000000'
EPCL_START_DT = '2024-09-17'


class BuildTransactionSku:
    def __init__(self, load_type, last_batch_ts):
        """

        :param load_type: Initial, Delta and Ongoing
            - 'I':  LMS : 20141028~20171131
                    POS : 201410128~20171218
            - 'D':  LMS : 20171218~20181225
                    POS : 20171218~20181225
            - 'O':  LMS : 20190101~current
                    POS : 20181225~current
        :param last_batch_ts:
        """
        self.load_type = load_type
        if self.load_type == 'I':
            self.last_batch_ts = 20181115000000
            self.last_batch_dt = '2014-10-28'

            self.new_batch_ts = 20190430000000
            self.new_batch_dt = '2017-11-30'

            self.point_bf_batch_ts = """('20181116184941',
                                            '20181116192631',
                                            '20181116205016',
                                            '20181116212026',
                                            '20181116215355',
                                            '20181119165028',
                                            '20181119193756',
                                            '20181120161420',
                                            '20181120172810',
                                            '20181120182829',
                                            '20181120190842',
                                            '20181120200218',
                                            '20181120203909',
                                            '20181120212243',
                                            '20181121165728',
                                            '20181121180107',
                                            '20181121184759',
                                            '20181121194135',
                                            '20181121213212',
                                            '20181121220543',
                                            '20181121223435',
                                            '20181121230800',
                                            '20181122170432',
                                            '20181122181132',
                                            '20181122205223',
                                            '20181122223949',
                                            '20181123163822',
                                            '20181123173159',
                                            '20181127185828',
                                            '20181127204219',
                                            '20181127211229',
                                            '20181127214238',
                                            '20181127222259',
                                            '20181128194005',
                                            '20181128204703',
                                            '20181128212715',
                                            '20181128220044',
                                            '20181128223413',
                                            '20181129151355',
                                            '20190402202307',
                                            '20190403205606',
                                            '20190402204634',
                                            '20190403161445',
                                            '20190403171502',
                                            '20190403175513',
                                            '20190403182843',
                                            '20190403185852',
                                            '20190403195910',
                                            '20190403202237',
                                            '20190403212615',
                                            '20190403215303',
                                            '20190403223314'
                                            )"""

        elif self.load_type == 'D':
            self.last_batch_ts = 20180915000000
            self.last_batch_dt = '2017-12-01'

            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
            self.new_batch_dt = '2018-12-31'

            self.point_bf_batch_ts = """(
                                        '20190403205606',
                                        '20190402204634',
                                        '20190403161445',
                                        '20190403171502',
                                        '20190403175513',
                                        '20190403182843',
                                        '20190403185852',
                                        '20190403195910',
                                        '20190403202237',
                                        '20190403212615',
                                        '20190403215303',
                                        '20190403223314'
                                        )"""



        else:
            self.last_batch_ts = last_batch_ts
            self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-' + str(last_batch_ts)[6:8]
            # self.new_batch_ts = str((datetime.now() - timedelta(days=30))
            #                         .strftime("%Y%m%d%H%M%S"))
            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
            self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

        ctp_product_dim = self.ctp_product_dim()
        ctp_product_dim.cache()
        ctp_product_dim.count()
        self.ctp_product_dim = ctp_product_dim

        self.bonus_reference = self.lms_bonus_reference()
        # self.bonus_reference.cache()

        self.lms_product_issuance = self.lms_product_issuance()
        self.ctp_pos_detail = self.ctp_pos_detail()
        self.col_list = [col('banner').cast(StringType()),
                         col('store_num').cast(StringType()),
                         col('lms_transaction_id').cast(StringType()),
                         col('loyalty_card_num').cast(StringType()),
                         col('epcl_profileid').cast(StringType()),
                         col('enrollment_status').cast(StringType()),
                         col('epcl_cardstatus').cast(StringType()),
                         col('suspendedflag').cast(StringType()),
                         col('transactiontype'),
                         col('product_number').cast(StringType()),
                         col('digital_product_p_code').cast(StringType()),
                         lit(None).cast(StringType()).alias('upc_no'),
                         col('transaction_unit_price_amt').cast(DoubleType()),
                         col('price').cast(DoubleType()),
                         col('cost').cast(DoubleType()),
                         col('deal_num').cast(StringType()),
                         col('deal_year').cast(StringType()),
                         lit(None).cast(StringType()).alias('national_deal_num'),
                         lit(None).cast(StringType()).alias('national_deal_year'),
                         col('ecomm_order_id').cast(StringType()),
                         col('order_cancel_ind').cast(StringType()),
                         col('ecomm_flag').cast(StringType()),
                         col('quantity').cast(DoubleType()),
                         col('sales').cast(DoubleType()),
                         regexp_replace(substring(col('transaction_date'), 12, 8), ':', '').cast(IntegerType())
                             .alias('transaction_time'),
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
                         lit(None).cast(StringType()).alias('alt_lob_cd'),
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
                         col('tokens').cast(ArrayType(StringType())),
                         col('lms_transaction_hash_ctfs').cast(ArrayType(StringType())),
                         col('gift_card_redeem_flag').cast(StringType()),
                         col('gift_card_redeem_details'),
                         col('gift_card_purchase_flag').cast(StringType()),
                         col('gift_card_purchase_details'),
                         col('coupon_flag').cast(StringType()),
                         col('coupon_details'),
                         col('p_banner').cast(StringType()),
                         col('p_trans_monthid').cast(StringType()),
                         col('p_trans_dateid').cast(StringType()),
                         col('earn_points_flag').cast(StringType()),
                         col('loyalty_flag').cast(StringType())
                         ]

        print('last_batch_dt:', self.last_batch_dt)


    def check_date(self, switch_date):
        """
        Check if we need to use old GC logic or new EPCL logic.
        If start date before 2024-09-17, then use GC and EPCL logic
        If start date is/after 2024-09-17, then use EPCL logic

        :param switch_date: The switching date that we are checking
        :return:
            For Auditworks:
                beyond 2022-03-24 --> True
                after 2022-03-25 --> False
            For EPCL:
                date < 2024-09-17 --> True
                date >= 2024-09-17 --> False
        """

        # Start date:
        start_date = datetime.strptime(self.last_batch_dt, '%Y-%m-%d')
        if start_date < datetime(switch_date[0], switch_date[1], switch_date[2]):
            return True
        else:
            return False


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
            .repartition(1200, ["account_dt", 'cardnumber'])
            .sortWithinPartitions(["account_dt", 'cardnumber'])
        )

        return lms_account


    def ctp_product_dim(self):
        """
        :return: ctp_product_current_dim which contains product hierarchy in data frame
        """
        # product = (hc.sql("""
        #                 select distinct cast(product_num as bigint) as product_number ,
        #                     'N/A' as digital_product_p_code,
        #                     DIVISION_CD,
        #                     LOB_CD,
        #                     'N/A' as SUB_LOB_CD,
        #                     CATEGORY_CD,
        #                     SUBCATEGORY_CD,
        #                     FINELINE_CD,
        #                     brand_nm as BRAND_NAME,
        #                     brand_french_nm as SUB_BRAND_NAME
        #                 from (select row_number () over
        #                                 ( partition by product_id order by to_date(population_ts) desc)  as rn,
        #                              *
        #                       from bw_customer_analytics2.cchen_ctp_product_current_dim_20190221
        #                       where active_ind != 'D' ) a
        #                 where rn = 1 or rn is null
        #                 """))

        product = (hc.sql(""" select distinct cast(trim(duaboc) as bigint) as product_number, 
                                    'N/A' as digital_product_p_code,
                                    'N/A' as DIVISION_CD,
                                    'N/A' as LOB_CD, 
                                    'N/A' as SUB_LOB_CD, 
                                    'N/A' as CATEGORY_CD, 
                                    'N/A' as SUBCATEGORY_CD, 
                                    'N/A' as FINELINE_CD,
                                    'N/A' as BRAND_NAME,
                                    duaayt as SUB_BRAND_NAME 
                              from (select * , row_number () over ( partition by duaboc order by batch_ts desc, duaays asc) as rn
                                    from ctp_bulloch_unencrypted_raw.synonobj_deasrep
                                    where batch_ts >= date_sub(to_date(current_timestamp), 5) 
                                    and duaays = 'A'
                                    and partition_batch_ts <> '20210213'
                                    ) prod
                              where rn = 1 or rn is null 
                                """))

        return product

    def ctp_store(self):
        """
        :return: a dataframe which contains the most current ctp store info
        """
        store_lookup = (hc.sql("""
                select distinct store_num as storenum, store_name, state_province as store_province, city as store_city,
                        store_status, postal_code as store_postal_code, FSA as store_fsa,
                        ROW_NUMBER() OVER (PARTITION BY store_num ORDER BY store_num, store_status desc)
                         as rownumber
                from {tbl}
                where sbu_cd = 'CTP'"""
                               .format(tbl=constants.STORE_LOOKUP))
                        .filter(col('rownumber') == lit(1)))
        return store_lookup

    def ctp_pos_detail(self):
        """ on Hadoop: Grade of gasoline selected, numeric value.
                1 =
                2 = Plus
                3 = Regular
                4 = Premium
                5 = Diesel
            in EDW:
                9000020 = Regular Fuel, Each
                9000004 = Premium Fuel, Each
                9000012 = Mid-Grade Fuel, Each
                9000054 = Diesel Fuel, Each
            Hence mapping of pos_grade to product_number:
            1 =>
            2 => 9000012
            3 => 9000020
            4 => 9000004
            5 => 9000054


        :return: a dataframe which is unique at a transaction X  product level; contains all POS store / sales attributes
        """

        ctp_store = self.ctp_store()

        if self.load_type != 'I':

            if self.load_type == 'O':
                start_ts = self.last_batch_ts
                start_dt = self.last_batch_dt
                end_ts = self.new_batch_ts
                end_dt = self.new_batch_dt

            if self.load_type == 'D':
                start_ts = 20180615000000
                start_dt = '2018-08-23'
                end_ts = self.new_batch_ts
                end_dt = self.new_batch_dt

            ctp_pos_detail = (hc.sql("""
                        select 
                            banner,
                            p_banner,
                            store_num,
                            pos_transaction_id,
                            register_num,
                            transaction_date,
                            ecomm_flag,
                            ecomm_order_id,
                            product_num,
                            p_trans_monthid,
                            lms_transaction_id,
                            auth_num,
                            ctfs_sequence_number,
                            order_cancel_ind,
                            quantity,
                            price,
                            sales,
                            cost,
                            gas_flag,
                            deal_num,
                            deal_year,
                            transaction_unit_price_amt,
                            store_name,
                            store_province,
                            store_city,
                            store_status,
                            store_postal_code,
                            store_fsa,
                            ctfs_banner,
                            ctfs_trans_dt,
                            cia_store_num,
                            auth_id_rsp,
                            ctfs_seq_num,
                            tokens,
                            lms_transaction_hash_ctfs                
                        from {tbl}
                        where 
                        transaction_date between '{start_dt}' and '{end_dt}'
                        """.format(start_dt=self.last_batch_dt,
                                   end_dt=self.new_batch_dt,
                                   tbl=constants.CTP_POS_STG_HASH[env_code])
                                     ))

            if self.load_type == 'D':
                start_dt = '2017-12-01'
                end_dt = '2018-08-22'

                period1 = (hc.sql("""
                             select cast(trim(product_num) as bigint) as product_num, 
                                      banner,
                                      p_banner, 
                                      store_num, 
                                      pos_transaction_id, 
                                      register_num,
                                      to_date(substr(transaction_date, 1, 10)) as transaction_date, 
                                      ecomm_flag,
                                      ecomm_order_id,
                                      order_cancel_ind, 
                                      quantity,
                                      price, 
                                      sales, 
                                      cast(Null as double) as cost,
                                      gas_flag, 
                                      cast(Null as string) as deal_num ,
                                      cast(Null as string) as deal_year,
                                      transaction_unit_price_amt,
                                      lms_transaction_id,
                                      store_name,
                                      store_province,
                                      store_city,
                                      store_status,
                                      store_postal_code,
                                      store_fsa,
                                      p_trans_monthid
                             from bw_customer_analytics2.pos_detail_ctp_20141028_20180823
                             where to_date(substr(transaction_date, 1, 10)) between '{start_date}' and '{end_date}'
                             """.format(start_date=start_dt, end_date=end_dt)))

                period2 = ctp_pos_detail

                ctp_pos_detail = period1.unionByName(period2)



        else:
            ctp_pos_detail = (hc.sql("""
             select cast(trim(product_num) as bigint) as product_num, 
                  banner,
                  p_banner, 
                  store_num, 
                  pos_transaction_id, 
                  register_num,
                  to_date(substr(transaction_date, 1, 10)) as transaction_date, 
                  ecomm_flag,
                  ecomm_order_id,
                  order_cancel_ind, 
                  quantity,
                  price, 
                  sales, 
                  cast(Null as double) as cost,
                  gas_flag, 
                  cast(Null as string) as deal_num ,
                  cast(Null as string) as deal_year,
                  transaction_unit_price_amt,
                  lms_transaction_id,
                  store_name,
                  store_province,
                  store_city,
                  store_status,
                  store_postal_code,
                  store_fsa,
                  p_trans_monthid
             from bw_customer_analytics2.pos_detail_ctp_20141028_20180823
             where to_date(substr(transaction_date, 1, 10)) between '2014-10-28' and '2017-11-30'
             """))

        return ctp_pos_detail

    def get_not_earn_lms_txn(self):

        not_earn_lms_txn = (hc.sql("""
            select * 
            from {tbl}
            where txn_banner IN ('CTP', 'HUS')
        """.format(tbl=constants.NOT_EARN_LMS_TXN)
        )
        )
        return not_earn_lms_txn

    def lms_bonus_reference(self):

        gas = (hc.sql("""
                 select distinct trim(regexp_replace(bonuscode,'"','')) as bonuscode ,
                 trim(regexp_replace(bonuscode,'"','')) as bc,
                         regexp_replace(ruledescription,'"','') as ruledescription	,
                         -- from_unixtime(unix_timestamp(rulestart,"yyyy-MM-ddHH:mm:ss")) as rulestart,
                         -- from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) as  ruleend,
                         regexp_replace(bonusstatus,'"','')  as bonusstatus	,
                         regexp_replace(description,'"','') as description,
                         regexp_replace(shortdesc,'"','') as shortdesc,
                         from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                         from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                         9999999 as keyvalue        
                 from epsilon_lms_unencrypted_raw.lms_bonus_reference
                 where record_type = 2
                 and regexp_replace(banner,'"','') in ('CTP', 'HUS')
                 and trim(regexp_replace(keycode,'"','')) in ('Product Level 1','Product Level 2')
                 and trim(regexp_replace(keyvalue,'"','')) in ('1001','2001')
                 -- and rulestatus = 'A'
                 and regexp_replace(bonusstatus,'"','') = 'A'
                 and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                 and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                 """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
               )

        sku = (hc.sql("""
                         select distinct trim(regexp_replace(bonuscode,'"','')) as bonuscode ,
                          regexp_replace(ruledescription,'"','') as ruledescription	,
                         -- from_unixtime(unix_timestamp(rulestart,"yyyy-MM-ddHH:mm:ss")) as rulestart,
                         -- from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) as  ruleend,
                         regexp_replace(bonusstatus,'"','')  as bonusstatus	,
                         regexp_replace(description,'"','') as description,
                         regexp_replace(shortdesc,'"','') as shortdesc,
                         from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                         from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                         regexp_replace(keycode,'"','') as keycode	,
                         regexp_replace(operator,'"','') as operator,
                         cast(regexp_replace(keyvalue,'"','') as bigint) as keyvalue                         
                         from epsilon_lms_unencrypted_raw.lms_bonus_reference
                         where record_type = 2
                         and regexp_replace(banner,'"','') in ('CTP', 'HUS')
                         and trim(regexp_replace(keycode,'"','')) = 'Line Item Sku'
                         -- and rulestatus = 'A'
                         and regexp_replace(bonusstatus,'"','') = 'A'
                         and cast(regexp_replace(keyvalue,'"','') as bigint) is not null 
                         and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                         and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                         """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
               )

        sku = (sku.join(gas.select('bc').distinct(),
                        gas['bc'] == sku['bonuscode'],
                        'left')
               .filter(gas['bc'].isNull())
               )

        product = self.ctp_product_dim

        col_lst = ['bonuscode', 'ruledescription', # 'rulestart', 'ruleend',
                   'bonusstatus', 'description', 'shortdesc', 'bonusstart', 'bonusend',
                   'product_number', 'DIVISION_CD', 'LOB_CD', 'CATEGORY_CD',
                   'SUBCATEGORY_CD', 'FINELINE_CD',
                   'BRAND_NAME', 'SUB_BRAND_NAME']

        gas_product = (product
                       .filter(col('product_number').isin([9000012, 9000020, 9000004, 9000054]))
                       .withColumn('dummy', lit(9999999))
                       )

        gas = gas.crossJoin(broadcast(gas_product)).select(col_lst)  # product X bonus_code level

        sku = sku.join(broadcast(product), sku['keyvalue'] == product['product_number']).select(
            col_lst)  # product X bonus_code level

        bonus_reference = (gas
                           .unionByName(sku)
                           .distinct()
                           )  # product X bonus_code level

        return bonus_reference


    def get_epcl_sku_return_df(self, last_batch_ts, new_batch_ts):
        """
        updated logic for EPCL
        Find all return & exchange transactions from lms_transaction_summary, and get the return & exchange txns'
        item level information from the POS
        :return: All return & exchange txns found
        """

        find_rtn_ext_txns = (
            hc.sql(
                """
                select distinct cardnumber, originating_transnumber, transnumber, product_status, transdate
                from (
                    select cardnumber, originating_transnumber, transnumber, 'I' as product_status, 
                        from_unixtime(unix_timestamp(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                'yyyy-MM-ddHH:mm:ss')) as transdate,
                        ROW_NUMBER() OVER(PARTITION BY cardnumber, originating_transnumber, transnumber
                                                ORDER BY transdate desc) as rn
                    from epsilon_lms_encrypted_raw.lms_transaction_summary
                    where partition_batch_ts between {start_ts} and {end_ts}
                    and transactiontype in ('Return', 'Exchange')
                    and banner in ('CTP', 'HUS')
                    and (epcl_profileid is not null and trim(epcl_profileid) <> '')
                ) as a
                where a.rn = 1
                """.format(start_ts=last_batch_ts, end_ts=new_batch_ts)
            )
        )
        find_rtn_ext_txns.createOrReplaceTempView("find_rtn_ext_txns_view")

        pos_rtn_ext_txns = (
            hc.sql(
                """
                select lms_transaction_id, product_num as product_number
                from {CTP_POS_STG_HASH}
                """.format(CTP_POS_STG_HASH=constants.CTP_POS_STG_HASH[env_code])
            )
        )
        pos_rtn_ext_txns.createOrReplaceTempView("pos_rtn_ext_txns_view")

        sku_return_df = (
            hc.sql(
                """
                select product_number as sku_int, cardnumber, originating_transnumber, transnumber,
                       product_status, transdate, 1 as rownumber
                from find_rtn_ext_txns_view smy
                left join pos_rtn_ext_txns_view pos
                on smy.transnumber = pos.lms_transaction_id
                """
            )
        )

        return sku_return_df


    def get_sku_return_df(self):
        """
        Determine the start and end dt&ts for each logic by comparing to the epcl switch date.
        The EPCL/GC query won't run if date range is not valid:
            - the time range from 2024-01-01 to 2024-05-01 is a valid time range
            - the time range from 2024-05-01 to 2024-01-01 is an invalid time range
        :return:
        """
        sku_return_df_lst = []

        print('=================================Determine GC&EPCL start and end dt&ts=================================')
        if self.check_date(switch_date=EPCL_SWITCH_DATE):
            print('last_batch_ts < epcl switch date, therefore might need to run both GC and EPCL logic')
            epcl_start_ts, epcl_end_ts = EPCL_START_TS, self.new_batch_ts
            gc_start_ts, gc_end_ts = self.last_batch_ts, EPCL_START_TS
            gc_start_dt, gc_end_dt = self.last_batch_dt, EPCL_START_DT

            if self.new_batch_dt < gc_end_dt:
                gc_end_dt = self.new_batch_dt
        else:
            print('last_batch_ts >= epcl switch date, therefore run EPCL logic')
            epcl_start_ts, epcl_end_ts = self.last_batch_ts, self.new_batch_ts
            # give gc an invalid time range
            gc_start_ts, gc_end_ts = '29990102000000', '29990101000000'
            gc_start_dt, gc_end_dt = '2999-01-02', '2999-01-01'

        print('================================GC&EPCL start and end dt&ts Calculated:================================')
        print('EPCL: start_ts = ' + epcl_start_ts + '\tend_ts = ' + epcl_end_ts)
        print(' GC : start_ts = ' + gc_start_ts + '\tend_ts = ' + gc_end_ts)
        print(' GC : start_dt = ' + gc_start_dt + '\tend_dt = ' + gc_end_dt)

        # run each logic if start and end date is valid
        if epcl_start_ts <= epcl_end_ts:
            print('running epcl logic')
            epcl_sku_return_df = self.get_epcl_sku_return_df(epcl_start_ts, epcl_end_ts)

            sku_return_df_lst.append(epcl_sku_return_df)

        if gc_start_ts <= gc_end_ts:
            print('running gc logic')
            gc_sku_return_df = (hc.sql("""
                             select 
                                cardnumber, originating_transnumber, transnumber, product_status, transdate,
                                cast(regexp_replace(trim(sku), '^0+','') as bigint) as sku_int, 
                                ROW_NUMBER() OVER (PARTITION BY originating_transnumber, sku, linenumber
                                                   ORDER BY transdate desc) 
                                as rownumber
                             from epsilon_lms_encrypted_raw.lms_transaction_detail
                             where partition_batch_ts between {start_ts} and {end_ts}
                             and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                             and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                             and (epcl_profileid is null or trim(epcl_profileid) = '')
                             and record_type = 2
                             and product_status = 'I'
                             and transnumber != originating_transnumber
                             and  substr(transnumber, 1,3) in ('CTP','HUS') """
                                    # 20171207000000 and 20180623999999
                                    .format(start_ts=gc_start_ts, end_ts=gc_end_ts,
                                            last_batch_dt=gc_start_dt, new_batch_dt=gc_end_dt))
                             .filter(col('rownumber') == lit(1)))

            sku_return_df_lst.append(gc_sku_return_df)

        # Get this function's output dataframe. Also check if the output dataframe is valid
        lst_size = len(sku_return_df_lst)
        if lst_size == 2:
            sku_return_df = sku_return_df_lst[0].unionByName(sku_return_df_lst[1])
        elif lst_size == 1:
            sku_return_df = sku_return_df_lst[0]
        elif lst_size == 0:
            # should raise error instead of printing
            print('Error: Neither GC or EPCL logic is triggered due to inappropriate time range passed in. '
                  'From get_sku_return_df()')
            sku_return_df = None
        else:
            print('Error: Unexpected number of dataframes. Expecting 1, or 2 dataframes, but got ' + str(lst_size) +
                  ' dataframes. From get_sku_return_df()')
            sku_return_df = None

        return sku_return_df


    def lms_product_bought(self):

        w = Window.partitionBy('transnumber', 'cardnumber').orderBy('orig_transdate')

        sku_purchase_df = (hc.sql("""
                                 select 
                                    cardnumber, originating_transnumber, transnumber, product_status, transdate,
                                    cast(regexp_replace(coalesce(split(trim(sku), '_')[1], trim(sku)), '^0+','') as bigint) as sku_int, 
                                    ROW_NUMBER() OVER (PARTITION BY transnumber, sku, linenumber
                                                       ORDER BY transdate asc) as rownumber 
                                 from epsilon_lms_encrypted_raw.lms_transaction_detail
                                 where partition_batch_ts between {start_ts} and {end_ts}
                                 and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                 and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                 and record_type = 2
                                 --and product_status = 'A' 
                                 and transnumber = originating_transnumber
                                 and substr(transnumber, 1,3) in ('CTP', 'HUS') """
                                  # 20171207000000 and 20180623999999
                                  .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                          last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                           .filter(col('rownumber') == lit(1))
                           .filter(col('product_status') == lit('A'))
                           # this has to be done after the row_number operation
                           )

        sku_return_df = self.get_sku_return_df()

        sku_df = (sku_purchase_df.unionByName(sku_return_df)
                  .withColumn('orig_transdate',
                              to_timestamp(split(col("transdate"), '\.').getItem(0),
                                           "yyyy-MM-ddHH:mm:ss"))
                  .withColumn('banner', lit('CTP'))
                  .withColumn("transaction_date", first('orig_transdate').over(w))
                  .select('sku_int', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber',
                          'product_status', 'transaction_date')
                  .withColumnRenamed('sku_int', 'sku')
                  .distinct()
                  )

        bonus_ref = self.bonus_reference

        print('bonus reference record count: ')
        print(bonus_ref.count())

        col_lst = bonus_ref.columns + ['sku', 'cardnumber', 'originating_transnumber', 'transnumber'
            , 'product_status', 'transaction_date']

        bonus_sku = (sku_df.join(broadcast(bonus_ref),
                                 sku_df['sku'] == bonus_ref['product_number'])
                     .filter((sku_df['transaction_date'] >= bonus_ref['bonusstart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['bonusend']))
                     # .filter((sku_df['transaction_date'] >= bonus_ref['rulestart']))
                     # .filter((sku_df['transaction_date'] <= bonus_ref['ruleend']))
                     # .withColumn('net_cost', when(sku_df['netcost'].cast(DoubleType()) >= lit(0),
                     #                              sku_df['netcost'].cast(DoubleType())).otherwise(lit(None)))
                     .select(col_lst)
                     .repartition(220, ['originating_transnumber', 'bonuscode', 'transaction_date'])
                     )

        return bonus_sku

    def lms_product_issuance(self):  # :to all loyalty transactions
        """
        the point of this step is to read in point_issuance at a transaction X bonus_code level from epsilon_lms_encrypted_raw.lms_point_detail,
        and join it with the output from a previous step product_bonus_code_mapping

        :return: a dataframe at a bonus_code X product X transction level for all ctp loyalty transactions
        """

        prd = self.lms_product_bought().drop('banner')

        # prd.filter(col('originating_transnumber')==lit('CTP011760608201808021239362279115813')).show()

        w = Window.partitionBy('originating_transnumber', 'cardnumber')  # .orderBy('pointdate')

        point_dtl = (hc.sql("""select -- case when cast(storeid as int) = 2100 then 'HUS' else 'CTP' end as banner,
                                cardnumber,
                                originating_transnumber, 
                                bonuscode,
                                sum(earnedonvalue) as earned_on_value,
                                sum(loyaltycurrency_earned) as loyalty_currency,
                                sum(loyaltycurrency_redeemed) as loyalty_currency_redeemed,
                                collect_set(transactiontype1) as transactiontype_array,
                                collect_set(transdate) as transdate_array,
                                collect_set(pointdate)as pointdate_array
                            from  (
                                select * , 
                                    case when originating_transnumber != transnumber then Null 
                                         when originating_transnumber = transnumber 
                                            and transactiontype = 'Redeem' then 'Purchase'
                                        else transactiontype end as transactiontype1,
                                    case when  transactiontype = 'Redeem' or pointtype = 'REDEEM' 
                                            then loyaltycurrency 
                                        else 0 end as loyaltycurrency_redeemed, 
                                    case when  transactiontype != 'Redeem' and pointtype != 'REDEEM'
                                            then loyaltycurrency 
                                        else 0 end as loyaltycurrency_earned                        
                                from epsilon_lms_encrypted_raw.lms_point_detail
                                where partition_batch_ts between {start_ts} and {end_ts} 
                                 and partition_batch_ts > 20180915000000
                                 and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                                 and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                                    and record_type = 2
                                    and substring(transnumber, 1, 3) = 'CTP' 
                                    and cast(storeid as int) != 2100
                                order by banner, cardnumber, pointdate 
                                ) a
                            group by  storeid, 
                                cardnumber,
                                originating_transnumber, 
                                bonuscode
                            """
                            # .format(start_ts=20181001000000, end_ts=20181010000000,
                            #               last_batch_dt='2018-10-01', new_batch_dt='2018-10-10'))
                            .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                    last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                     .withColumn('pointdate', to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                                                           "yyyy-MM-ddHH:mm:ss"))
                     .withColumn('transaction_date1',
                                 coalesce(to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                                                       "yyyy-MM-ddHH:mm:ss"),
                                          to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                                                       "yyyy-MM-ddHH:mm:ss"))
                                 )
                     .withColumn('transaction_date', min('transaction_date1').over(w))
                     .withColumn("transactiontype", col('transactiontype_array')[0])
                     .filter(~(
                            (col("loyalty_currency") == 0) &
                            (col("loyalty_currency_redeemed") == 0) &
                            ~array_contains(col('transactiontype_array'), 'Exchange')
                            )
                            )
                     ) # this is at transaction X bonus code level

        # point_dtl.filter(col('originating_transnumber') == lit('CTP011760608201808021239362279115813')).show()

        col_lst = prd.columns + ['originating_transnumber',
                                 'earnedonvalue',
                                 'loyaltycurrency',
                                 'loyaltycurrency_redeemed',
                                 'transaction_datetime',
                                 'transactiontype'
                                 ]

        #  CTP016750501201711041849410994711605
        #  CTP018310601201711041154000260218382
        lms_product_issuance = (point_dtl  # this is at originating_transnumber X bonus_code level
                                .join(prd,  # this is at originating_transnumber X product level X bosnus_code
                                      [prd['originating_transnumber'] == point_dtl['originating_transnumber'],
                                       prd['bonuscode'] == point_dtl['bonuscode'],
                                       prd['transaction_date'] == point_dtl['transaction_date']],
                                      'left')
                                .drop(prd['originating_transnumber'])
                                .drop(prd['bonuscode'])
                                .withColumn('transaction_datetime',
                                            when(point_dtl['transaction_date'].isNotNull(),
                                                 point_dtl['transaction_date'])
                                            .otherwise(prd['transaction_date']))
                                .drop(point_dtl['transaction_date'])
                                .drop(prd['transaction_date'])
                                .drop(prd['cardnumber'])
                                .withColumn('transaction_date', to_date(col('transaction_datetime')))
                                # .withColumn('p_banner', point_dtl['banner'])
                                .withColumn('earnedonvalue',
                                            coalesce(col('earned_on_value'), lit(0)).cast(DoubleType()))
                                .withColumn('loyaltycurrency',
                                            coalesce(col('loyalty_currency'), lit(0)).cast(DoubleType()))
                                .withColumn('loyaltycurrency_redeemed',
                                            coalesce(col('loyalty_currency_redeemed'), lit(0)).cast(DoubleType()))
                                .withColumnRenamed('product_number', 'p')
                                .withColumn('product_number', when(col('p').isNull(), lit(9999999))
                                            .otherwise(col('p')))
                                .select(col_lst)
                                )

        return lms_product_issuance

    def ctp_product_issuance(self):
        """
        The point of this step is to join the output from ctp_pos_detail with output of lms_product_issuance
        :return: a final dataframe which is at a product X transaction X bonus_code level
        """

        # and transnumber = '0000118100132000000000010031'

        # store = self.ctp_store()

        lms = (self.lms_product_issuance
               .repartition(880, ["cardnumber", 'originating_transnumber', 'product_number', 'transaction_date'])
               )

        # lms.cache()
        # lms.count()
        # lms.filter(col('originating_transnumber') == lit('CTP011760608201808021239362279115813')).show()

        # lms.filter(col('originating_transnumber') == lit('CTP011560501201812271831058967010415')).show(10, False)
        # lms.filter(col('originating_transnumber') == lit('0001118091834220000000010215')).show(10, False)

        # to get product specific bonus and aggregate issuance at product level
        lms_product = (lms.filter(lms['product_number'] != lit(9999999))
                       .withColumn('product_bonuscode_detail_exploded',
                                   create_map(lit('bonuscode'), col('bonuscode'),
                                              lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                              lit('earnedonvalue'), col('earnedonvalue'),
                                              lit('description'),
                                              col('description')))  # this creates an array of map type
                       .select('originating_transnumber', 'cardnumber', 'product_number', 'transaction_date',
                               'transactiontype', 'product_bonuscode_detail_exploded')
                       )
        # lms_product.filter(col('originating_transnumber') == lit('CTP011560501201812271831058967010415')).show(10, False)

        # lms_product.filter(col('originating_transnumber') == lit('CTP016750501201711041849410994711605')).show(10, False)
        # to get non-product specific (a.k.a mass offers) bonus and aggregate issuance at product level
        lms_other = (lms.filter(lms['product_number'] == lit(9999999))
                     .withColumn('other_bonuscode_detail_exploded',
                                 create_map(lit('bonuscode'), col('bonuscode'),
                                            lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                            lit('loyaltycurrency_redeemed'), col('loyaltycurrency_redeemed'),
                                            lit('earnedonvalue'), col('earnedonvalue'),
                                            lit('description'),
                                            col('description')))  # this creates an array of map type
                     .withColumn('tmp_earn_points_flag', lit('Y'))
                     .withColumn('tmp_loyalty_flag', lit('Y'))
                     .select('originating_transnumber', 'cardnumber', 'product_number', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded','tmp_earn_points_flag','tmp_loyalty_flag')
                     )

        # lms.unpersist()

        product = self.ctp_product_dim

        w = Window.partitionBy('lms_transaction_id', 'transaction_date')

        ctp_detail = (self.ctp_pos_detail
                      .withColumn('total_sales',
                                  when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
                                       round(sum(col('sales')).over(w), 2))
                                  .otherwise(lit(0)))
                      .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                  .otherwise(round((col('sales') / col('total_sales')), 6))
                                  )
                      .drop('total_sales')
                      .withColumn('dummy_product_number', lit(9999999))
                      )

        ctp_cols = ctp_detail.columns + ['DIVISION_CD', 'LOB_CD', 'SUB_LOB_CD', 'CATEGORY_CD', 'SUBCATEGORY_CD',
                                         'FINELINE_CD', 'BRAND_NAME', 'SUB_BRAND_NAME', 'digital_product_p_code']

        # add product hierarchy fields
        # ctp_detail is the dataframe that contains 100% of ctp POS transaction detail records
        # product is the product_dim
        ctp = (ctp_detail.join(broadcast(product), ctp_detail['product_num'] == product['product_number'], 'left')
               .drop(product['product_number'])
               .select(ctp_cols)
               .repartition(880, ['lms_transaction_id', 'product_num', 'transaction_date'])
               )  # ctp pos detail joined with store dim joined with product dim

        # ctp.cache()
        # ctp.count()
        ###########################################################

        # ctp.filter(col('lms_transaction_id') == lit('CTP011760608201808021239362279115813')).show()

        # ctp.filter(col('lms_transaction_id') == lit('CTP011560501201812271831058967010415')).show(10, False)

        w = Window.partitionBy('lms_transaction_id', 'transaction_date', 'bonuscode')

        ctp_product_issuance = (ctp.join(lms_product,
                                         [ctp['lms_transaction_id'] == lms_product['originating_transnumber'],
                                          ctp['product_num'] == lms_product['product_number'],
                                          ctp['transaction_date'] == lms_product['transaction_date']],
                                         'inner')
                                .drop(lms_product['product_number'])
                                .drop(lms_product['transaction_date'])
                                .withColumn('bonuscode',
                                            lms_product['product_bonuscode_detail_exploded'].getItem('bonuscode'))
                                .withColumn('earned_weight',
                                            when(lms_product['product_bonuscode_detail_exploded'].getItem(
                                                'earnedonvalue') > lit(0),
                                                 (ctp['sales'] / lms_product[
                                                     'product_bonuscode_detail_exploded'].getItem('earnedonvalue')))
                                            .otherwise(ctp['sales'] / sum(ctp['sales']).over(w))
                                            )
                                .withColumn('product_bonuscode_detail_updated',
                                            create_map(lit('bonuscode'),
                                                       lms_product['product_bonuscode_detail_exploded'].getItem(
                                                           'bonuscode'),
                                                       lit('loyaltycurrency_earned'),
                                                       # point issuance of the product for the bonus_code
                                                       round(
                                                           (lms_product['product_bonuscode_detail_exploded'].getItem(
                                                               'loyaltycurrency_earned')
                                                            * (col('earned_weight'))
                                                            # earnedonvalue is the total sales amount in the basket that's contributing the issuance of the bonus code (source : lms_point_detail)
                                                            ), 4),
                                                       lit('description'),
                                                       lms_product['product_bonuscode_detail_exploded'].getItem(
                                                           'description')
                                                       )
                                            )
                                .select(ctp['lms_transaction_id'].alias('lms_transaction_id1'),
                                        ctp['product_num'].alias('product_number1'),
                                        ctp['transaction_date'].alias('transaction_date1'),
                                        lms_product['cardnumber'].alias('cardnumber1'),
                                        col('product_bonuscode_detail_updated'))
                                .groupBy('lms_transaction_id1',
                                         'product_number1',
                                         'transaction_date1',
                                         'cardnumber1')
                                .agg(
            collect_list(col('product_bonuscode_detail_updated')).alias('product_bonuscode_detail'),
            sum(col('product_bonuscode_detail_updated').getItem('loyaltycurrency_earned')).alias(
                'product_loyaltycurrency_earned')
            )
                                )
        # ctp_product_issuance.filter(col('lms_transaction_id1') == lit('CTP016750501201711041849410994711605')).show(10, False)

        col_other = ctp.columns + ['cardnumber', 'other_bonuscode_detail_updated', 'transactiontype','earn_points_flag','loyalty_flag']
        col_other1 = ctp.columns + ['cardnumber', 'transactiontype','earn_points_flag','loyalty_flag']

        ctp_other_issuance = (ctp.join(lms_other,
                                       [ctp['lms_transaction_id'] == lms_other['originating_transnumber'],
                                        ctp['dummy_product_number'] == lms_other['product_number'],
                                        ctp['transaction_date'] == lms_other['transaction_date']],
                                       'left')
                              .drop(lms_other['product_number'])
                              .drop(lms_other['transaction_date'])
                              .withColumn('other_bonuscode_detail_updated',
                                          create_map(lit('bonuscode'),
                                                     lms_other['other_bonuscode_detail_exploded'].getItem('bonuscode'),
                                                     lit('loyaltycurrency_earned'),
                                                     round(
                                                         (lms_other['other_bonuscode_detail_exploded'].getItem(
                                                             'loyaltycurrency_earned')
                                                          * ctp['weight']
                                                          ), 4),
                                                     lit('loyaltycurrency_redeemed'),
                                                     round(
                                                         (lms_other['other_bonuscode_detail_exploded'].getItem(
                                                             'loyaltycurrency_redeemed')
                                                          * ctp['weight']
                                                          ), 4),
                                                     lit('description'),
                                                     lms_other['other_bonuscode_detail_exploded'].getItem('description')
                                                     )
                                          )
                              .withColumn('earn_points_flag',
                                          when(lms_other['tmp_earn_points_flag'] == lit('Y'),
                                               lms_other['tmp_earn_points_flag'])
                                          .otherwise(lit('N')))
                              .withColumn('loyalty_flag',
                                          when(lms_other['tmp_loyalty_flag'] == lit('Y'),
                                               lms_other['tmp_loyalty_flag'])
                                          .otherwise(lit('N')))
                              .select(col_other)
                              .groupBy(col_other1)
                              .agg(collect_list(col('other_bonuscode_detail_updated')).alias('other_bonuscode_detail'),
                                   sum(col('other_bonuscode_detail_updated').getItem('loyaltycurrency_earned')).alias(
                                       'other_loyaltycurrency_earned'),
                                   sum(col('other_bonuscode_detail_updated').getItem('loyaltycurrency_redeemed')).alias(
                                       'loyaltycurrency_redeemed')
                                   )
                              .drop('dummy_product_number')
                              )

        # ctp_other_issuance.filter(col('lms_transaction_id') == lit('CTP016750501201711041849410994711605')).show(10, False)
        lms_account_dim = self.get_lms_account_dim()

        w = Window.partitionBy('lms_transaction_id', 'transaction_date')

        not_earn_lms_txn = self.get_not_earn_lms_txn()

        ctp_issuance = (ctp_other_issuance
                        .join(ctp_product_issuance,
                              [ctp_other_issuance['lms_transaction_id'] == ctp_product_issuance['lms_transaction_id1'],
                               ctp_other_issuance['product_num'] == ctp_product_issuance['product_number1'],
                               ctp_other_issuance['transaction_date'] == ctp_product_issuance['transaction_date1']],
                              'left')
                        .withColumn('total_loyaltycurrency_earned',
                                    coalesce(col('other_loyaltycurrency_earned'), lit(0))
                                    + coalesce(col('product_loyaltycurrency_earned'), lit(0))
                                    )
                        .withColumn("p_trans_dateid",
                                    (regexp_replace(col("transaction_date"), '\-', '').substr(1, 8)))
                        .filter(col('transaction_date') >= to_date(lit(self.last_batch_dt)))
                        .withColumnRenamed('product_num', 'product_number')
                        .withColumn('tmp',
                                    coalesce(ctp_product_issuance['cardnumber1'], ctp_other_issuance['cardnumber']))
                        .withColumn('loyalty_card_num', max('tmp').over(w))
                        .withColumn('coupon_flag', lit(None).cast(StringType()))
                        .withColumn("coupon_details", lit(None).cast(ArrayType(MapType(StringType(), StringType()))))
                        .withColumn('gift_card_redeem_flag', lit(None).cast(StringType()))
                        .withColumn("gift_card_redeem_details", lit(None).cast(ArrayType(MapType(StringType(), StringType()))))
                        .withColumn('gift_card_purchase_flag', lit(None).cast(StringType()))
                        .withColumn("gift_card_purchase_details", lit(None).cast(ArrayType(MapType(StringType(), StringType()))))
                        .withColumn('earn_points_flag', ctp_other_issuance['earn_points_flag'])
                        .withColumn('loyalty_flag', ctp_other_issuance['loyalty_flag'])
                        .join(lms_account_dim,
                              [col('loyalty_card_num') == lms_account_dim['cardnumber']],
                              'left')
                        .select(*self.col_list
                                )
                        )

        # adding info for loyalty txn that dont earn to ctr_other_issuance -- change Jan 2025

        # seperating the df based on current loyalty flag
        ctp_issuance_loyalty = ctp_issuance.filter(col('loyalty_flag') == lit('Y'))
        ctp_issuance_non_loyalty = ctp_issuance.filter(col('loyalty_flag') == lit('N'))

        # retrieve loyalty info for not_earn_lms_txn in main df
        ctp_issuance_non_loyalty = (ctp_issuance_non_loyalty.join(broadcast(not_earn_lms_txn),
                                                                  ctp_issuance_non_loyalty['lms_transaction_id'] ==
                                                                  not_earn_lms_txn['lms_id'], 'left')
                                    .withColumn('loyalty_flag',
                                                when((not_earn_lms_txn['lms_id'].isNotNull()), lit('Y'))
                                                .otherwise(ctp_issuance_non_loyalty[
                                                               'loyalty_flag']))  ##updating the loyalty flag if needed
                                    .withColumn('loyalty_card_num',
                                                coalesce(ctp_issuance_non_loyalty['loyalty_card_num'],
                                                         not_earn_lms_txn['cardnumber']))
                                    .withColumn('epcl_profileid', coalesce(ctp_issuance_non_loyalty['epcl_profileid'],
                                                                           not_earn_lms_txn['epcl_profile_id']))
                                    .withColumn('enrollment_status',
                                                coalesce(ctp_issuance_non_loyalty['enrollment_status'],
                                                         not_earn_lms_txn['epcl_enrollment_status']))
                                    .withColumn('epcl_cardstatus', coalesce(ctp_issuance_non_loyalty['epcl_cardstatus'],
                                                                            not_earn_lms_txn['epcl_card_status']))
                                    .withColumn('suspendedflag', coalesce(ctp_issuance_non_loyalty['suspendedflag'],
                                                                          not_earn_lms_txn['suspended_flag']))
                                    .withColumn('transactiontype', coalesce(ctp_issuance_non_loyalty['transactiontype'],
                                                                            not_earn_lms_txn['transaction_type']))
                                    .select(*self.col_list)
                                    )

        ctp_issuance = ctp_issuance_loyalty.union(ctp_issuance_non_loyalty)

        # ctp_issuance.filter(col('lms_transaction_id') == lit('CTP011560501201812271831058967010415')).show(10, False)

        return ctp_issuance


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

    ctp_product_issuance = BuildTransactionSku(load_type, last_batch_ts).ctp_product_issuance()

    ################################################################################################################
    # Write test table Start
    ################################################################################################################
    # (ctp_product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.ay_test_product_issuance_ctp',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_product_issuance_ctp')
    #  )

    # Checked & founded ...

    ################################################################################################################
    # Write test table End
    ################################################################################################################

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

    # tbl_path = 'hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{tbl}{suf}'.format(tbl=tblname, suf=suffix)
    tbl_path = 'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/{tbl}{suf}'.format(
        tbl=tblname, suf=suffix)

    (ctp_product_issuance
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode(mode)
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet(tbl_path))

    # (ctp_product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.rv_test_product_issuance_ctp_broadcast',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/rv_test_product_issuance_ctp_broadcast')
    #  )

    sc.stop()
    print("--- %s seconds after sc.stop()---" % (time.time() - start_time))

# backfill:
# spark-submit --master yarn /home/coco.chen/pipeline/cia_transaction_detail/pyspark/step5_ctp_product_issuance.py I dummy 20 250
# spark-submit --master yarn /home/coco.chen/pipeline/cia_transaction_detail/pyspark/step5_ctp_product_issuance.py D dummy 20 250
# ongoing:
# spark-submit --master yarn /home/coco.chen/pipeline/cia_transaction_detail/pyspark/step5_ctp_product_issuance.py O 20181225000000 20 250
