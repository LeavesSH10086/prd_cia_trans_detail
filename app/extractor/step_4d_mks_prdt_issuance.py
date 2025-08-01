# Before testing/backfill:
#
# beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_fgl_auditworks_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar BATCH_START_TS=20220101000000 --hivevar NEW_BATCH_TS=20220711000000
# beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_fgl_css_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='2022-03-25' --hivevar NEW_BATCH_DT='2022-07-11'
# beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_2_marks_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20220101000000 --hivevar NEW_BATCH_TS=20220711000000
#
# Testing/backfill:
# This is Marks new version
# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/marks_fix/step_3_marks_run_backfill.py O 20220101000000 15 120
# spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4d_mks_prdt_issuance.py O 20231205000000 50 350 qat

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
# sys.path.append("/home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/")
# sys.path.append("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
# from app.configuration.config import CiaTransDetailConfig
# from app.transformer import utils
# sys.path.remove("/home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/")
# sys.path.remove("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
# ### For DEV
# sys.path.append("/home/yanwy.weiran/workstation/lctp_feature_marks_prdt/prd_cia_trans_detail/")
# sys.path.append("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")
# from app.configuration.config import CiaTransDetailConfig
# from app.transformer import utils
# sys.path.remove("/home/yanwy.weiran/workstation/lctp_feature_marks_prdt/prd_cia_trans_detail/")
# sys.path.remove("/home/yanwy.weiran/airflow/dags/prd_cia_trans_detail/")

# constants
AUDITWORKS_SWITCH_DATE = (2022, 3, 25)
EPCL_SWITCH_DATE = (2024, 9, 17)
EPCL_START_TS = '20240917000000'
EPCL_START_DT = '2024-09-17'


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

            if self.check_date(switch_date=AUDITWORKS_SWITCH_DATE):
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
                print('Auditworks date range: ' + self.last_batch_dt + '-- ' + self.adtwks_end_dt)
                print('CSS date range: ' + self.css_start_dt + '-- ' + self.new_batch_dt)

            else:
                print('CSS Only')
                print('CSS date range:')

                self.new_batch_ts = str(datetime.now().strftime("%Y%m%d000000"))  # End date: today 20220404160629
                self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")  # End date YYYY-DD-MM

                print('CSS date range: ' + self.last_batch_dt + '-- ' + self.new_batch_dt)
        else:
            print('no function for this version, only support On going type')

        # Prepare Marks product table:
        self.marks_product_dim = self.marks_product_dim()
        # Prepare lms issuance table:
        self.lms_bonus_reference = self.lms_bonus_reference()
        # Prepare store dim table:
        self.other_store = self.other_store()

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
                         col('upc_no'),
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
                         # regexp_replace(substring(col('transaction_date'), 12, 8), ':', '').cast(IntegerType())
                         #     .alias('transaction_time'),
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

        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################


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


    def marks_product_dim(self):
        """
        This is mark product table
        eim_unencrypted.base_mks_product_dim
        ##### [20220915 Brand Offers]##################################################
        :return:
        """
        product = (hc.sql("""
        select 
            distinct 
            cast(sku_src_sys_id as string) as PRODUCT_ID, 
                            regexp_replace(trim(sku_num), '^0+', '') as product_number ,
                            regexp_replace(trim(selling_cycle_cd), '^0+', '') as DIVISION_CD,           
                            regexp_replace(trim(world_cd), '^0+', '') as LOB_CD,
                            regexp_replace(trim(alt_world_cd), '^0+', '') as ALT_LOB_CD,               
                            regexp_replace(trim(category_cd), '^0+', '') as SUB_LOB_CD,      
                            regexp_replace(trim(comodity_cd), '^0+', '') as CATEGORY_CD,              
                            regexp_replace(trim(dissection_cd), '^0+', '') as SUBCATEGORY_CD,       
                            regexp_replace(trim(style_cd), '^0+', '') as FINELINE_CD,              
                            brand_nm as BRAND_NAME,
                            upper(regexp_replace(substr(brand_nm, 1, 20), '[^0-9A-Za-z]+', ''))as brand_name_cleaned
            from eim_unencrypted.base_mks_product_dim
            where  
            record_current_ind = 1  
        """)
                   .withColumn('SUB_BRAND_NAME', lit(None).cast(StringType()))
                   )

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (product
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_fgl_prd_dim',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_fgl_prd_dim')
        #  )

        # Found issue: SPC4298010420220323000004705
        # UPC 194514270674 / 627934844809 has multi results
        # bw_customer_analytics2.prd_d_prdupcee has mulit pid vs 1 prd_upd
        ################################################################################################################
        # Write test table End
        ################################################################################################################
        return product

    def lms_bonus_reference(self):
        """
        No partition in the query, need to fix in future!!

        :return:
        """
        mrk_tier_offercode = (hc.sql("""
                select distinct 'MRK' as b, trim(regexp_replace(bonuscode,'"','')) as bonuscode , 'Y' as tier_flag
                from epsilon_lms_unencrypted_raw.lms_bonus_reference
                where record_type = 2
                and regexp_replace(banner,'"','') = 'MRK'
                and regexp_replace(regexp_replace(keycode,'"',''), '[^0-9]', '') = '1'
                -- and rulestatus = 'A'
                and regexp_replace(bonusstatus,'"','') = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                              )
        ##### [20220915 Brand Offers]##################################################
        mrk_brand_offercode = (hc.sql("""
                               select distinct trim(regexp_replace(bonuscode,'"','')) as bonuscode , 'Y' as brand_flag
                               from epsilon_lms_unencrypted_raw.lms_bonus_reference
                               where record_type = 2
                               and regexp_replace(banner,'"','')  IN ('MRK')
                               and regexp_replace(keycode,'"','') = 'BRAND'
                               -- and rulestatus = 'A'
                               and regexp_replace(bonusstatus,'"','')  = 'A'
                               and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                               and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                               """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                               )

        bonus = (hc.sql("""select distinct 
                        case 
                            when regexp_replace(banner,'"','') = 'MRK' then 'MRK' 
                            when regexp_replace(banner,'"','') = 'PHL' then 'FGL'   -- fake banner name for PHL to get product bonus infor
                            else 'FGL' end as b,
                        regexp_replace(banner,'"','') as banner,
                        regexp_replace(bonuscode,'"','') as bonuscode,
                        regexp_replace(bonusstatus,'"','') as bonusstatus,
                        regexp_replace(description,'"','') as description,
                        regexp_replace(shortdesc,'"','') as shortdesc,
                        from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                        from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                        case when substring(bonusend, 1, 4) <> '2099'
                            then add_months(from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")), 1)
                            else from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) 
                        end as new_bonusend,
                        regexp_replace(fixedpoints,'"','') as fixedpoints, --(BONUS_POINT_FIXED_VALUE_QTY)
                        regexp_replace(pointtype,'"','') as pointtype,
                        regexp_replace(maxperperiod,'"','') as maxperperiod,
                        regexp_replace(maxpervisit,'"','') as maxpervisit, --(BONUS_POINT_CAP_PER_TRAN_QTY)
                        regexp_replace(isbase,'"','') as isbase,
                        regexp_replace(ruledescription,'"','') as ruledescription,
                        -- from_unixtime(unix_timestamp(rulestart,"yyyy-MM-ddHH:mm:ss")) as rulestart,
                        -- from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) as  ruleend,
                        -- case when substring(ruleend, 1, 4) <> '2099'
                        --     then add_months(from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")), 1)
                        --     else from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) 
                        -- end as new_ruleend,
                        regexp_replace(keycode,'"','') as keycode	,
                        regexp_replace(operator,'"','') as operator,
                        regexp_replace(trim(regexp_replace(keyvalue,'"','')), '^0+','') as keyvalue,
                        regexp_replace(type,'"','') as type,
                        regexp_replace(pointcap,'"','') as pointcap, -- (BONUS_POINT_LIFETIME_CAP_QTY)
                        regexp_replace(pointcapperiod,'"','') as pointcapperiod, -- (BONUS_MAX_PER_TRANS_AMT)
                        regexp_replace(variablefactor,'"','') as variablefactor	,
                        regexp_replace(calculationtype,'"','') as calculationtype,
                        cast(regexp_replace(regexp_replace(keycode,'"',''), '[^0-9]', '') as bigint) as pt,
                        ROW_NUMBER() OVER (PARTITION BY 
                                                regexp_replace(bonuscode,'"',''), 
                                                regexp_replace(banner,'"',''), 
                                                regexp_replace(keycode,'"',''), 
                                                regexp_replace(keyvalue,'"','') ORDER BY batch_ts desc) as rownumber 
                from epsilon_lms_unencrypted_raw.lms_bonus_reference 
                where record_type = 2
                and regexp_replace(banner,'"','') in ('MRK')
                -- and rulestatus = 'A'
                and regexp_replace(bonusstatus,'"','') = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                 .filter(col('rownumber') == lit(1))
                 .withColumn('product_tier',
                             when(trim(col('keycode')) == lit('Line Item Sku'), lit(7))
                             .otherwise(col('pt'))
                             )
                 .drop('pt'))

        w = Window.partitionBy('banner',
                               'bonuscode',
                               'bonusstatus',
                               'description',
                               'shortdesc',
                               'bonusstart',
                               'bonusend',
                               'ruledescription',
                               # 'rulestart',
                               # 'ruleend'
                               )

        tier = (bonus.join(mrk_tier_offercode, ['bonuscode', 'b'], 'left')
                .withColumn('product_level',
                            when(bonus['product_tier'] == lit(1), lit('DIVISION'))
                            .when(bonus['product_tier'] == lit(2), lit('LOB'))
                            .when(bonus['product_tier'] == lit(3), lit('SUBLOB'))
                            .when(bonus['product_tier'] == lit(4), lit('CATEGORY'))
                            .when(bonus['product_tier'] == lit(5), lit('SUBCATEGORY'))
                            .when(bonus['product_tier'] == lit(6), lit('FINELINE'))
                            .when(bonus['product_tier'] == lit(7), lit('SKU'))
                            .otherwise(lit(None)))
                .withColumn('max_tier', max('product_tier').over(w))
                .filter(col('product_tier') == col('max_tier'))
                )
        ##### [20220915 Brand Offers]##################################################
        w = Window.partitionBy("bonuscode", "keycode", "brand_name_c").orderBy("keyvalue")
        mrk_brand = (bonus.join(mrk_brand_offercode, 'bonuscode', 'inner')
                     .withColumn('product_level', lit('BRAND'))
                     .withColumn('brand_name_c',
                                 upper(regexp_replace(substring(bonus['keyvalue'], 1, 20), "[^0-9A-Za-z]+", ""))
                                 )
                     .withColumn('b', lit('MRK'))
                     .withColumn("brand_dedup", row_number().over(w))
                     .filter(col("brand_dedup") == lit(1))
                     .drop("brand_dedup")
                     )

        marks_product = (self.marks_product_dim
                         .withColumn('b', lit('MRK'))
                         .withColumn('prd_upc', col('product_number'))
                         .withColumn('upc_type', lit('PNUM')))

        # product = marks_product.unionByName(fgl_product)
        product = marks_product

        div = tier.filter(col('product_level') == lit('DIVISION'))
        lob = tier.filter(col('product_level') == lit('LOB'))
        sbl = tier.filter(col('product_level') == lit('SUBLOB'))
        cat = tier.filter(col('product_level') == lit('CATEGORY'))
        sbc = tier.filter(col('product_level') == lit('SUBCATEGORY'))
        fl = tier.filter(col('product_level') == lit('FINELINE'))
        sku = tier.filter(col('product_level') == lit('SKU'))

        col_lst = ["banner",
                   "bonuscode",
                   "bonusstatus",
                   "description",
                   "shortdesc",
                   "bonusstart",
                   "bonusend",
                   "fixedpoints",
                   "pointtype",
                   "maxperperiod",
                   "maxpervisit",
                   "isbase",
                   "ruledescription",
                   # "rulestart",
                   # "ruleend",
                   "keycode",
                   "operator",
                   "keyvalue",
                   "type",
                   "pointcap",
                   "pointcapperiod",
                   "variablefactor",
                   "calculationtype",
                   "product_tier",
                   'prd_upc', 'upc_type', 'product_number', 'product_level',
                   'DIVISION_CD', 'LOB_CD', 'ALT_LOB_CD', 'SUB_LOB_CD', 'CATEGORY_CD',
                   'SUBCATEGORY_CD', 'FINELINE_CD', 'BRAND_NAME', 'SUB_BRAND_NAME', 'new_bonusend', # 'new_ruleend'
                   ]

        div = (div.join(product, [div['keyvalue'] == product['DIVISION_CD'],
                                  div['b'] == product['b']])
               .drop(product['b'])
               .select(col_lst))
        lob = (lob.join(product, [lob['keyvalue'] == product['LOB_CD'],
                                  lob['b'] == product['b']])
               .drop(product['b'])
               .select(col_lst))
        sbl = (sbl.join(product, [sbl['keyvalue'] == product['SUB_LOB_CD'],
                                  sbl['b'] == product['b']])
               .drop(product['b'])
               .select(col_lst))
        cat = (cat.join(product, [cat['keyvalue'] == product['CATEGORY_CD'],
                                  cat['b'] == product['b']])
               .drop(product['b'])
               .select(col_lst))
        sbc = (sbc.join(product, [sbc['keyvalue'] == product['SUBCATEGORY_CD'],
                                  sbc['b'] == product['b']])
               .drop(product['b'])
               .select(col_lst))
        fl = (fl.join(product, [fl['keyvalue'] == product['FINELINE_CD'],
                                fl['b'] == product['b']])
              .drop(product['b'])
              .select(col_lst))
        sku = (sku.join(product, [sku['keyvalue'] == product['prd_upc'],
                                  sku['b'] == product['b']], 'left')
               .drop(product['b'])
               .select(col_lst))
        brnd = (mrk_brand.join(product, [mrk_brand['brand_name_c'] == product['brand_name_cleaned'],
                                         mrk_brand['b'] == product['b']])
                .drop(product['b'])
                .select(col_lst))
        ##### [20220915 Brand Offers]##################################################

        bonus_reference = (div
                           .unionByName(lob)
                           .unionByName(sbl)
                           .unionByName(cat)
                           .unionByName(sbc)
                           .unionByName(fl)
                           .unionByName(sku)
                           .unionByName(brnd)
                           .withColumn('p_banner', col('banner'))
                           )

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (bonus_reference
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_lms_fgl_mks_v2',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_lms_fgl_mks_v2')
        #  )

        # Checked & founded duplicates: 1 product cd vs multi upc cd

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        return bonus_reference

    def other_store(self):
        """
        :return: a dataframe which contains the most current ctr store info
        """
        store = (hc.sql("""
                    select distinct store_num, store_name, state_province as store_province, city as store_city,
                            store_status, postal_code as store_postal_code, FSA as store_fsa,
                            case 
                                when sbu_cd = 'CTR' and store_num = '6997' then 'PHL'
                                else banner_cd end as banner,
                            ROW_NUMBER() OVER (PARTITION BY store_num, banner_cd ORDER BY banner_cd, store_num,store_status)
                             as rownumber
                    from {tbl}
                    where (
                                sbu_cd in ('MRK') and 
                                banner_cd in ('MRK') 
                                )
                            """
                        .format(tbl=constants.STORE_LOOKUP))
                 .filter(col('rownumber') == lit(1)))

        store_mapping = hc.sql("""select 
                                ctfs_store_num,  banner,
                                cast(bu_store_num as int) as bu_store_num
                                from bw_customer_analytics2.prd_ctfs_store_mapping
                                union all 
                                select 
                                    ctfs_store_num,
                                    'PHL' as banner,
                                    cast(bu_store_num as int) as bu_store_num
                                from 
                                    bw_customer_analytics2.prd_phl_ctfs_store_mapping""")

        store_lookup = (store
                        .join(store_mapping,
                              [store["store_num"] == store_mapping["bu_store_num"],
                               store["banner"] == store_mapping["banner"]],
                              "left")
                        .withColumn('str_storid',
                                    when(
                                        (
                                                (store_mapping['bu_store_num'].isNull())
                                                &
                                                (str_length(store["store_num"].cast(StringType())) == lit(3))
                                        ),
                                        concat(lit('4'), store["store_num"].cast(StringType())))
                                    .when(
                                        (
                                                (store_mapping['bu_store_num'].isNull())
                                                &
                                                (str_length(store["store_num"].cast(StringType())) == lit(4))
                                        ),
                                        store["store_num"].cast(StringType()))
                                    .otherwise(store_mapping['ctfs_store_num']))
                        .select(store['store_num'],
                                store['store_name'],
                                store['store_province'],
                                store['store_city'],
                                store['store_status'],
                                store['store_postal_code'],
                                store['store_fsa'],
                                store["banner"],
                                col('str_storid')))

        return store_lookup

    def css_marks_pos_detail(self):
        """
        This function is replace old marks pmm source
        :return:
        """
        marks = (hc.sql(
            """
            select 
            banner,
            p_banner,
            product_num,
            store_num,
            pos_transaction_id,
            transaction_id,
            register_num,
            transaction_date,
            ecomm_flag,
            ecomm_order_id,
            order_cancel_ind,
            store_name,
            store_province,
            store_city,
            store_status,
            store_postal_code,
            store_fsa,
            quantity,
            price,
            sales,
            transaction_unit_price_amt,
            lms_transaction_id,
            p_trans_monthid,
            transaction_time,
            cost,
            check_flag,
            check_array,
            exchange_flag,
            exchange_sales,
            tokens,
            lms_transaction_hash_ctfs
            from 
            {tbl}
            where 
            transaction_date between '{start_dt}' and '{end_dt}'
            """.format(start_dt=self.last_batch_dt,
                       end_dt=self.new_batch_dt,
                       tbl=constants.MAKRS_POS_STG_HASH[env_code])
        )
        )

        return marks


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
                select distinct cardnumber, originating_transnumber, transnumber, product_status, trans_date
                from (
                    select cardnumber, originating_transnumber, transnumber, 'I' as product_status, 
                        from_unixtime(unix_timestamp(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                'yyyy-MM-ddHH:mm:ss')) as trans_date,
                        ROW_NUMBER() OVER(PARTITION BY cardnumber, originating_transnumber, transnumber
                                                ORDER BY transdate desc) as rn
                    from epsilon_lms_encrypted_raw.lms_transaction_summary
                    where partition_batch_ts between {start_ts} and {end_ts}
                    and transactiontype in ('Return', 'Exchange')
                    and banner in ('MRK')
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
                select lms_transaction_id, product_num as product_number, transaction_unit_price_amt as netcost
                from {MRK_POS_STG_HASH}
                """.format(MRK_POS_STG_HASH=constants.MAKRS_POS_STG_HASH[env_code])
            )
        )
        pos_rtn_ext_txns.createOrReplaceTempView("pos_rtn_ext_txns_view")

        sku_return_df = (
            hc.sql(
                """
                select product_number as sku_trim, cardnumber, originating_transnumber, transnumber,
                       product_status, trans_date, netcost, 1 as rownumber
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
            gc_sku_return_df = (hc.sql(""" select
                                            cardnumber, originating_transnumber, transnumber, product_status, netcost,
                                            from_unixtime(unix_timestamp(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                                                                   'yyyy-MM-ddHH:mm:ss'))
                                                 as trans_date, 
                                             regexp_replace(trim(sku), '^0+','') as sku_trim,
                                             ROW_NUMBER() OVER (PARTITION BY originating_transnumber, sku, linenumber
                                                 ORDER BY transdate desc)
                                                as rownumber
                                             from epsilon_lms_encrypted_raw.lms_transaction_detail
                                             where 
                                             partition_batch_ts between {start_ts} and {end_ts}
                                             -- partition_batch_ts >= {start_ts} 
                                             and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                             and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                             and (epcl_profileid is null or trim(epcl_profileid) = '')
                                             and record_type = 2
                                             and product_status = 'I'
                                             and transnumber != originating_transnumber
                                             and  substr(transnumber, 1,3) in ('MRK') """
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


    def product_bonus_code_mapping(self):

        w = Window.partitionBy('transnumber', 'cardnumber').orderBy('orig_transdate')

        sku_purchase_df = (hc.sql("""
                                     select 
                                        cardnumber, originating_transnumber, transnumber, product_status, netcost,
                                        from_unixtime(unix_timestamp(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                                                               'yyyy-MM-ddHH:mm:ss'))
                                            as trans_date, 
                                        regexp_replace(coalesce(split(trim(sku), '_')[1], trim(sku)), '^0+', '') as sku_trim,
                                        ROW_NUMBER() OVER (PARTITION BY transnumber, sku, linenumber
                                                           ORDER BY transdate asc)
                                        as rownumber 
                                     from epsilon_lms_encrypted_raw.lms_transaction_detail
                                     where 
                                     -- partition_batch_ts between {start_ts} and {end_ts}
                                     partition_batch_ts >= {start_ts} 
                                     and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                     -- and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                     and record_type = 2
                                     --and product_status = 'A' 
                                     and transnumber = originating_transnumber
                                     and substr(transnumber, 1,3) in ('MRK') """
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
                              to_timestamp(split(col("trans_date"), '\.').getItem(0),
                                           "yyyy-MM-ddHH:mm:ss"))
                  .withColumn('banner', (when(col('transnumber').substr(1, 1) == 'M', 'MRK')
                                         .when(col('transnumber').substr(1, 3) == 'SPC', 'SPC')
                                         .when(col('transnumber').substr(1, 3) == 'ATM', 'ATM')
                                         .when(col('transnumber').substr(1, 3) == 'PHL',
                                               'PHL')  # fake banner to match PHL product by using SPC product dim
                                         .otherwise(lit(None))))
                  .filter(col('banner').isin(['MRK']))
                  .withColumn("transaction_date", first('orig_transdate').over(w))
                  # .withColumn('qty', 'quantity')
                  # .filter(col('netcost') > lit(0))
                  .select('sku_trim', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber',
                          # 'qty', 'netcost',
                          'product_status', 'transaction_date')
                  .distinct()
                  # .groupBy('sku_trim' ,'banner', 'cardnumber', 'originating_transnumber', 'transnumber',
                  #                      'product_status', 'transaction_date')
                  # .agg(sum(col('qty')).alias('quantity'),
                  #      (sum(col('qty') * col('netcost')) / sum(col('qty'))).alias('nc')
                  #      )
                  # .drop('netcost')
                  # .withColumnRenamed('nc','netcost')
                  )

        bonus_ref = self.lms_bonus_reference.drop('p_banner').filter(
            col('prd_upc') != lit(''))  # need to filter out empty prd_upc

        col_lst = bonus_ref.columns + ['sku_trim', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber'
                                       # ,'quantity', 'net_cost'
            , 'product_status', 'transaction_date']

        bonus_sku = (sku_df.join(bonus_ref,
                                 [sku_df['sku_trim'] == bonus_ref['prd_upc'],
                                  sku_df['banner'] == bonus_ref['banner']])
                     .filter((sku_df['transaction_date'] >= bonus_ref['bonusstart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['new_bonusend']))
                     # .filter((sku_df['transaction_date'] >= bonus_ref['rulestart']))
                     # .filter((sku_df['transaction_date'] <= bonus_ref['new_ruleend']))
                     .drop(bonus_ref['banner'])
                     # .withColumn('net_cost', when(sku_df['netcost'].cast(DoubleType()) >= lit(0),
                     #                              sku_df['netcost'].cast(DoubleType())).otherwise(lit(None)))
                     .select(col_lst)
                     .withColumn('p_banner', (when(col('originating_transnumber').substr(1, 1) == 'M', 'MRK')
                                              .when(col('originating_transnumber').substr(1, 3) == 'SPC', 'SPC')
                                              .when(col('originating_transnumber').substr(1, 3) == 'ATM', 'ATM')
                                              .when(col('originating_transnumber').substr(1, 3) == 'PHL',
                                                    'PHL')  # real banner to match PHL product by using SPC product dim, but this banner is not used for next step ?
                                              .otherwise(lit(None))))
                     # .withColumn('p_banner', sku_df['banner']) # old logic
                     .withColumn("p_trans_monthid",
                                 (regexp_replace(col("transaction_date"), '\-', '').substr(1, 6)))
                     )

        return bonus_sku

    def lms_product_issuance(self):

        bonus_sku = self.product_bonus_code_mapping().drop('banner', 'p_banner', 'p_trans_monthid')

        w = Window.partitionBy('banner', 'originating_transnumber')  # .orderBy('pointdate')

        raw_point_dtl = (
            hc.sql(
                """
                select 
                    transnumber,
                    originating_transnumber,
                    original_transaction_num, 
                    bonuscode, 
                    earnedonvalue, 
                    loyaltycurrency,
                    pointtype, 
                    pointdate,
                    transdate,
                    transactiontype,
                    banner,
                    cardnumber,
                    collect_set(transactiontype) over (partition by originating_transnumber)  as c1,
                    ROW_NUMBER() OVER (PARTITION BY originating_transnumber ORDER BY original_transaction_num DESC) AS rn
                from 
                    epsilon_lms_encrypted_raw.lms_point_detail
                where 
                    partition_batch_ts >= {start_ts} 
                    and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                    and record_type = 2
                    and banner in ('MRK')
                """.format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                           last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt)
            )
        )
        raw_point_dtl.cache()
        print("raw_point_dtl: ", raw_point_dtl.take(1))  # triggering the cache

        raw_point_dtl.createOrReplaceTempView("raw_point_dtl")  # To be utilized in point_dtl query

        point_dtl = (hc.sql("""
        select
            banner,
            case when transnumber like '%CNL%' then original_transaction_num
                 when originating_transnumber like '%CNL%' then transnumber
                 else originating_transnumber 
            end as originating_transnumber, 
            bonuscode,
            sum(earnedonvalue) as earned_on_value,
            sum(loyaltycurrency_earned) as loyalty_currency,
            sum(loyaltycurrency_redeemed) as loyalty_currency_redeemed,
            collect_set(transactiontype1) as transactiontype_array,
            min(trans_date)as transaction_date
        from (
            select 
                 *,
                 first_value(transactiontype0)  over (partition by originating_transnumber order by pointdate desc)  as transactiontype1
                 from 
                 (
                select 
                * , 
                case 
                    when transnumber like '%CNL%' then from_unixtime(unix_timestamp(substr(original_transaction_num, 12, 8) ,'yyyyMMdd'), 'yyyy-MM-dd')  
                    when originating_transnumber like '%CNL%' then from_unixtime(unix_timestamp(substr(transnumber, 12, 8) ,'yyyyMMdd'), 'yyyy-MM-dd') 
                    when trim(transdate) = '' or isnull(transdate) then coalesce(
                        from_unixtime(unix_timestamp(substr(regexp_replace(pointdate, ' ',''), 1, 18), 'yyyy-MM-ddHH:mm:ss')), 
                        from_unixtime(unix_timestamp('2099-12-3123:59:59', 'yyyy-MM-ddHH:mm:ss')))
                    else from_unixtime(unix_timestamp(
                                            coalesce(
                                                substr(regexp_replace(transdate, ' ',''), 1, 18), 
                                                substr(regexp_replace(pointdate, ' ',''), 1, 18)
                                                ), 'yyyy-MM-ddHH:mm:ss'))
                    end as trans_date,
                case when originating_transnumber != transnumber then new_transactiontype 
                     when originating_transnumber = transnumber 
                        and new_transactiontype like '%Redeem%' then 'Purchase'
                    else new_transactiontype end as transactiontype0,
                case when  new_transactiontype like '%Redeem%' or pointtype = 'REDEEM' 
                        then loyaltycurrency 
                    else 0 end as loyaltycurrency_redeemed, 
                case when  new_transactiontype not like '%Redeem%' and pointtype != 'REDEEM'
                        then loyaltycurrency 
                    else 0 end as loyaltycurrency_earned                    
                from 
                (
                    select 
                    case 
                        when transactiontype = 'Purchase' and array_contains(c1, 'Exchange') then 'Exchange'
                        when transactiontype = 'Purchase' and array_contains(c1, 'Return') then 'Return'
                        when transactiontype = 'Purchase' and array_contains(c1, 'Reversal') then 'Reversal'
                        when transactiontype like '%Redeem%' and array_contains(c1, 'Exchange') then 'Exchange'
                        when transactiontype like '%Redeem%' and array_contains(c1, 'Return') then 'Return'
                        when transactiontype like '%Redeem%' and array_contains(c1, 'Reversal') then 'Reversal'
                    else transactiontype end as new_transactiontype,
                    *
                    from raw_point_dtl as a
                ) as b
                order by banner, cardnumber, pointdate 
            ) as c
        ) as d
        group by
            banner,
            case 
            when transnumber like '%CNL%' then original_transaction_num
            when originating_transnumber like '%CNL%' then transnumber
            else originating_transnumber 
            end,
            bonuscode
                            """)
                     .withColumn("transactiontype", col('transactiontype_array')[0])
                     .filter(~((col("loyalty_currency") == 0) &
                        (col("loyalty_currency_redeemed") == 0) &
                        ~array_contains(col('transactiontype_array'), 'Exchange')))
        )

        point_dtl_col_lst = ['banner',
                             'originating_transnumber',
                             'bonuscode',
                             'earned_on_value',
                             'loyalty_currency',
                             'loyalty_currency_redeemed',
                             'transactiontype_array',
                             'transaction_date',
                             'transactiontype',
                             'cardnumber']

        # Fix columns for correct join
        raw_point_dtl = (raw_point_dtl
                         .withColumnRenamed('originating_transnumber','originating_transnumber1')
                         .drop(raw_point_dtl['bonuscode'])
                         .drop(raw_point_dtl['transactiontype'])
                         .drop(raw_point_dtl['banner'])
                         )

        point_dtl = point_dtl.join(
            raw_point_dtl,
            on=point_dtl['originating_transnumber'] == raw_point_dtl['originating_transnumber1']
        ).filter(raw_point_dtl['rn'] == 1).select(*point_dtl_col_lst)

        col_lst = bonus_sku.columns + ['originating_transnumber',
                                       'earnedonvalue',
                                       'loyaltycurrency',
                                       'loyaltycurrency_redeemed',
                                       'transaction_datetime',
                                       'upc_prd_num',
                                       'p_trans_monthid',
                                       'transactiontype',
                                       'banner']

        # point_dtl.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(5, False)

        lms_product_issuance = (
            point_dtl.join(bonus_sku,  # joined result set of lms_transaction_detail and bonus_reference
                           [bonus_sku['originating_transnumber'] == point_dtl['originating_transnumber'],
                            bonus_sku['bonuscode'] == point_dtl['bonuscode'],
                            substring(bonus_sku['transaction_date'], 1, 16) == substring(point_dtl['transaction_date'], 1, 16)],
                           'left')
                .drop(bonus_sku['cardnumber'])
                .drop(bonus_sku['originating_transnumber'])
                .drop(bonus_sku['bonuscode'])
                .withColumn('transaction_datetime',
                            when(point_dtl['transaction_date'].isNotNull(),
                                 point_dtl['transaction_date'])
                            .otherwise(bonus_sku['transaction_date']))
                .drop(point_dtl['transaction_date'])
                .drop(bonus_sku['transaction_date'])
                .drop(bonus_sku['cardnumber'])
                .withColumn('transaction_date', to_date(col('transaction_datetime')))
                # .withColumn('p_banner', point_dtl['banner'])
                .withColumn('earnedonvalue',
                            coalesce(col('earned_on_value'), lit(0)).cast(DoubleType()))
                .withColumn('loyaltycurrency',
                            coalesce(col('loyalty_currency'), lit(0)).cast(DoubleType()))
                .withColumn('loyaltycurrency_redeemed',
                            coalesce(col('loyalty_currency_redeemed'), lit(0)).cast(DoubleType()))
                .withColumn('upc_prd_num', when(col('prd_upc').isNull(), lit('9999999'))
                            .otherwise(col('prd_upc')))
                .withColumn("p_trans_monthid",
                            (regexp_replace(col("transaction_datetime"), '\-', '').substr(1, 6)))
                .select(col_lst)
        )

        return lms_product_issuance

    def lms_ectm_product(self):
        """
        [2022-06-24]
        To prepare product issuance with weight ready
        Need to confirm start date and end date limits

        :return:
        """

        ectm_product = (hc.sql(
            """
            select 
            case 
                when bonus_qualifier_cd like 'Transaction%'
                then 'other_bonus'
                when bonus_qualifier_cd is null and bonus_cd = 'REDEEM'
                then 'redeem'
                else 'product_bonus'
            end as ectm_type,
            loyalty_card_num,
            originating_lms_transaction_id, 
            -- transaction_date,
            cast(cast(product_num as BIGINT) as string)  as product_num, 
            bonus_cd, 
            sku_loyalty_currency_amt, 
            bonus_qualifier_cd
            FROM        
            {tbl} as main 
            WHERE 
            banner_cd in ('MKS')
            AND 
            transaction_date between {start_dt} and {end_dt}
            AND
            not (
             bonus_qualifier_cd like 'Transaction%'
            or 
            (bonus_qualifier_cd is null and bonus_cd = 'REDEEM')
            )
            """.format(tbl=constants.BASE_ECTM_ITEM_CHANGE_FCT[env_code],
                       start_dt=self.last_batch_dt,
                       end_dt=self.new_batch_dt)
        )
        )

        return ectm_product

    def lms_ectm_other(self):

        ectm_other = (hc.sql(
            """
            select 
            case 
                when bonus_qualifier_cd like 'Transaction%'
                then 'other_bonus'
                when bonus_qualifier_cd is null and bonus_cd = 'REDEEM'
                then 'redeem'
                else 'product_bonus'
            end as ectm_type,
            loyalty_card_num,
            originating_lms_transaction_id, 
            -- transaction_date,
            cast(cast(product_num as BIGINT) as string)  as product_num, 
            bonus_cd, 
            sku_loyalty_currency_amt, 
            bonus_qualifier_cd
            FROM        
            {tbl} as main 
            WHERE 
            banner_cd in ('MKS')
            AND 
            transaction_date between {start_dt} and {end_dt}
            AND 
            (bonus_qualifier_cd like 'Transaction%')
            """.format(tbl=constants.BASE_ECTM_ITEM_CHANGE_FCT[env_code],
                       start_dt=self.last_batch_dt,
                       end_dt=self.new_batch_dt)
        )
        )

        return ectm_other

    def lms_ectm_redeem(self):
        ectm_redeem = (hc.sql(
            """
            select 
            case 
                when bonus_qualifier_cd like 'Transaction%'
                then 'other_bonus'
                when bonus_qualifier_cd is null and bonus_cd = 'REDEEM'
                then 'redeem'
                else 'product_bonus'
            end as ectm_type,
            loyalty_card_num,
            originating_lms_transaction_id, 
            -- transaction_date,
            cast(cast(product_num as BIGINT) as string)  as product_num,  
            bonus_cd, 
            sku_loyalty_currency_amt, 
            bonus_qualifier_cd
            FROM        
            {tbl} as main 
            WHERE 
            banner_cd in ('MKS')
            AND 
            transaction_date between {start_dt} and {end_dt}
            AND 
            (bonus_qualifier_cd is null and bonus_cd = 'REDEEM')
            """.format(tbl=constants.BASE_ECTM_ITEM_CHANGE_FCT[env_code],
                       start_dt=self.last_batch_dt,
                       end_dt=self.new_batch_dt)
        )
        )

        return ectm_redeem


    def get_coupon(self):
        df_coupon = (hc.sql(
            """
            select 
            transaction,
            coupon_flag as coupon_flag_stg,
            coupon_details
            from 
            {tbl}
            """.format(tbl=constants.MKS_COUPON_DETAIL[env_code])
        )
        )
        return df_coupon

    def get_gift_redeem(self):
        df_gift_redeem = (hc.sql(
            """
            select 
            transaction,
            gift_card_redeem_flag as gift_card_redeem_flag_stg,
            gift_card_redeem_details
            from 
            {tbl}
            """.format(tbl=constants.MKS_GIFT_REDEEM_DETAIL[env_code])
        )
        )
        return df_gift_redeem

    def get_gift_purchase(self):
        df_gift_purchase = (hc.sql(
            """
            select 
            transaction,
            gift_card_purchase_flag as gift_card_purchase_flag_stg,
            gift_card_purchase_details
            from 
            {tbl}
            """.format(tbl=constants.MKS_GIFT_PURCHASE_DETAIL[env_code])
        )
        )
        return df_gift_purchase

    def get_not_earn_lms_txn(self):

        not_earn_lms_txn = (hc.sql("""
            select * 
            from {tbl}
            where txn_banner IN ('MKS', 'MRK')
        """.format(tbl=constants.NOT_EARN_LMS_TXN)
        )
        )
        return not_earn_lms_txn


    def trigger_func(self):
        lms = (
            self.lms_product_issuance()  # this is the result set of lms_point_detial, lms_transaction_detail, lms_bonus_reference
                # .withColumn('slen', str_length(col('originating_transnumber') - lit(2)))
                .withColumn('ecomm_opid',
                            when(substring(col('originating_transnumber'), 8, 4) == lit('9999'), lit('9999')).otherwise(
                                '999'))
                .withColumn('fixed_length',
                            length(regexp_extract(col('originating_transnumber'), '(\w+\d+RTN)(\d+)', 2)) - 2)
                .withColumn('before_rtn', regexp_extract(col('originating_transnumber'), '(\w+\d+RTN)(\d+)', 2))
                .withColumn('ctc_join_key',
                            ############################################################### Follwing logic should change for ectm rtn fix
                            # LMS: RTN Length -- 31, 32
                            # LMS LENGTH after RTN:  31 --> 9   32 --> 10
                            # POS: RTN Length -- 33, 34
                            # POS LENGTH after RTN -- 33 --> 11 34 --> 12
                            when(
                                (col('originating_transnumber').like("%RTN%"))
                                ,
                                concat(
                                    substring(col('originating_transnumber'), 1, 7),
                                    col('ecomm_opid'),
                                    regexp_replace(substring(col('transaction_date'), 1, 10), '-', ''),
                                    lit('RTN'),
                                    expr("substring(before_rtn, 1, fixed_length)")
                                )
                            )
                            .otherwise(col('originating_transnumber'))
                            )
                .repartition(600,
                             ["banner", 'originating_transnumber', 'upc_prd_num'])
        )

        lms.cache()
        # lms.count()

        # lms.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(5, False)

        lms_product = (lms.filter(lms['upc_prd_num'] != lit('9999999'))
                       .withColumn('product_bonuscode_detail_exploded',
                                   create_map(lit('bonuscode'), col('bonuscode'),
                                              lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                              lit('earnedonvalue'), col('earnedonvalue'),
                                              lit('description'), col('description'))
                                   )
                       .select('ctc_join_key', 'originating_transnumber', 'cardnumber', 'upc_prd_num',
                               'transaction_date',
                               'transactiontype', 'product_bonuscode_detail_exploded')
                       )

        lms_other = (lms.filter(lms['upc_prd_num'] == lit('9999999'))
                     .withColumn('other_bonuscode_detail_exploded',
                                 create_map(lit('bonuscode'), col('bonuscode'),
                                            lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                            lit('loyaltycurrency_redeemed'), col('loyaltycurrency_redeemed'),
                                            lit('earnedonvalue'), col('earnedonvalue'),
                                            lit('description'), col('description'))
                                 )
                     .withColumn('tmp_earn_points_flag', lit('Y'))
                     .withColumn('tmp_loyalty_flag', lit('Y'))
                     .select('ctc_join_key', 'originating_transnumber', 'cardnumber', 'upc_prd_num', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded','tmp_earn_points_flag','tmp_loyalty_flag')
                     )

        # lms_other.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(10, False)

        # w = Window.partitionBy('lms_transaction_id', 'dt')
        w = Window.partitionBy('store_num', 'transaction_date', 'register_num', 'pos_transaction_id', 'lms_transaction_id')
        w_p = Window.partitionBy('store_num', 'transaction_date', 'register_num', 'lms_transaction_id')
        w_e = Window.partitionBy('store_num', 'transaction_date', 'register_num', 'lms_transaction_id')

        # marks = (self.css_marks_pos_detail()
        #          .withColumn('dt', to_date(col('transaction_date')))
        #          .withColumn('total_sales',
        #                      when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.00)),
        #                           round(sum(col('sales')).over(w), 2))
        #                      .otherwise(lit(0)))
        #          .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
        #                      .otherwise(round((col('sales') / col('total_sales')), 6))
        #                      )
        #          .drop('total_sales')
        #          )  # could've been done in  marks_pos_detail()

        marks_purchase = (self.css_marks_pos_detail()
                          .filter(col('exchange_flag') == False)
                          .withColumn('dt', to_date(col('transaction_date')))
                          .withColumn('total_sales',
                                      when((abs(round(sum(col('sales')).over(w_p), 2)) >= lit(0.01)),
                                           round(sum(col('sales')).over(w_p), 2))
                                      .otherwise(lit(0)))
                          .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                      .otherwise(round((col('sales') / col('total_sales')), 6))
                                      )
                          .drop('total_sales')
                          )

        marks_exchange = (self.css_marks_pos_detail()
                          .filter(col('exchange_flag') == True)
                          .withColumn('dt', to_date(col('transaction_date')))
                          .withColumn('total_sales',
                                      when((abs(round(sum(col('exchange_sales')).over(w_e), 2)) >= lit(0.01)),
                                           round(sum(col('exchange_sales')).over(w_e), 2))
                                      .otherwise(lit(0)))
                          .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                      .otherwise(round((col('exchange_sales') / col('total_sales')), 6))
                                      )
                          .drop('total_sales')
                          )  # could've been done in  marks_pos_detail()

        marks = marks_purchase.unionByName(marks_exchange)

        marks_product = self.marks_product_dim

        col_list = ['store_num',
                    'pos_transaction_id',
                    'transaction_id',
                    'register_num',
                    'transaction_time',
                    'transaction_date',
                    'ecomm_flag',
                    'ecomm_order_id',
                    'product_number',
                    'upc_no',
                    'quantity',
                    'price',
                    'sales',
                    'transaction_unit_price_amt',
                    'lms_transaction_id',
                    'banner',
                    'p_banner',
                    'store_name',
                    'store_province',
                    'store_city',
                    'store_status',
                    'store_postal_code',
                    'store_fsa',
                    'p_trans_monthid',
                    'cost',
                    'deal_num',
                    'deal_year',
                    'order_cancel_ind',
                    'weight',
                    'division_cd',
                    'lob_cd',
                    'alt_lob_cd',
                    'sub_lob_cd',
                    'category_cd',
                    'subcategory_cd',
                    'fineline_cd',
                    'brand_name',
                    'sub_brand_name',
                    'exchange_sales',
                    'exchange_flag',
                    'tokens',
                    'lms_transaction_hash_ctfs']

        marks = (marks
                 .join(marks_product, marks['product_num'] == marks_product['product_number'], 'left')
                 .drop(marks_product['product_id'])
                 # .drop(marks['product_id'])
                 # .withColumn('cost', lit(None).cast(DoubleType()))
                 .withColumn('deal_num', lit(None).cast(StringType()))
                 .withColumn('deal_year', lit(None).cast(StringType()))
                 .withColumn('upc_no', marks_product['product_number'])
                 .select(*col_list)
                 )

        pos = (marks
               .withColumn('dummy_upc_prd_num', lit('9999999'))
               .repartition(600, ['p_banner', 'lms_transaction_id', 'upc_no', 'p_trans_monthid'])
               )

        pos.cache()
        pos.count()

        # pos.filter(col('lms_transaction_id') == lit('SPC4238010320190101000003129')).show(10, False)
        ectm_product = self.lms_ectm_product()
        ectm_other = self.lms_ectm_other()
        ectm_redeem = self.lms_ectm_redeem()

        product_issuance = (pos.join(lms_product,
                                     # lms_product contains all product specific lm transaction detail data at bonus_code X product level
                                     [pos['lms_transaction_id'] == lms_product['ctc_join_key'],
                                      pos['upc_no'] == lms_product['upc_prd_num'],
                                      pos['transaction_date'] == lms_product['transaction_date']
                                      ],
                                     'inner')
            .join(ectm_product,
                  [pos['lms_transaction_id'] == ectm_product['originating_lms_transaction_id'],
                   pos['upc_no'] == ectm_product['product_num']],
                  'left')
            .drop(lms_product['transaction_date'])
            .withColumn('product_bonuscode_detail_updated',
                        when((pos['exchange_flag'] == True),
                             create_map(
                                 lit('bonuscode'),
                                 lms_product['product_bonuscode_detail_exploded'].getItem('bonuscode'),

                                 lit('loyaltycurrency_earned'),
                                 coalesce(
                                     # round(ectm_product['sku_loyalty_currency_amt'], 4),
                                     round(
                                         (lms_product['product_bonuscode_detail_exploded'].getItem(
                                             'loyaltycurrency_earned')
                                          *
                                          (pos['exchange_sales'] / lms_product[
                                              'product_bonuscode_detail_exploded'].getItem(
                                              'earnedonvalue'))
                                          ), 4)
                                 ),
                                 lit('description'),
                                 lms_product['product_bonuscode_detail_exploded'].getItem('description')
                             ))
                        .otherwise(
                            create_map(
                                lit('bonuscode'),
                                lms_product['product_bonuscode_detail_exploded'].getItem('bonuscode'),

                                lit('loyaltycurrency_earned'),
                                coalesce(
                                    # round(ectm_product['sku_loyalty_currency_amt'], 4),
                                    round(
                                        (lms_product['product_bonuscode_detail_exploded'].getItem(
                                            'loyaltycurrency_earned')
                                         *
                                         (pos['sales'] / lms_product[
                                             'product_bonuscode_detail_exploded'].getItem(
                                             'earnedonvalue'))
                                         ), 4)
                                ),
                                lit('description'),
                                lms_product['product_bonuscode_detail_exploded'].getItem('description')
                            )
                        )
                        )
            .select(pos['lms_transaction_id'].alias('lms_transaction_id1'),
                    lms_product['cardnumber'].alias('loyalty_card_num1'),
                    pos['upc_no'].alias('upc_no1'),
                    pos['transaction_date'].alias('transaction_date1'),
                    col('product_bonuscode_detail_updated'))
            .groupBy('lms_transaction_id1',
                     'loyalty_card_num1',
                     'upc_no1',
                     'transaction_date1')
            .agg(
            collect_list(col('product_bonuscode_detail_updated')).alias('product_bonuscode_detail'),
            sum(col('product_bonuscode_detail_updated').getItem('loyaltycurrency_earned')).alias(
                'product_loyaltycurrency_earned'))
        )

        col_other = pos.columns + ['cardnumber', 'other_bonuscode_detail_updated', 'transactiontype','earn_points_flag','loyalty_flag']
        col_other1 = pos.columns + ['cardnumber', 'transactiontype','earn_points_flag','loyalty_flag']

        other_issuance = (pos.join(lms_other,
                                   [pos['lms_transaction_id'] == lms_other['ctc_join_key'],
                                    pos['dummy_upc_prd_num'] == lms_other['upc_prd_num'],
                                    pos['transaction_date'] == lms_other['transaction_date']
                                    ],
                                   # pos['transaction_date'] == lms_other['transaction_date']],
                                   'left')
                          .join(ectm_other,
                                [pos['lms_transaction_id'] == ectm_other['originating_lms_transaction_id'],
                                 pos['upc_no'] == ectm_other['product_num'],
                                 lms_other['other_bonuscode_detail_exploded'].getItem('bonuscode') == ectm_other[
                                     'bonus_cd']
                                 ],
                                'left')
                          .join(ectm_redeem,
                                [pos['lms_transaction_id'] == ectm_redeem['originating_lms_transaction_id'],
                                 pos['upc_no'] == ectm_redeem['product_num']],
                                'left')

                          .drop(lms_other['transaction_date'])
                          .withColumn('other_bonuscode_detail_updated',
                                      create_map(
                                          lit('bonuscode'),
                                          lms_other['other_bonuscode_detail_exploded'].getItem('bonuscode'),
                                          lit('loyaltycurrency_earned'),
                                          coalesce(
                                              # round(ectm_other['sku_loyalty_currency_amt'], 4),
                                              round((lms_other['other_bonuscode_detail_exploded'].getItem(
                                                  'loyaltycurrency_earned') * pos['weight']), 4),
                                              round(ectm_other['sku_loyalty_currency_amt'], 4)
                                          ),
                                          lit('loyaltycurrency_redeemed'),
                                          coalesce(
                                              # round(ectm_redeem['sku_loyalty_currency_amt'], 4),
                                              round((lms_other['other_bonuscode_detail_exploded'].getItem(
                                                  'loyaltycurrency_redeemed') * pos['weight']), 4),
                                              round(ectm_redeem['sku_loyalty_currency_amt'], 4)
                                          ),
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

        w = Window.partitionBy('lms_transaction_id', 'transaction_date')

        not_earn_lms_txn = self.get_not_earn_lms_txn()

        df_coupon = self.get_coupon()
        df_gift_redeem = self.get_gift_redeem()
        df_gift_purchase = self.get_gift_purchase()
        lms_account_dim = self.get_lms_account_dim()

        detail = (other_issuance
                  .join(product_issuance,
                        [other_issuance['lms_transaction_id'] == product_issuance['lms_transaction_id1'],
                         other_issuance['upc_no'] == product_issuance['upc_no1'],
                         other_issuance['transaction_date'] == product_issuance['transaction_date1']],
                        'left')
                  .withColumn("digital_product_p_code", lit(None).cast(StringType()))
                  .withColumn('total_loyaltycurrency_earned',
                              coalesce(col('other_loyaltycurrency_earned'), lit(0)) + coalesce(
                                  col('product_loyaltycurrency_earned'), lit(0))
                              )
                  .withColumn('tmp', coalesce(product_issuance['loyalty_card_num1'], other_issuance['cardnumber']))
                  .withColumn('loyalty_card_num', max('tmp').over(w))
                  .withColumn("p_trans_dateid",
                              (regexp_replace(col("transaction_date"), '\-', '').substr(1, 8)))
                  .withColumn('earn_points_flag', other_issuance['earn_points_flag'])
                  .withColumn('loyalty_flag', other_issuance['loyalty_flag'])
                  .join(df_coupon,
                        [other_issuance['transaction_id'] == df_coupon['transaction']],
                        'left')
                  .withColumn("coupon_flag", lit(None).cast(StringType()))
                  .withColumn("coupon_details", df_coupon['coupon_details'])
                  .join(df_gift_redeem,
                        [other_issuance['transaction_id'] == df_gift_redeem['transaction']],
                        'left')
                  .withColumn("gift_card_redeem_flag",
                              when(df_gift_redeem['gift_card_redeem_flag_stg'] == lit('Y'), lit('Y'))
                              .otherwise(lit('N'))
                              )
                  .withColumn("gift_card_redeem_details", df_gift_redeem['gift_card_redeem_details'])
                  .join(df_gift_purchase,
                        [other_issuance['transaction_id'] == df_gift_purchase['transaction']],
                        'left')
                  .withColumn("gift_card_purchase_flag",
                              when(df_gift_purchase['gift_card_purchase_flag_stg'] == lit('Y'), lit('Y'))
                              .otherwise(lit('N'))
                              )
                  .withColumn("gift_card_purchase_details", df_gift_purchase['gift_card_purchase_details'])
                  .join(lms_account_dim,
                        [col('loyalty_card_num') == lms_account_dim['cardnumber']],
                        'left')
                  .select(*self.col_list
                          )
                  )

        # seperating the df based on current loyalty flag
        issuance_loyalty = detail.filter(col('loyalty_flag') == lit('Y'))
        issuance_non_loyalty = detail.filter(col('loyalty_flag') == lit('N'))

        # retrieve loyalty info for not_earn_lms_txn in main df
        issuance_non_loyalty = (issuance_non_loyalty.join(broadcast(not_earn_lms_txn),
                                                          issuance_non_loyalty['lms_transaction_id'] ==
                                                          not_earn_lms_txn['lms_id'], 'left')
                                .withColumn('loyalty_flag',
                                            when((not_earn_lms_txn['lms_id'].isNotNull()),
                                                 lit('Y'))
                                            .otherwise(issuance_non_loyalty[
                                                           'loyalty_flag']))  ##updating the loyalty flag if needed
                                .withColumn('loyalty_card_num',
                                            coalesce(issuance_non_loyalty['loyalty_card_num'],
                                                     not_earn_lms_txn['cardnumber']))
                                .withColumn('epcl_profileid', coalesce(issuance_non_loyalty['epcl_profileid'],
                                                                       not_earn_lms_txn['epcl_profile_id']))
                                .withColumn('enrollment_status',
                                            coalesce(issuance_non_loyalty['enrollment_status'],
                                                     not_earn_lms_txn['epcl_enrollment_status']))
                                .withColumn('epcl_cardstatus', coalesce(issuance_non_loyalty['epcl_cardstatus'],
                                                                        not_earn_lms_txn[
                                                                            'epcl_card_status']))
                                .withColumn('suspendedflag', coalesce(issuance_non_loyalty['suspendedflag'],
                                                                      not_earn_lms_txn['suspended_flag']))
                                .withColumn('transactiontype', coalesce(issuance_non_loyalty['transactiontype'],
                                                                        not_earn_lms_txn[
                                                                            'transaction_type']))
                                .select(*self.col_list)
                                )

        detail = issuance_loyalty.union(issuance_non_loyalty)

        return detail

    # @staticmethod
    # def time_func(func):
    #     def wrapper():
    #         start_time = time.time()
    #
    #         func()
    #
    #         print("--- %s seconds before sc.stop()---" % (time.time() - start_time))
    #         sc.stop()
    #         print("--- %s seconds after sc.stop()---" % (time.time() - start_time))
    #
    #     return wrapper


if __name__ == '__main__':
    conf = SparkConf()
    conf.setAppName("step4_mks_product_issuance")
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
    conf.set("spark.hive.mapred.supports.subdirectories", True)
    conf.set("spark.hadoop.mapreduce.input.fileinputformat.input.dir.recursive", True)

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

    # Performance test:
    # product_issuance = BuildTransactionSku(load_type, last_batch_ts).test_func_marks()

    product_issuance = BuildTransactionSku(load_type, last_batch_ts).trigger_func()

    ################################################################################################################
    # Write test table Start
    ################################################################################################################
    # (product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.ay_test_product_issuance_mks',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_product_issuance_mks')
    #  )
    #
    # # Checked & founded ...

    ################################################################################################################
    # Write test table End
    ################################################################################################################

    dbname, tblname = constants.TRANSACTION_DETAIL[env_code].split('.')

    if load_type == 'O':
        suffix = ''
        mode = 'append'
    elif load_type == 'I':
        suffix = '_backfill_other_20141028_20171130'
        mode = 'overwrite'
    elif load_type == 'D':
        suffix = '_backfill_other_20171201_20181231'
        mode = 'overwrite'

    (product_issuance
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode(mode)
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet('hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/{tblname}{suf}'
              .format(tblname=tblname.lower(), suf=suffix)))

    # (product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.rv_test_product_issuance_mrk_broadcast',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/rv_test_product_issuance_mrk_broadcast')
    #  )


    print('IT GETS HERE')


    ################################################################################################################

    sc.stop()

