"""
spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4e_fglf_prdt_issuance.py O 20231205000000 50 350 qat
"""
from pyspark import SparkConf, SparkContext

import sys, os

sys.path.append(os.getcwd())
# import constants
# import utils

from pyspark.sql import HiveContext
from pyspark.sql.functions import *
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

# constants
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
            - 'O':  LMS : 20181225~current
                    POS : 20181225~current
        :param last_batch_ts:
        """
        self.load_type = load_type
        if self.load_type == 'I':
            self.last_batch_ts = 20190415000000
            self.last_batch_dt = '2019-04-15'

            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
            self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

        else:
            self.last_batch_ts = last_batch_ts
            self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-' + str(last_batch_ts)[6:8]
            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
            self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

        self.fglf_product_dim = self.fglf_product_dim()
        self.lms_bonus_reference = self.lms_bonus_reference()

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


    def fglf_product_dim(self):

        product = (hc.sql("""
                select distinct  regexp_replace(trim(ITEM_BARCODE), '^0+','') as ITEM_BARCODE, 
                    cast(PRODUCT_NUM as string) as product_number ,
                    trim(div_num) as DIVISION_CD,                 
                    trim(dept_num) as LOB_CD,                     
                    trim(subdept_num) as SUB_LOB_CD,            
                    trim(class_num) as CATEGORY_CD,      
                    cast(Null as string) as SUBCATEGORY_CD,
                    cast(Null as string) as FINELINE_CD, 
                    brand_nm as BRAND_NAME,
                    cast(Null as string) as SUB_BRAND_NAME  -- sku different from PRODUCT_ID and is not in this table, but echos keycode = 'Line Item Sku'
                from {tbl}""".format(tbl=constants.FGLF_PRODUCT_ITEM_FCT))
                   )

        return product

    def lms_bonus_reference(self):
        spc_tier_offercode = (hc.sql("""
                select distinct 
                trim(regexp_replace(bonuscode,'"','')) as bonuscode , 
                'Y' as tier_flag
                from epsilon_lms_unencrypted_raw.lms_bonus_reference
                where record_type = 2
                and regexp_replace(banner,'"','') in ('ATF', 'SEF','SRF','HOC')
                and regexp_replace(regexp_replace(keycode,'"',''), '[^0-9]', '') = '1'
                -- and rulestatus = 'A'
                and regexp_replace(bonusstatus,'"','') = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}"
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}"
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                              )

        bonus = (hc.sql("""select distinct 
                        regexp_replace(banner,'"','') as banner,
                        regexp_replace(bonuscode,'"','') as bonuscode,
                        regexp_replace(bonusstatus,'"','') as bonusstatus,
                        regexp_replace(description,'"','') as description,
                        regexp_replace(shortdesc,'"','') as shortdesc,
                        from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                        from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                        regexp_replace(fixedpoints,'"','') as fixedpoints, --(BONUS_POINT_FIXED_VALUE_QTY)
                        regexp_replace(pointtype,'"','') as pointtype,
                        regexp_replace(maxperperiod,'"','') as maxperperiod,
                        regexp_replace(maxpervisit,'"','') as maxpervisit, --(BONUS_POINT_CAP_PER_TRAN_QTY)
                        regexp_replace(isbase,'"','') as isbase,
                        regexp_replace(ruledescription,'"','') as ruledescription,
                        -- from_unixtime(unix_timestamp(rulestart,"yyyy-MM-ddHH:mm:ss")) as rulestart,
                        -- from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) as  ruleend,
                        regexp_replace(keycode,'"','') as keycode	,
                        regexp_replace(operator,'"','') as operator,
                        -- regexp_replace(trim(keyvalue), '^0','') as keyvalue,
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
                and regexp_replace(banner,'"','') in ('ATF', 'SEF','SRF','HOC')
                -- and rulestatus = 'A'
                and regexp_replace(bonusstatus,'"','') = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                 .filter(col('rownumber') == lit(1))
                 .withColumn('product_tier',
                             when(trim(col('keycode'))==lit('Line Item Sku'), lit(7))
                             .otherwise(col('pt'))
                             )
                 )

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

        tier = (bonus.join(spc_tier_offercode, ['bonuscode'], 'left')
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

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (tier
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_fglf_tier',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_fglf_tier')
        #  )

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        product = (self.fglf_product_dim
                       )

        div = tier.filter(col('product_level') == lit('DIVISION'))
        lob = tier.filter(col('product_level') == lit('LOB'))
        sbl = tier.filter(col('product_level') == lit('SUBLOB'))
        cat = tier.filter(col('product_level') == lit('CATEGORY'))
        # sbc = tier.filter(col('product_level') == lit('SUBCATEGORY'))
        # fl = tier.filter(col('product_level') == lit('FINELINE'))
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
                   'ITEM_BARCODE', 'product_number', 'product_level',
                    'DIVISION_CD', 'LOB_CD', 'SUB_LOB_CD', 'CATEGORY_CD',
                    'SUBCATEGORY_CD', 'FINELINE_CD', 'BRAND_NAME', 'SUB_BRAND_NAME'
                   ]

        div = (div.join(product, div['keyvalue'] == product['DIVISION_CD']).select(col_lst))

        lob = (lob.join(product, lob['keyvalue'] == product['LOB_CD']).select(col_lst))

        sbl = (sbl.join(product, sbl['keyvalue'] == product['SUB_LOB_CD']).select(col_lst))

        cat = (cat.join(product, cat['keyvalue'] == product['CATEGORY_CD']).select(col_lst))
        ##### cast(Null as string) as SUBCATEGORY_CD
        # sbc = (sbc.join(product, sbc['keyvalue'] == product['SUBCATEGORY_CD']).select(col_lst))
        ##### cast(Null as string) as FINELINE_CD
        # fl = (fl.join(product, fl['keyvalue'] == product['FINELINE_CD']).select(col_lst))
        ##### No offer for item level in fglf yet 20230306
        sku = (sku.join(product, sku['keyvalue'] == product['ITEM_BARCODE'], 'left').select(col_lst))

        bonus_reference = (div
                           .unionByName(lob)
                           .unionByName(sbl)
                           .unionByName(cat)
                           # .unionByName(sbc)
                           # .unionByName(fl)
                           .unionByName(sku)
                           .withColumn('p_banner', col('banner'))
                           )
        # bonus_reference = bonus.withColumn('p_banner', col('banner'))

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (bonus_reference
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_fglf_bonus_reference',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_fglf_bonus_reference')
        #  )

        ################################################################################################################
        # Write test table End
        ################################################################################################################
        return bonus_reference

    def fglf_store(self):
        """
        Use filter: banner_cd not in ('ATM','SPC') to exclude store number: 484/270 for ATM/SPC
        :return: a dataframe which contains the most current ctr store info
        """

        # updated the store query to manually add 831 store with banner_cd HOC
        store = (hc.sql("""
                            select distinct store_num, 
                                                       store_name, 
                                                       state_province as store_province, 
                                                       city as store_city,
                                                       store_status, 
                                                       postal_code as store_postal_code, 
                                                       FSA as store_fsa, 
                                                       banner_cd as banner,
                                                       ROW_NUMBER() OVER (PARTITION BY store_num, banner_cd ORDER BY banner_cd, store_num,store_status) as rownumber
                            from  {tbl}
                            where sbu_cd in ('FGL')
                            and banner_cd not in ('SPC', 'ATM', 'FGL', 'FLRSE', 'HX', 'SM', 'NS') 
                            and store_num not in ('604', '691', '788', '838','3117', '3157', '3158', '3159', '3605')
                            UNION ALL
                            select distinct store_num, 
                                   store_name, 
                                   state_province as store_province, 
                                   city as store_city,
                                   store_status, 
                                   postal_code as store_postal_code, 
                                   FSA as store_fsa, 
                                   banner_cd as banner,
                                   ROW_NUMBER() OVER (PARTITION BY store_num ORDER BY store_num, banner_cd DESC) as rownumber
                            from {tbl}
                            where sbu_cd in ('FGL')
                            and banner_cd not in ('SPC', 'ATM', 'FGL', 'FLRSE', 'HX', 'SM', 'NS') 
                            and store_num in ('604', '691', '788', '838','3117', '3157', '3158', '3159', '3605')
                            UNION ALL
                                select 5501 as store_num,
                                       null as store_name, 
                                       null as store_province, 
                                       null as store_city,
                                       null as store_status, 
                                       null as store_postal_code, 
                                       null as store_fsa,
                                       'BM' as banner,
                                       1 as rownumber
                            UNION ALL
                                select 998 as store_num,
                                       null as store_name, 
                                       null as store_province, 
                                       null as store_city,
                                       null as store_status, 
                                       null as store_postal_code, 
                                       null as store_fsa,
                                       'SEF' as banner,
                                       1 as rownumber
                            UNION ALL
                                    select 3394 as store_num,
                                           null as store_name, 
                                           null as store_province, 
                                           null as store_city,
                                           null as  store_status, 
                                           null as store_postal_code, 
                                           null as store_fsa, 
                                           'SEF' as banner,
                                            1 as rownumber
                """
                        .format(tbl=constants.STORE_LOOKUP))
                 .filter(col('rownumber') == lit(1)))

        return store

    def fglf_pos_detail(self):

        fglf_store = self.fglf_store()

        fglf_pos_detail = (hc.sql("""
        select 
            barcode,
            item_id,
            store_num,
            pos_transaction_id,
            register_num,
            transaction_date,
            cast(transaction_time as int) as transaction_time,
            ecomm_flag,
            ecomm_order_id,
            order_cancel_ind,
            quantity,
            price,
            sales,
            transaction_unit_price_amt,
            cost,
            lms_transaction_id,
            p_trans_monthid,
            check_flag,
            check_array,
            exchange_flag,
            exchange_sales,
            tokens,
            lms_transaction_hash_ctfs
            from {tbl}
            where transaction_date >= "{start_dt}"
            and transaction_date <= "{end_dt}" --'2018-09-15' transaction_date = '2018-12-06'
            """.format(tbl=constants.FGLF_POS_STG_HASH[env_code],
                       start_dt=self.last_batch_dt,
                       end_dt=self.new_batch_dt))
                           )

        fglf = (fglf_pos_detail
               .join(broadcast(fglf_store), 'store_num', 'left')
               .withColumn('banner1', when(fglf_store['banner'].isNotNull(), fglf_store['banner'])
                           .when((col('banner').isNull() &
                                  (fglf_pos_detail['store_num'] == lit(3396))), lit('ATFSE'))
                           .otherwise(lit(None).cast(StringType())))
               .withColumn('p_banner', col('banner1'))
               .drop('banner')
               .withColumnRenamed('banner1', 'banner')
               .select('store_num',
                       'pos_transaction_id',
                       'register_num',
                       'transaction_date',
                       'transaction_time',
                       'ecomm_flag',
                       'ecomm_order_id',
                       'barcode',
                       'item_id',
                       'quantity',
                       'price',
                       'sales',
                       'cost',
                       'transaction_unit_price_amt',
                       'lms_transaction_id',
                       'order_cancel_ind',
                       'p_banner',
                       'banner',
                       'store_name',
                       'store_province',
                       'store_city',
                       'store_status',
                       'store_postal_code',
                       'store_fsa',
                       'p_trans_monthid',
                       'check_array',
                       'exchange_flag',
                       'exchange_sales',
                       'tokens',
                       'lms_transaction_hash_ctfs'
                       )
               )

        return fglf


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
                    and banner in ('HOC', 'ATF', 'SEF', 'SRF')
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
                select lms_transaction_id, barcode
                from {FGLF_POS_STG_HASH}
                """.format(FGLF_POS_STG_HASH=constants.FGLF_POS_STG_HASH[env_code])
            )
        )
        pos_rtn_ext_txns.createOrReplaceTempView("pos_rtn_ext_txns_view")

        sku_return_df = (
            hc.sql(
                """
                select barcode, cardnumber, originating_transnumber, transnumber,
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
                                        regexp_replace(trim(sku), '^0+','') as barcode, 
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
                                     and  substr(transnumber, 1,3) in ('HOC', 'ATF', 'SEF', 'SRF') """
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
                                    cardnumber, originating_transnumber, transnumber, product_status, transdate,
                                    regexp_replace(coalesce(split(trim(sku), '_')[1], trim(sku)), '^0+', '') as barcode,
                                    ROW_NUMBER() OVER (PARTITION BY transnumber, sku, linenumber
                                                       ORDER BY transdate asc)
                                    as rownumber 
                                 from epsilon_lms_encrypted_raw.lms_transaction_detail
                                 where partition_batch_ts between {start_ts} and {end_ts}
                                 and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                 and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                 and record_type = 2
                                 --and product_status = 'A' 
                                 and transnumber = originating_transnumber
                                 and substr(transnumber, 1,3) in ('HOC', 'ATF', 'SEF', 'SRF') """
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
                  .withColumn('banner', (when(col('transnumber').substr(1, 3) == 'ATF', 'ATF')
                                         .when(col('transnumber').substr(1, 3) == 'HOC', 'HOC')
                                         .when(col('transnumber').substr(1, 3) == 'SEF', 'SEF')
                                         .when(col('transnumber').substr(1, 3) == 'SRF', 'SRF')
                                         .otherwise(lit(None))))
                  .filter(col('banner').isin(['HOC', 'ATF', 'SEF', 'SRF']))
                  .withColumn("transaction_date", first('orig_transdate').over(w))
                  .select('barcode', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber',
                          # 'qty', 'netcost',
                          'product_status', 'transaction_date')
                  .distinct()
                  )

        bonus_ref = self.lms_bonus_reference.drop('p_banner')

        col_lst = bonus_ref.columns + ['barcode', 'cardnumber', 'originating_transnumber', 'transnumber'
                                        ,'product_status', 'transaction_date']

        bonus_sku = (sku_df.join(bonus_ref,
                                 [sku_df['barcode'] == bonus_ref['ITEM_BARCODE'],
                                  sku_df['banner'] == bonus_ref['banner']])
                     .filter((sku_df['transaction_date'] >= bonus_ref['bonusstart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['bonusend']))
                     # .filter((sku_df['transaction_date'] >= bonus_ref['rulestart']))
                     # .filter((sku_df['transaction_date'] <= bonus_ref['ruleend']))
                     .drop(bonus_ref['banner'])
                     .select(col_lst)
                     .withColumn('p_banner', sku_df['banner'])
                     .withColumn("p_trans_monthid",
                                 (regexp_replace(col("transaction_date"), '\-', '').substr(1, 6)))
                     )

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (sku_df
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_fglf_sku_df',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_fglf_sku_df'
        #               )
        #  )
        #
        # (bonus_sku
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_fglf_bonus_sku',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_fglf_bonus_sku'
        #               )
        #  )

        # Checked & founded ...

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        return bonus_sku

    def lms_product_issuance(self):

        bonus_sku = self.product_bonus_code_mapping().drop('banner', 'p_banner', 'p_trans_monthid')

        w = Window.partitionBy('banner', 'originating_transnumber', 'cardnumber')  # .orderBy('pointdate')

        point_dtl = (hc.sql("""
--        select banner,
--        cardnumber,
--        originating_transnumber, 
--        bonuscode,
--        sum(earnedonvalue) as earned_on_value,
--        sum(loyaltycurrency_earned) as loyalty_currency,
--        sum(loyaltycurrency_redeemed) as loyalty_currency_redeemed,
--        collect_set(transactiontype1) as transactiontype_array,
--        collect_set(transdate) as transdate_array,
--        collect_set(pointdate)as pointdate_array
--    from  (
--        select * , 
--            case when originating_transnumber != transnumber then Null 
--                 when originating_transnumber = transnumber 
--                    and transactiontype = 'Redeem' then 'Purchase'
--                else transactiontype end as transactiontype1,
--            case when  transactiontype = 'Redeem' or pointtype = 'REDEEM' 
--                    then loyaltycurrency 
--                else 0 end as loyaltycurrency_redeemed, 
--            case when  transactiontype != 'Redeem' and pointtype != 'REDEEM'
--                    then loyaltycurrency 
--                else 0 end as loyaltycurrency_earned                        
--        from epsilon_lms_encrypted_raw.lms_point_detail 
--        where partition_batch_ts between {start_ts} and {end_ts} 
--             and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
--             and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
--             and record_type = 2
--             and banner in ('HOC', 'ATF', 'SEF', 'SRF')
--        order by banner, cardnumber, pointdate 
--        ) a
--    group by  banner,
--        cardnumber,
--        originating_transnumber, 
--        bonuscode
            select
            banner,
            cardnumber,
            originating_transnumber, 
            bonuscode,
            sum(earnedonvalue) as earned_on_value,
            sum(loyaltycurrency_earned) as loyalty_currency,
            sum(loyaltycurrency_redeemed) as loyalty_currency_redeemed,
            collect_set(transactiontype1) as transactiontype_array,
            -- collect_set(transdate) as transdate_array,
            -- collect_set(pointdate)as pointdate_array,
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
                    from (
                        select 
                            collect_set(transactiontype) over (partition by originating_transnumber)  as c1,
                            *
                        from 
                            epsilon_lms_encrypted_raw.lms_point_detail
                        where 
                        partition_batch_ts between {start_ts} and {end_ts}
                        and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                        and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                        and record_type = 2
                        and banner in ('HOC', 'ATF', 'SEF', 'SRF')
                    ) as a
                ) as b
                order by banner, cardnumber, pointdate 
            ) as c
        ) as d
        group by
            banner,
            cardnumber,
            originating_transnumber ,
            bonuscode

                        """.format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                   last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))

                     # .withColumn('transaction_date1',
                     #             coalesce(to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                     #                                   "yyyy-MM-ddHH:mm:ss"),
                     #                      to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                     #                                   "yyyy-MM-ddHH:mm:ss"))
                     #             )
                     # .withColumn('transaction_date', max('transaction_date1').over(w)) #changed from min to max to join correctly.
                     .withColumn("transactiontype", col('transactiontype_array')[0])
                     .filter(~(
                            (col("loyalty_currency") == 0) &
                            (col("loyalty_currency_redeemed") == 0) &
                            ~array_contains(col('transactiontype_array'), 'Exchange')
                            )
                            )
                     )

        col_lst = bonus_sku.columns + [
            #'originating_transnumber',
            'earnedonvalue',
            'loyaltycurrency',
            'loyaltycurrency_redeemed',
            'transaction_datetime',
            'p_trans_monthid',
            'transactiontype'
            # 'bonuscode',
            #'trans_time'
        ] #added trans_time to restore the transaction time


        lms_product_issuance = (
            point_dtl.join(bonus_sku,  # joined result set of lms_transaction_detail and bonus_reference
                           [bonus_sku['originating_transnumber'] == point_dtl['originating_transnumber'],
                            bonus_sku['bonuscode'] == point_dtl['bonuscode'],
                            bonus_sku['transaction_date'] == point_dtl['transaction_date']],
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
            .drop(bonus_sku['cardnumber'])  # duplicated line
            .withColumn('transaction_date', to_date(col('transaction_datetime')))
            # .withColumn('p_banner', point_dtl['banner'])
            .withColumn('earnedonvalue',
                        coalesce(col('earned_on_value'), lit(0)).cast(DoubleType()))
            .withColumn('loyaltycurrency',
                        coalesce(col('loyalty_currency'), lit(0)).cast(DoubleType()))
            .withColumn('loyaltycurrency_redeemed',
                        coalesce(col('loyalty_currency_redeemed'), lit(0)).cast(DoubleType()))
            .withColumn('barcode1', when(col('barcode').isNull(), lit('9999999'))
                        .otherwise(col('barcode')))
            .drop('barcode')
            .withColumnRenamed('barcode1', 'barcode')
            .withColumn("p_trans_monthid",
                        (regexp_replace(col("transaction_datetime"), '\-', '').substr(1, 6)))
            # .withColumn("trans_time", (regexp_replace(col("transaction_datetime"), ':', '').substr(12, 19))) #added to retain the transaction time
            .select(col_lst)
            )

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (lms_product_issuance
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_fglf_lms_product_issuance',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_fglf_lms_product_issuance'
        #               )
        #  )

        # Checked & founded ...

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        return lms_product_issuance


    def get_coupon(self):
        df_coupon = (hc.sql(
            """
            select 
            pos_transaction_id,
            coupon_flag as coupon_flag_stg,
            coupon_details
            from 
            {tbl}
            """.format(tbl=constants.FGLF_COUPON_DETAIL[env_code])
        )
        )
        return df_coupon

    def get_gift_redeem(self):
        df_gift_redeem = (hc.sql(
            """
            select 
            pos_transaction_id,
            gift_card_redeem_flag as gift_card_redeem_flag_stg,
            gift_card_redeem_details
            from 
            {tbl}
            """.format(tbl=constants.FGLF_GIFT_REDEEM_DETAIL[env_code])
        )
        )
        return df_gift_redeem

    def get_gift_purchase(self):
        df_gift_purchase = (hc.sql(
            """
            select 
            pos_transaction_id,
            gift_card_purchase_flag as gift_card_purchase_flag_stg,
            gift_card_purchase_details
            from 
            {tbl}
            """.format(tbl=constants.FGLF_GIFT_PURCHASE_DETAIL[env_code])
        )
        )
        return df_gift_purchase

    def get_not_earn_lms_txn(self):

        not_earn_lms_txn = (hc.sql("""
            select * 
            from {tbl}
            where txn_banner IN ('HOC', 'ATF', 'SEF', 'SRF')
        """.format(tbl=constants.NOT_EARN_LMS_TXN)
        )
        )
        return not_earn_lms_txn


    def product_issuance(self):

        lms = (
            self.lms_product_issuance()  # this is the result set of lms_point_detial, lms_transaction_detail, lms_bonus_reference
            .repartition(600,
                         ['originating_transnumber', 'barcode'])
            )

        lms.cache()
        # lms.filter(col('originating_transnumber') ==lit('ATF4796010220190416000004821')).show()
        lms.count()
        lms_product = (lms.filter(lms['barcode'] != lit('9999999'))
                       .withColumn('product_bonuscode_detail_exploded',
                                   create_map(lit('bonuscode'), col('bonuscode'),
                                              lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                              lit('earnedonvalue'), col('earnedonvalue'),
                                              lit('description'), col('description'))
                                   )
                       .select('originating_transnumber', 'cardnumber', 'barcode', 'transaction_date',
                               'transactiontype', 'product_bonuscode_detail_exploded')
                       )

        lms_other = (lms
                     .filter(lms['barcode'] == lit('9999999'))
                     .withColumn('other_bonuscode_detail_exploded',
                                 create_map(lit('bonuscode'), col('bonuscode'),
                                            lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                            lit('loyaltycurrency_redeemed'), col('loyaltycurrency_redeemed'),
                                            lit('earnedonvalue'), col('earnedonvalue'),
                                            lit('description'), lit(None).cast(StringType()))  # col('description'))
                                 )
                     .withColumn('tmp_earn_points_flag', lit('Y'))
                     .withColumn('tmp_loyalty_flag', lit('Y'))
                     .select('originating_transnumber', 'cardnumber', 'barcode', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded','tmp_earn_points_flag','tmp_loyalty_flag') #added trans_time variable
                     )

        # lms_other.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(10, False)

        w = Window.partitionBy('lms_transaction_id', 'dt', 'banner') #added partition by banner

        # fglf = (self.fglf_pos_detail()
        #         .withColumn('dt', to_date(col('transaction_date')))
        #         .withColumn('total_sales',
        #                     when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
        #                          round(sum(col('sales')).over(w), 2))
        #                     .otherwise(lit(0)))
        #         .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
        #                     .otherwise(round((col('sales') / col('total_sales')), 6))
        #                     )
        #         .drop('total_sales')
        #         )
        fglf_purchase = (self.fglf_pos_detail()
                .filter(col('exchange_flag') == False)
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

        fglf_exchange = (self.fglf_pos_detail()
                         .filter(col('exchange_flag') == True)
                         .withColumn('dt', to_date(col('transaction_date')))
                         .withColumn('total_sales',
                                     when((abs(round(sum(col('exchange_sales')).over(w), 2)) > lit(0.01)),
                                          round(sum(col('exchange_sales')).over(w), 2))
                                     .otherwise(lit(0)))
                         .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                     .otherwise(round((col('exchange_sales') / col('total_sales')), 6))
                                     )
                         .drop('total_sales')
                         )
        fglf = fglf_purchase.unionByName(fglf_exchange)

        fglf_product = self.fglf_product_dim

        col_list = ['store_num',
                    'pos_transaction_id',
                    'register_num',
                    'transaction_date',
                    'transaction_time',
                    'ecomm_flag',
                    'ecomm_order_id',
                    'barcode',
                    'quantity',
                    'price',
                    'sales',
                    'cost',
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
                    'product_number',
                    'division_cd',
                    'lob_cd',
                    'sub_lob_cd',
                    'category_cd',
                    'subcategory_cd',
                    'fineline_cd',
                    'brand_name',
                    'sub_brand_name',
                    'tokens',
                    'lms_transaction_hash_ctfs'
                    ]

        pos = (fglf
               .join(fglf_product, fglf['barcode'] == fglf_product['item_barcode'], 'left')
               .withColumn('deal_num', lit(None).cast(StringType()))
               .withColumn('deal_year', lit(None).cast(StringType()))
               .select(*col_list)
               .withColumn('dummy_barcode_num', lit('9999999'))
               # .withColumn('transaction_time', lit('0'))  # added transaction time column to join pos and lmsother
               .repartition(600, ['lms_transaction_id', 'barcode'])
               )

        pos.cache()
        pos.count()

        # pos.filter(col('lms_transaction_id') == lit('SPC4238010320190101000003129')).show(10, False)

        product_issuance = (pos.join(lms_product, # lms_product contains all product specific lm transaction detail data at bonus_code X product level
                                         [pos['lms_transaction_id'] == lms_product['originating_transnumber'],
                                          pos['barcode'] == lms_product['barcode']],
                                          #pos['transaction_date'] == lms_product['transaction_date']],
                                         'inner')
                        .drop(lms_product['transaction_date'])
                        .withColumn('product_bonuscode_detail_updated',
                            create_map(lit('bonuscode'),
                                           lms_product['product_bonuscode_detail_exploded'].getItem('bonuscode'),
                                       lit('loyaltycurrency_earned'),
                                           round(
                                                   (lms_product['product_bonuscode_detail_exploded'].getItem( 'loyaltycurrency_earned')
                                                    *
                                                   (pos['sales'] / lms_product['product_bonuscode_detail_exploded'].getItem('earnedonvalue'))
                                                ), 4),
                                       lit('description'),
                                           lms_product['product_bonuscode_detail_exploded'].getItem('description')
                                       )
                            )
                        .select(pos['lms_transaction_id'].alias('lms_transaction_id1'),
                                lms_product['cardnumber'].alias('loyalty_card_num1'),
                                pos['barcode'].alias('barcode1'),
                                ## pos['upc_no'].alias('upc_no1'),
                                pos['transaction_date'].alias('transaction_date1'),
                                col('product_bonuscode_detail_updated'))
                        .groupBy('lms_transaction_id1',
                                 'loyalty_card_num1',
                                 'barcode1',
                                 # 'upc_no1',
                                 'transaction_date1')
                        .agg(collect_list(col('product_bonuscode_detail_updated')).alias('product_bonuscode_detail'),
                             sum(col('product_bonuscode_detail_updated').getItem('loyaltycurrency_earned')).alias(
                                'product_loyaltycurrency_earned'))
                    )

        col_other = pos.columns + ['cardnumber', 'other_bonuscode_detail_updated', 'transactiontype','earn_points_flag','loyalty_flag']
        col_other1 = pos.columns + ['cardnumber', 'transactiontype','earn_points_flag','loyalty_flag']

        other_issuance = (pos.join(lms_other,
                                   [pos['lms_transaction_id'] == lms_other['originating_transnumber'],
                                    pos['dummy_barcode_num'] == lms_other['barcode']],
                                   # pos['transaction_date'] == lms_other['transaction_date']],
                                   'left')
                          # .withColumn('transaction_time',
                          #             when(lms_other['trans_time'].isNotNull(), lms_other['trans_time'])
                          #             .otherwise(lit(None).cast(StringType())))  # added trans time logic
                          .drop(lms_other['transaction_date'])
                          .withColumn('other_bonuscode_detail_updated',
                                      create_map(lit('bonuscode'),
                                                 lms_other['other_bonuscode_detail_exploded'].getItem('bonuscode'),
                                                 lit('loyaltycurrency_earned'),
                                                 round(
                                                     (lms_other['other_bonuscode_detail_exploded'].getItem(
                                                         'loyaltycurrency_earned')
                                                      # *  (pos['sales'] / lms_other['other_bonuscode_detail_exploded'].getItem('earnedonvalue'))
                                                      * pos['weight']
                                                      ),
                                                     4),
                                                 lit('loyaltycurrency_redeemed'),
                                                 round(
                                                     (lms_other['other_bonuscode_detail_exploded'].getItem(
                                                         'loyaltycurrency_redeemed')
                                                      * pos['weight']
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
                          # .withColumn('product_bonuscode_detail_updated',
                          #             create_map(lit('bonuscode'),
                          #                        lit(None).cast(StringType()),
                          #                        lit('loyaltycurrency_earned'),
                          #                        lit(None).cast(DoubleType()),
                          #                        lit('description'),
                          #                        lit(None).cast(StringType())
                          #                        )
                          #             )
                          .drop(lms_other['barcode'])
                          .select(col_other)
                          .groupBy(col_other1)
                          .agg(collect_list(col('other_bonuscode_detail_updated')).alias('other_bonuscode_detail'),
                               # collect_list(col('product_bonuscode_detail_updated')).alias('product_bonuscode_detail'),
                               sum(col('other_bonuscode_detail_updated').getItem('loyaltycurrency_earned')).alias(
                                   'other_loyaltycurrency_earned'),
                               sum(col('other_bonuscode_detail_updated').getItem('loyaltycurrency_redeemed')).alias(
                                   'loyaltycurrency_redeemed')
                               )
                          # .withColumn('product_loyaltycurrency_earned', lit(0))
                          # .withColumnRenamed('barcode', 'upc_no')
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
                         other_issuance['barcode'] == product_issuance['barcode1']
                         ## other_issuance['transaction_date'] == product_issuance['transaction_date1']
                         ],
                        'left')
                  .withColumn("digital_product_p_code", lit(None).cast(StringType()))
                  .withColumn('total_loyaltycurrency_earned',
                              coalesce(col('other_loyaltycurrency_earned'), lit(0)) + coalesce(
                                  col('product_loyaltycurrency_earned'), lit(0))
                              )
                  .withColumn('tmp', coalesce(product_issuance['loyalty_card_num1'], other_issuance['cardnumber']))
                  .withColumn('loyalty_card_num', max('tmp').over(w))
                  # .withColumn('loyalty_card_num', other_issuance['cardnumber'])
                  .withColumn("p_trans_dateid",
                              (regexp_replace(col("transaction_date"), '\-', '').substr(1, 8)))
                  .withColumn("upc_no", lit('NA'))
                  .withColumn('earn_points_flag', other_issuance['earn_points_flag'])
                  .withColumn('loyalty_flag', other_issuance['loyalty_flag'])
                  .join(df_coupon,
                        [other_issuance['pos_transaction_id'] == df_coupon['pos_transaction_id']],
                        'left')
                  .withColumn("coupon_flag", lit(None).cast(StringType()))
                  .withColumn("coupon_details", df_coupon['coupon_details'])
                  .join(df_gift_redeem,
                        [other_issuance['pos_transaction_id'] == df_gift_redeem['pos_transaction_id']],
                        'left')
                  .withColumn("gift_card_redeem_flag", lit(None).cast(StringType()))
                  .withColumn("gift_card_redeem_details", df_gift_redeem['gift_card_redeem_details'])
                  .join(df_gift_purchase,
                        [other_issuance['pos_transaction_id'] == df_gift_purchase['pos_transaction_id']],
                        'left')
                  .withColumn("gift_card_purchase_flag", lit(None).cast(StringType()))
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


if __name__ == '__main__':
    start_time = time.time()
    conf = SparkConf()
    conf.setAppName("step4_BV_other_banner_product_issuance")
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

    conf.set("spark.executor.memory", "18g")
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

    product_issuance = BuildTransactionSku(load_type, last_batch_ts).product_issuance()

    ################################################################################################################
    # Write test table Start
    ################################################################################################################
    # (product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.ay_test_product_issuance_fglf',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_product_issuance_fglf')
    #  )

    # Checked & founded ...

    ################################################################################################################
    # Write test table End
    ################################################################################################################

    dbname, tblname = constants.TRANSACTION_DETAIL[env_code].split('.')

    if load_type == 'O':
        suffix = ''
    elif load_type == 'I':
        suffix = '_backfill_other_20141028_20171130'
    elif load_type == 'D':
        suffix = '_backfill_other_20171201_20181231'

    (product_issuance
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode('append')
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     # .parquet('hdfs://prd/business-workspace/customer_analytics/database/{tblname}'
     #          .format(tblname=tblname.lower())))
     .parquet('hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/{tblname}{suf}'
              .format(tblname=tblname.lower(), suf=suffix)))

    # (product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.rv_test_product_issuance_fglf_broadcast',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/rv_test_product_issuance_fglf_broadcast')
    #  )

    sc.stop()

    print("--- %s seconds after sc.stop()---" % (time.time() - start_time))

# backfill:
# spark-submit --master yarn /home/coco.chen/pipeline/cia_transaction_detail/pyspark/step4_other_banner_product_issuance.py I dummy 20 250
# #ongoing:
# spark-submit --master yarn /home/coco.chen/pipeline/cia_transaction_detail/pyspark/step4_other_banner_product_issuance.py O 20190101000000 20 250



