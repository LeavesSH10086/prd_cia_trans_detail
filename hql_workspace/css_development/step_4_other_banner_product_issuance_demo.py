from pyspark import SparkConf, SparkContext

import sys, os

sys.path.append(os.getcwd())
# import constants
# import utils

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
        self.load_type = load_type
        if self.load_type == 'I' :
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
                                        '20181129151355'
                                        )"""

        elif self.load_type == 'D' :
            self.last_batch_ts = 20181115000000
            self.last_batch_dt = '2017-12-01'

            self.new_batch_ts =  20190430000000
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
                                        '20190403223314',
                                        '20190402202307'
                                        )"""

        else:
            self.last_batch_ts = last_batch_ts   # Start date with 14 digits YYYYMMDD000000
            self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-' + str(last_batch_ts)[6:8]  # Start date YYYY-DD-MM
            # self.new_batch_ts = str((datetime.now() - timedelta(days=30))
            #                         .strftime("%Y%m%d%H%M%S"))
            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S")) # End date: today 20220404160629
            self.new_batch_dt = datetime.now().strftime("%Y-%m-%d") # End date YYYY-DD-MM

        self.marks_product_dim = self.marks_product_dim()
        self.fgl_product_dim = self.fgl_product_dim()
        self.lms_bonus_reference = self.lms_bonus_reference()
        # self.lms_bonus_reference.cache()
        self.other_store = self.other_store()

        self.col_list = [col('banner').cast(StringType()),
                         col('store_num').cast(StringType()),
                         col('lms_transaction_id').cast(StringType()),
                         col('loyalty_card_num').cast(StringType()),
                         col('transactiontype'),
                         col('product_number').cast(StringType()),
                         col('digital_product_p_code').cast(StringType()),
                         col('upc_no'),
                         col('transaction_unit_price_amt').cast(DoubleType()),
                         col('price').cast(DoubleType()),
                         col('cost').cast(DoubleType()),
                         col('deal_num').cast(StringType()),
                         col('deal_year').cast(StringType()),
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
                         col('p_banner').cast(StringType()),
                         col('p_trans_monthid').cast(StringType()),
                         col('p_trans_dateid').cast(StringType())
                         ]

    def check_date_css(self):

        return


    def lms_bonus_reference(self):
        spc_tier_offercode = (hc.sql("""
                select distinct 'FGL' as b, trim(bonuscode) as bonuscode , 'Y' as tier_flag
                from epsilon_lms_unencrypted_raw.lms_bonus_reference
                where record_type = 2
                and banner = 'SPC'
                and regexp_replace(keycode, '[^0-9]', '') = '1'
                and rulestatus = 'A'
                and bonusstatus = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                              )

        bonus = (hc.sql("""select distinct 
                        case when banner = 'MRK' then 'MRK' else 'FGL' end as b,
                        banner,
                        bonuscode,
                        bonusstatus,
                        description,
                        shortdesc,
                        from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                        from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                        fixedpoints, --(BONUS_POINT_FIXED_VALUE_QTY)
                        pointtype,
                        maxperperiod,
                        maxpervisit, --(BONUS_POINT_CAP_PER_TRAN_QTY)
                        isbase,
                        ruledescription	,
                        from_unixtime(unix_timestamp(rulestart,"yyyy-MM-ddHH:mm:ss")) as rulestart,
                        from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) as  ruleend,
                        keycode	,
                        operator,
                        regexp_replace(trim(keyvalue), '^0+','') as keyvalue,
                        type,
                        pointcap, -- (BONUS_POINT_LIFETIME_CAP_QTY)
                        pointcapperiod, -- (BONUS_MAX_PER_TRANS_AMT)
                        variablefactor,
                        calculationtype	,
                        cast(regexp_replace(keycode, '[^0-9]', '') as bigint) as pt         
                from epsilon_lms_unencrypted_raw.lms_bonus_reference 
                where record_type = 2
                and banner in ('SPC', 'ATM','MRK')
                and rulestatus = 'A'
                and bonusstatus = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                 .withColumn('product_tier',
                             when(trim(col('keycode'))==lit('Line Item Sku'), lit(7))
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
                               'rulestart',
                               'ruleend'
                               )

        tier = (bonus.join(spc_tier_offercode, ['bonuscode', 'b'], 'left')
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

        fgl_product = (self.fgl_product_dim
                       .withColumn('b', lit('FGL'))
                       )

        marks_product = (self.marks_product_dim
                         .withColumn('b', lit('MRK'))
                         .withColumn('prd_upc', col('product_number'))
                         .withColumn('upc_type', lit('PNUM')))

        product = marks_product.unionByName(fgl_product)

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
                   "rulestart",
                   "ruleend",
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
                    'DIVISION_CD', 'LOB_CD', 'SUB_LOB_CD', 'CATEGORY_CD',
                    'SUBCATEGORY_CD', 'FINELINE_CD', 'BRAND_NAME', 'SUB_BRAND_NAME']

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


        bonus_reference = (div
                           .unionByName(lob)
                           .unionByName(sbl)
                           .unionByName(cat)
                           .unionByName(sbc)
                           .unionByName(fl)
                           .unionByName(sku)
                           .withColumn('p_banner', col('banner'))
                           )

        return bonus_reference

    def fgl_product_dim(self):

        product = (hc.sql("""
                select distinct  cast(PRODUCT_ID as string) as pid, 
                    regexp_replace(trim(PRODUCT_NUM), '^0+', '') as product_number ,
                    regexp_replace(trim(div_num), '^0+', '') as DIVISION_CD,                 -- when  keycode = 'Product Level 1'
                    regexp_replace(trim(dept_num), '^0+', '') as LOB_CD,                     -- when  keycode = 'Product Level 2'
                    regexp_replace(trim(subdept_num), '^0+', '') as SUB_LOB_CD,              -- this is specific to FGL and Marks, when  keycode = 'Product Level 3'
                    regexp_replace(trim(class_num), '^0+', '') as CATEGORY_CD,               -- when  keycode = 'Product Level 4'
                    regexp_replace(trim(subclass_num), '^0+', '') as SUBCATEGORY_CD,         -- when  keycode = 'Product Level 5'
                    regexp_replace(trim(style_num), '^0+', '') as FINELINE_CD,                -- this is the keyvalue field in bonus reference when  keycode = 'Product Level 6'
                    brand_desc as BRAND_NAME
                                                            -- sku different from PRODUCT_ID and is not in this table, but echos keycode = 'Line Item Sku'
                from {tbl}""".format(tbl=constants.FGL_PRODUCT_CURRENT_DIM)))

        upc = (hc.sql("""
                select distinct  cast(prd_upc as string) as prd_upc, 
                                 upc_type,
                                 cast (prd_lvl_child as string) as pid, 
                                 change_action_flg,
                                 row_number() over (partition by prd_upc, prd_lvl_child
                                                     order by partition_batch_ts desc) as rn 
                from {tbl}""".format(tbl=constants.PRDUPCEE))
               .filter(~(col('change_action_flg')==lit('D'))
                       & (col('rn')==lit(1)))
               )

        product = (product.join(upc, product['pid']==upc['pid'], 'outer')
                   .select(coalesce(product['pid'], upc['pid']).alias('PRODUCT_ID'),
                           product['product_number'],
                           product['DIVISION_CD'],
                           product['LOB_CD'],
                           product['SUB_LOB_CD'],
                           product['CATEGORY_CD'],
                           product['SUBCATEGORY_CD'],
                           product['FINELINE_CD'],
                           product['BRAND_NAME'],
                           upc['prd_upc'],
                           upc['upc_type'])
                   .withColumn('SUB_BRAND_NAME',
                               lit(None).cast(StringType()))
                   )

        return product

    def marks_product_dim(self):

        product = (hc.sql("""
                    select distinct cast(PRODUCT_ID as string) as PRODUCT_ID, 
                        regexp_replace(trim(PRODUCT_NUM), '^0+', '') as product_number ,
                        regexp_replace(trim(div_num), '^0+', '') as DIVISION_CD,
                        regexp_replace(trim(dept_num), '^0+', '') as LOB_CD, 
                        regexp_replace(trim(subdept_num), '^0+', '') as SUB_LOB_CD,  -- this is specific to FGL and Marks
                        regexp_replace(trim(class_num), '^0+', '') as CATEGORY_CD, 
                        regexp_replace(trim(subclass_num), '^0+', '') as SUBCATEGORY_CD, 
                        regexp_replace(trim(style_num), '^0+', '') as FINELINE_CD,
                        brand_desc as BRAND_NAME
                    from {tbl}""".format(tbl=constants.MARKS_PRODUCT_CURRENT_DIM))
                   .withColumn('SUB_BRAND_NAME',
                               lit(None).cast(StringType()))
                   )

        return product

    def other_store(self):
        """
        :return: a dataframe which contains the most current ctr store info
        """
        store = (hc.sql("""
                    select distinct store_num, store_name, state_province as store_province, city as store_city,
                            store_status, postal_code as store_postal_code, FSA as store_fsa, banner_cd as banner,
                            ROW_NUMBER() OVER (PARTITION BY store_num, banner_cd ORDER BY banner_cd, store_num,store_status)
                             as rownumber
                    from {tbl}
                    where banner_cd in ('SPC', 'ATM', 'MRK')"""
                        .format(tbl=constants.STORE_LOOKUP))
                 .filter(col('rownumber') == lit(1)))

        store_mapping = hc.sql("""select ctfs_store_num,  banner,
                                        cast(bu_store_num as int) as bu_store_num
                                        from bw_customer_analytics2.prd_ctfs_store_mapping""")

        store_lookup = (store
                        .join(store_mapping,
                              [store["store_num"] == store_mapping["bu_store_num"],
                               store["banner"] == store_mapping["banner"]],
                              "left")
                        .withColumn('str_storid',
                                    when(store_mapping['bu_store_num'].isNull(),
                                         concat(lit('4'), store["store_num"].cast(StringType())))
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

    def fgl_pos_detail(self):

        store = self.other_store

        fgl_store = store.filter(col('banner').isin(['SPC', 'ATM']))

        fgl_pos_detail = (hc.sql("""select * from {tbl}
                                        where day_dt >= "{start_dt}"
                                        and day_dt <= "{end_dt}" --'2018-09-15' day_dt = '2018-12-06'
                                        """.format(tbl=constants.TMP_POS_DETAIL_FGL,
                                                   start_dt=self.last_batch_dt,
                                                   end_dt=self.new_batch_dt))
                          .drop('quantity')
                          .withColumnRenamed('units', 'quantity'))

        fgl = (fgl_pos_detail
               .join(broadcast(fgl_store), 'store_num', 'left')
               .withColumn('str_storid1', when(col('str_storid').isNotNull(), col('str_storid'))
                           .otherwise(col('store_num').cast(StringType())))
               .withColumn('banner1', when(col('banner').isNotNull(), col('banner'))
                           .when((col('banner').isNull() &
                                  (col('store_num') == lit(494))), lit('SPC'))
                           .when((col('banner').isNull() &
                                  (col('store_num') == lit(484))), lit('ATM'))
                           .otherwise(lit('SPC')))
               .withColumn('str_opid',
                           when((fgl_pos_detail["ecomm_store_flag"].isin(['Y']) & (
                                   col('transaction_date') < to_date(lit('2018-12-22')))),
                                lit('999'))
                           .when((fgl_pos_detail["ecomm_store_flag"].isin(['Y']) & (
                                   col('transaction_date') >= to_date(lit('2018-12-22')))),
                                 lit('9999'))
                           .otherwise(lpad(col('register_num').cast(StringType()), 4, '0')))
               # .withColumn('str_trans_num',
               #             when((fgl_pos_detail["ecomm_store_flag"].isin(['Y']) & (
               #                     col('transaction_date') < to_date(lit('2018-12-22')))),
               #                  substring(col('pos_transaction_id').cast(StringType()), 2, 8))
               #             .when((fgl_pos_detail["ecomm_store_flag"].isin(['Y']) & (
               #                     col('transaction_date') >= to_date(lit('2018-12-22')))),
               #                   col('pos_transaction_id').cast(StringType()))
               #             .otherwise(lpad(col('pos_transaction_id').cast(StringType()), 9, '0')))
               .withColumn('str_trans_num',
                           when(((fgl_pos_detail["ecomm_store_flag"].isin(['Y']) & fgl_pos_detail[
                               "ecomm_return_flag"].isin(['N']))
                                 & (col('transaction_date') < to_date(lit('2018-12-22')))),
                                substring(col('pos_str').cast(StringType()), 2, 8))
                           .when(((fgl_pos_detail["ecomm_store_flag"].isin(['Y']) & fgl_pos_detail[
                               "ecomm_return_flag"].isin(['N']))
                                  & (col('transaction_date') >= to_date(lit('2018-12-22')))),
                                 col('pos_str').cast(StringType()))
                           .when((fgl_pos_detail["ecomm_store_flag"].isin(['Y']) & fgl_pos_detail[
                               "ecomm_return_flag"].isin(['Y']))
                                 ,  ## Date should be changed once production fix is intruduced
                                 # concat(lit('RTN'), substring(rpad(col('pos_str'), 9, '0'), 1, 9)))
                                 # concat(lit('RTN'), substring(rpad(col('pos_str'), 9, '0'), 1, 9)))
                                 concat(lit('RTN'), col('pos_str').cast(StringType())))
                           # .when(((fgl_store["ecomm_store_flag"].isin(['Y']) & fgl_store["ecomm_return_flag"].isin(['Y']))
                           #         & (col('transaction_date') >= to_date(lit('2019-12-22')))),
                           #                       concat(lit('RTN'), col('pos_str').cast(StringType()))
                           .otherwise(lpad(col('pos_str').cast(StringType()), 9, '0')))
               .withColumn('lms_transaction_id',
                           concat('banner1', 'str_storid1', 'str_opid', 'str_date', 'str_trans_num'))
               .withColumn('p_banner', col('banner1'))
               .drop('banner')
               .withColumnRenamed('banner1', 'banner')
               .select('store_num',
                       'pos_transaction_id',
                       'register_num',
                       'transaction_date',
                       'ecomm_flag',
                       'ecomm_order_id',
                       'product_num',
                       'upc_no',
                       'quantity',
                       'price',
                       'sales',
                       'transaction_unit_price_amt',
                       'lms_transaction_id',
                       'p_banner',
                       'banner',
                       'store_name',
                       'store_province',
                       'store_city',
                       'store_status',
                       'store_postal_code',
                       'store_fsa',
                       'p_trans_monthid'
                       )
               )

        return fgl

    def marks_pos_detail(self):

        store = self.other_store

        marks_store = store.filter(col('banner') == lit('MRK')).drop('banner')

        marks_pos_detail = (hc.sql("""select * 
                                          from bw_customer_analytics2.prd_d_tmp_pos_total_marks 
                                          where transaction_date >= "{start_dt}"
                                        and transaction_date <= "{end_dt}"
                                        """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                            .withColumn('ecomm_flag',
                                        when((col('store_num') == lit('6344'))
                                             # & (col('register_num') == lit(67)))
                                             , lit('Y'))
                                        .otherwise(lit('N')))
                            .withColumn('yyyymmdd',
                                        regexp_replace(col('transaction_date').cast(StringType()),
                                                       '-', ''))
                            .withColumn('terminal_id',
                                        when(((col('store_num') == lit('6344'))
                                              & (to_date(col('transaction_date')) < to_date(lit('2018-12-17')))
                                              )
                                             , lit('999'))
                                        .when(((col('store_num') == lit('6344'))
                                               & (to_date(col('transaction_date')) >= to_date(lit('2018-12-17')))
                                               )
                                              , lit('9999'))
                                        .otherwise(lpad(col('register_num').cast(StringType()), 4, '0')))
                            .withColumn('tran_num',
                                        when(((col('store_num') == lit('6344'))
                                              & (to_date(col('transaction_date')) < to_date(lit('2018-12-17')))
                                              ),
                                             coalesce(col('ecomm_order_id').substr(2, 8),
                                                      lpad(col('pos_transaction_id').cast(StringType()), 9, '0'))
                                             )
                                        .when(((col('store_num') == lit('6344'))
                                               & (to_date(col('transaction_date')) >= to_date(lit('2018-12-17')))
                                               ),
                                              coalesce(
                                                  # col('ecomm_order_id').substr(1, 9), # Update id for 10 digits
                                                  col('ecomm_order_id').cast(StringType()),
                                                  lpad(col('pos_transaction_id').cast(StringType()), 9, '0'))
                                              )
                                        .otherwise(lpad(col('pos_transaction_id').cast(StringType()), 9, '0')))
                            .withColumn('lms_transaction_id',
                                        concat('banner', 'store_num', 'terminal_id', 'yyyymmdd',
                                               'tran_num'))
                            .withColumn('p_trans_monthid',
                                        regexp_replace(col("transaction_date"), '-', '').substr(1, 6))
                            )

        marks = (marks_pos_detail
            .join(broadcast(marks_store), 'store_num', 'left')
            .select(
            'banner',
            'p_banner',
            'product_id',
            'store_num',
            'pos_transaction_id',
            'register_num',
            'transaction_date',
            'ecomm_flag',
            'ecomm_order_id',
            'order_cancel_ind',
            'quantity',
            'price',
            'sales',
            'transaction_unit_price_amt',
            'lms_transaction_id',
            'store_name',
            'store_province',
            'store_city',
            'store_status',
            'store_postal_code',
            'store_fsa',
            'p_trans_monthid'
        )
        )

        return marks

    def product_bonus_code_mapping(self):

        w = Window.partitionBy('transnumber', 'cardnumber').orderBy('orig_transdate')

        sku_purchase_df = (hc.sql("""
                                     select * , 
                                        from_unixtime(unix_timestamp(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                                                               'yyyy-MM-ddHH:mm:ss'))
                                            as trans_date, 
                                        regexp_replace(trim(sku), '^0+','') as sku_trim, 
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
                                     and substr(transnumber, 1,3) in ('MRK','SPC','ATM') """
                                  # 20171207000000 and 20180623999999
                                  .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                          last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                           .filter(col('rownumber') == lit(1))
                           .filter(col('product_status') == lit('A'))
                           # this has to be done after the row_number operation
                           )

        sku_return_df = (hc.sql(""" select * ,
                                        from_unixtime(unix_timestamp(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                                                               'yyyy-MM-ddHH:mm:ss'))
                                             as trans_date, 
                                         regexp_replace(trim(sku), '^0+','') as sku_trim, 
                                         ROW_NUMBER() OVER (PARTITION BY originating_transnumber, sku, linenumber
                                             ORDER BY transdate desc)
                                            as rownumber 
                                         from epsilon_lms_encrypted_raw.lms_transaction_detail
                                         where partition_batch_ts between {start_ts} and {end_ts}
                                         and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                         and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                         and record_type = 2
                                         and product_status = 'I'
                                         and transnumber != originating_transnumber
                                         and  substr(transnumber, 1,3) in ('MRK','SPC','ATM') """
                                # 20171207000000 and 20180623999999
                                .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                        last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                         .filter(col('rownumber') == lit(1)))

        sku_df = (sku_purchase_df.unionByName(sku_return_df)
                  .withColumn('orig_transdate',
                              to_timestamp(split(col("trans_date"), '\.').getItem(0),
                                           "yyyy-MM-ddHH:mm:ss"))
                  .withColumn('banner', (when(col('transnumber').substr(1, 1) == 'M', 'MRK')
                                         .when(col('transnumber').substr(1, 3) == 'SPC', 'SPC')
                                         .when(col('transnumber').substr(1, 3) == 'ATM', 'ATM')
                                         .otherwise(lit(None))))
                  .filter(col('banner').isin(['MRK', 'SPC', 'ATM']))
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

        bonus_ref = self.lms_bonus_reference.drop('p_banner')

        col_lst = bonus_ref.columns + ['sku_trim', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber'
                                       # ,'quantity', 'net_cost'
            , 'product_status', 'transaction_date']

        bonus_sku = (sku_df.join(bonus_ref,
                                 [sku_df['sku_trim'] == bonus_ref['prd_upc'],
                                  sku_df['banner'] == bonus_ref['banner']])
                     .filter((sku_df['transaction_date'] >= bonus_ref['bonusstart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['bonusend']))
                     .filter((sku_df['transaction_date'] >= bonus_ref['rulestart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['ruleend']))
                     .drop(bonus_ref['banner'])
                     # .withColumn('net_cost', when(sku_df['netcost'].cast(DoubleType()) >= lit(0),
                     #                              sku_df['netcost'].cast(DoubleType())).otherwise(lit(None)))
                     .select(col_lst)
                     .withColumn('p_banner', sku_df['banner'])
                     .withColumn("p_trans_monthid",
                                 (regexp_replace(col("transaction_date"), '\-', '').substr(1, 6)))
                     )

        return bonus_sku

    def lms_product_issuance(self):

        bonus_sku = self.product_bonus_code_mapping().drop('banner', 'p_banner', 'p_trans_monthid')

        w = Window.partitionBy('banner', 'originating_transnumber', 'cardnumber')  # .orderBy('pointdate')

        if self.load_type in ('I', 'D'):
            # we want to read specific batches for backfills
            point_dtl = (hc.sql("""select banner,
                                                cardnumber,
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
                                            from  (
                                                select * , 
                                                    case when transnumber like '%CNL%' then from_unixtime(unix_timestamp(substr(original_transaction_num, 12, 8) ,'yyyyMMdd'), 'yyyy-MM-dd')  
                                                     when originating_transnumber like '%CNL%' then from_unixtime(unix_timestamp(substr(transnumber, 12, 8) ,'yyyyMMdd'), 'yyyy-MM-dd') 
                                                     when trim(transdate) = '' or isnull(transdate)
                                                        then coalesce( from_unixtime(unix_timestamp(
                                                                            substr(regexp_replace(pointdate, ' ',''), 1, 18),
                                                                            'yyyy-MM-ddHH:mm:ss'))
                                                                  ,from_unixtime(unix_timestamp('2099-12-3123:59:59', 'yyyy-MM-ddHH:mm:ss')))
                                                     else from_unixtime(unix_timestamp(
                                                                            coalesce(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                                                                     substr(regexp_replace(pointdate, ' ',''), 1, 18)),
                                                                            'yyyy-MM-ddHH:mm:ss'))
                                                     end as trans_date,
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
                                                where partition_batch_ts in {bts}
                                                     and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                                                     and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                                                     and record_type = 2
                                                     and banner in ('ATM','MRK','SPC')
                                                order by banner, cardnumber, pointdate 
                                                ) a
                                            group by  banner,
                                                cardnumber,
                                                case when transnumber like '%CNL%' then original_transaction_num
                                                     when originating_transnumber like '%CNL%' then transnumber
                                                     else originating_transnumber 
                                                    end, 
                                                bonuscode
                                            """.format(bts=self.point_bf_batch_ts,
                                                       last_batch_dt=self.last_batch_dt,
                                                       new_batch_dt=self.new_batch_dt))
                         # .withColumn('pointdate', to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                         #                                   "yyyy-MM-ddHH:mm:ss"))
                         # .withColumn('transaction_date1',
                         #             coalesce(to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                         #                                   "yyyy-MM-ddHH:mm:ss"),
                         #                      to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                         #                                   "yyyy-MM-ddHH:mm:ss")))
                         # .withColumn('transaction_date', min('transaction_date1').over(w))
                         .withColumn("transactiontype", col('transactiontype_array')[0])
                         )

        else:
            point_dtl = (hc.sql("""select banner,
                                    cardnumber,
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
                                from  (
                                    select * , 
                                        case when transnumber like '%CNL%' then from_unixtime(unix_timestamp(substr(original_transaction_num, 12, 8) ,'yyyyMMdd'), 'yyyy-MM-dd')  
                                             when originating_transnumber like '%CNL%' then from_unixtime(unix_timestamp(substr(transnumber, 12, 8) ,'yyyyMMdd'), 'yyyy-MM-dd') 
                                             when trim(transdate) = '' or isnull(transdate)
                                                then coalesce( from_unixtime(unix_timestamp(
                                                                    substr(regexp_replace(pointdate, ' ',''), 1, 18),
                                                                    'yyyy-MM-ddHH:mm:ss'))
                                                          ,from_unixtime(unix_timestamp('2099-12-3123:59:59', 'yyyy-MM-ddHH:mm:ss')))
                                             else from_unixtime(unix_timestamp(
                                                                    coalesce(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                                                             substr(regexp_replace(pointdate, ' ',''), 1, 18)),
                                                                    'yyyy-MM-ddHH:mm:ss'))
                                             end as trans_date,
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
                                         and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                                         and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                                         and record_type = 2
                                         and banner in ('ATM','MRK','SPC')
                                    order by banner, cardnumber, pointdate 
                                    ) a
                                group by  banner,
                                    cardnumber,
                                    case when transnumber like '%CNL%' then original_transaction_num
                                                     when originating_transnumber like '%CNL%' then transnumber
                                                     else originating_transnumber 
                                                    end, 
                                    bonuscode
                                """.format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                           last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                         # .withColumn('pointdate', to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                         #                                   "yyyy-MM-ddHH:mm:ss"))
                         .withColumn("transactiontype", col('transactiontype_array')[0])
                         )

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

    def product_issuance(self):

        lms = (
            self.lms_product_issuance()  # this is the result set of lms_point_detial, lms_transaction_detail, lms_bonus_reference
            # .withColumn('slen', str_length(col('originating_transnumber') - lit(2)))
            .withColumn('ecomm_opid',
                        when(substring(col('originating_transnumber'), 8, 4) == lit('9999'), lit('9999')).otherwise(
                            '999'))
            .withColumn('ctc_join_key',
                        when(((col('originating_transnumber').like("%RTN%"))
                              & (str_length(regexp_extract(col('originating_transnumber'), '(\w+\d+RTN)(\d+)',
                                                           2)) == lit(11))
                              ),
                             concat(substring(col('originating_transnumber'), 1, 7),
                                    col('ecomm_opid'),
                                    regexp_replace(substring(col('transaction_date'), 1, 10), '-', ''),
                                    lit('RTN'),
                                    regexp_extract(col('originating_transnumber'),
                                                   '(\w+\d+RTN\d)(\d\d\d\d\d\d\d\d)(\d\d)', 2)
                                    )
                             )
                        .when(((col('originating_transnumber').like("%RTN%"))
                               & (str_length(
                                    regexp_extract(col('originating_transnumber'), '(\w+\d+RTN)(\d+)',
                                                   2)) == lit(10))
                               ),
                              concat(
                                  substring(col('originating_transnumber'), 1, 7),
                                  col('ecomm_opid'),
                                  regexp_replace(substring(col('transaction_date'), 1, 10), '-', ''),
                                  lit('RTN'),
                                  regexp_extract(col('originating_transnumber'),
                                                 '(\w+\d+RTN)(\d\d\d\d\d\d\d\d\d)(\d\d)', 2)
                              )
                              )
                        .when((substring(col('originating_transnumber'), 1, 7).isin('MRK6344', 'SPC4494', 'ATM4484'))
                              &
                              (str_length(col('originating_transnumber')) == lit(26))
                              ,
                              concat(
                                  substring(col('originating_transnumber'), 1, 7),
                                  col('ecomm_opid'),
                                  regexp_replace(substring(col('transaction_date'), 1, 10), '-', ''),
                                  substring(col('originating_transnumber'), 19, 8)
                              )
                              )
                        # .when((substring(col('originating_transnumber'), 1, 7).isin('MRK6344', 'SPC4494', 'ATM4484'))
                        #       &
                        #       (str_length(col('originating_transnumber')) > lit(26))
                        #       ,
                        #       concat(
                        #           substring(col('originating_transnumber'), 1, 7),
                        #           col('ecomm_opid'),
                        #           regexp_replace(substring(col('transaction_date'), 1, 10), '-', ''),
                        #           substring(col('originating_transnumber'), 20, 9)
                        #       )
                        #       )
                        .when(((substring(col('originating_transnumber'), 1, 7).isin('MRK6344', 'SPC4494',
                                                                                     'ATM4484'))
                               &
                               (str_length(col('originating_transnumber')) > lit(26))
                               &
                               (str_length(col('originating_transnumber')) <= lit(28)))
                              ,
                              concat(
                                  substring(col('originating_transnumber'), 1, 7),
                                  col('ecomm_opid'),
                                  regexp_replace(substring(col('transaction_date'), 1, 10), '-', ''),
                                  substring(col('originating_transnumber'), 20, 9)
                              )
                              )
                        .when(((substring(col('originating_transnumber'), 1, 7).isin('MRK6344', 'SPC4494',
                                                                                     'ATM4484'))
                               &
                               (str_length(col('originating_transnumber')) > lit(28)))
                              ,
                              concat(
                                  substring(col('originating_transnumber'), 1, 7),
                                  col('ecomm_opid'),
                                  regexp_replace(substring(col('transaction_date'), 1, 10), '-', ''),
                                  substring(col('originating_transnumber'), 20, 10)
                              )
                              )
                        .otherwise(col('originating_transnumber'))
                        )
            .repartition(600,
                         ["banner", 'originating_transnumber', 'upc_prd_num'])
            )

        lms.cache()
        # lms.count()

        lms.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(5, False)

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
                     .select('ctc_join_key', 'originating_transnumber', 'cardnumber', 'upc_prd_num', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded')
                     )

        # lms_other.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(10, False)

        w = Window.partitionBy('lms_transaction_id', 'dt')

        fgl = (self.fgl_pos_detail()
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

        marks = (self.marks_pos_detail()
                 .withColumn('dt', to_date(col('transaction_date')))
                 .withColumn('total_sales',
                             when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
                                  round(sum(col('sales')).over(w), 2))
                             .otherwise(lit(0)))
                 .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                             .otherwise(round((col('sales') / col('total_sales')), 6))
                             )
                 .drop('total_sales')
                 )  # could've been done in  marks_pos_detail()

        fgl_product = self.fgl_product_dim
        marks_product = self.marks_product_dim

        col_list = ['store_num',
                    'pos_transaction_id',
                    'register_num',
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
                    'sub_lob_cd',
                    'category_cd',
                    'subcategory_cd',
                    'fineline_cd',
                    'brand_name',
                    'sub_brand_name']

        fgl = (fgl
               .join(fgl_product, fgl['upc_no'] == fgl_product['prd_upc'], 'left')
               .withColumn('cost', lit(None).cast(DoubleType()))
               .withColumn('deal_num', lit(None).cast(StringType()))
               .withColumn('deal_year', lit(None).cast(StringType()))
               .withColumn('order_cancel_ind', lit(None).cast(StringType()))
               .select(*col_list)
               )

        marks = (marks
                 .join(marks_product, marks['product_id'] == marks_product['product_id'], 'left')
                 .drop(marks_product['product_id'])
                 .drop(marks['product_id'])
                 .withColumn('cost', lit(None).cast(DoubleType()))
                 .withColumn('deal_num', lit(None).cast(StringType()))
                 .withColumn('deal_year', lit(None).cast(StringType()))
                 .withColumn('upc_no', marks_product['product_number'])
                 .select(*col_list)
                 )

        pos = (fgl.unionByName(marks)
               .withColumn('dummy_upc_prd_num', lit('9999999'))
               .repartition(600, ['p_banner', 'lms_transaction_id', 'upc_no', 'p_trans_monthid'])
               )

        pos.cache()
        pos.count()

        # pos.filter(col('lms_transaction_id') == lit('SPC4238010320190101000003129')).show(10, False)

        product_issuance = (pos.join(lms_product,
                                     # lms_product contains all product specific lm transaction detail data at bonus_code X product level
                                     [pos['lms_transaction_id'] == lms_product['ctc_join_key'],
                                      pos['upc_no'] == lms_product['upc_prd_num']],
                                     # pos['transaction_date'] == lms_product['transaction_date']],
                                     'inner')
                            .drop(lms_product['transaction_date'])
                            .withColumn('product_bonuscode_detail_updated',
                                        create_map(lit('bonuscode'),
                                                   lms_product['product_bonuscode_detail_exploded'].getItem(
                                                       'bonuscode'),
                                                   lit('loyaltycurrency_earned'),
                                                   round(
                                                       (lms_product['product_bonuscode_detail_exploded'].getItem(
                                                           'loyaltycurrency_earned')
                                                        *
                                                        (pos['sales'] / lms_product[
                                                            'product_bonuscode_detail_exploded'].getItem(
                                                            'earnedonvalue'))
                                                        ), 4),
                                                   lit('description'),
                                                   lms_product['product_bonuscode_detail_exploded'].getItem(
                                                       'description')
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

        col_other = pos.columns + ['cardnumber', 'other_bonuscode_detail_updated', 'transactiontype']
        col_other1 = pos.columns + ['cardnumber', 'transactiontype']

        other_issuance = (pos.join(lms_other,
                                   [pos['lms_transaction_id'] == lms_other['ctc_join_key'],
                                    pos['dummy_upc_prd_num'] == lms_other['upc_prd_num']],
                                   # pos['transaction_date'] == lms_other['transaction_date']],
                                   'left')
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
                  .select(*self.col_list
                          )
                  )
        # detail.filter(col('lms_transaction_id') == lit('SPC4238010320190101000003129')).show(10, False)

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

        product_issuance = BuildTransactionSku(load_type, last_batch_ts).product_issuance()

        dbname, tblname = constants.TRANSACTION_DETAIL.split('.')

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
         # .parquet('hdfs://prd/business-workspace/customer_analytics/database/{tblname}'
         #          .format(tblname=tblname.lower())))
         .parquet('hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/{tblname}{suf}'
                  .format(tblname=tblname.lower(), suf=suffix)))

        print('IT GETS HERE')

        hc.sql('''MSCK REPAIR TABLE {tbl}{suffix}'''.format(tbl=constants.TRANSACTION_DETAIL, suffix=suffix))

        print("--- %s seconds before sc.stop()---" % (time.time() - start_time))

        sc.stop()

        print("--- %s seconds after sc.stop()---" % (time.time() - start_time))
