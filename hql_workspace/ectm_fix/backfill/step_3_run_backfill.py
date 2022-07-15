# Before testing/backfill:
#
# beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_fgl_auditworks_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar BATCH_START_TS=20220101000000 --hivevar NEW_BATCH_TS=20220711000000
# beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_fgl_css_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='2022-03-25' --hivevar NEW_BATCH_DT='2022-07-11'
# beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_2_marks_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20220101000000 --hivevar NEW_BATCH_TS=20220711000000
#
# Testing/backfill:
# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/ectm_fix/backfill/step_3_run_backfill.py O 20220101000000 15 120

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

        # Prepare FGL product table:
        self.fgl_product_dim = self.fgl_product_dim()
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

        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################
        ################################################################################################################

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

    def marks_product_dim(self):
        """
        This is mark product table, need to replace with product table in future:
        eim_unencrypted.base_mks_product_dim
        :return:
        """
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

    def fgl_product_dim(self):
        """

        :return:
        """
        product = (hc.sql("""
            select  
                distinct
                cast(sku_src_sys_id as string) as pid, 
                regexp_replace(trim(sku_num), '^0+', '') as product_number ,
                regexp_replace(trim(division_num), '^0+', '') as DIVISION_CD,           
                regexp_replace(trim(department_num), '^0+', '') as LOB_CD,              
                regexp_replace(trim(sub_department_num), '^0+', '') as SUB_LOB_CD,      
                regexp_replace(trim(class_num), '^0+', '') as CATEGORY_CD,              
                regexp_replace(trim(sub_class_num), '^0+', '') as SUBCATEGORY_CD,       
                regexp_replace(trim(style_num), '^0+', '') as FINELINE_CD,              
                brand_nm as BRAND_NAME,

                case when cast(prim_upc_cd as string) = '' then null 
                else cast(prim_upc_cd as string) end as prd_upc,
                '' as upc_type,
                brand_type_nm as SUB_BRAND_NAME
            from 
                eim_unencrypted.base_fgl_product_dim
            where 
                record_current_ind = 1   
                and 
                cast(prim_upc_cd as string) <> ''
        """))

        ################################################################################################################
        # Removed this query for duplicates items

        # upc = (hc.sql("""
        #                 select distinct  cast(prd_upc as string) as prd_upc,
        #                                  upc_type,
        #                                  cast (prd_lvl_child as string) as pid,
        #                                  change_action_flg,
        #                                  row_number() over (partition by prd_upc, prd_lvl_child
        #                                                      order by partition_batch_ts desc) as rn
        #                 from {tbl}""".format(tbl=constants.PRDUPCEE))
        #        .filter(~(col('change_action_flg') == lit('D'))
        #                & (col('rn') == lit(1)))
        #        )

        # product = (product.join(upc, product['pid'] == upc['pid'], 'left')
        #            .select(product['pid'].alias('PRODUCT_ID'),
        #                    product['product_number'],
        #                    product['DIVISION_CD'],
        #                    product['LOB_CD'],
        #                    product['SUB_LOB_CD'],
        #                    product['CATEGORY_CD'],
        #                    product['SUBCATEGORY_CD'],
        #                    product['FINELINE_CD'],
        #                    product['BRAND_NAME'],
        #                    coalesce(product['prd_upc'], upc['prd_upc'], lit('')).alias('prd_upc'),
        #                    upc['upc_type'],
        #                    product['SUB_BRAND_NAME'])
        #            .filter(col('prd_upc') != lit(''))
        #            .distinct()
        #            )

        product = (product
                   .select(product['pid'].alias('PRODUCT_ID'),
                           product['product_number'],
                           product['DIVISION_CD'],
                           product['LOB_CD'],
                           product['SUB_LOB_CD'],
                           product['CATEGORY_CD'],
                           product['SUBCATEGORY_CD'],
                           product['FINELINE_CD'],
                           product['BRAND_NAME'],
                           product['prd_upc'],
                           product['upc_type'],
                           product['SUB_BRAND_NAME'])
                   .filter(col('prd_upc') != lit(''))
                   .distinct()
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
                        case 
                            when banner = 'MRK' then 'MRK' 
                            when banner = 'PHL' then 'FGL'   -- fake banner name for PHL to get product bonus infor
                            else 'FGL' end as b,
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
                and banner in ('SPC', 'ATM','MRK', 'PHL')
                and rulestatus = 'A'
                and bonusstatus = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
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

        fgl_product = (self.fgl_product_dim.filter(col('prd_upc') != lit(''))
                       .withColumn('b', lit('FGL'))
                       # .withColumn('b', (when(col('upc_type').substr(1, 3) == 'PHL', 'PHL')
                       #                   .otherwise(lit('FGL'))) )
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
                                sbu_cd = 'FGL' and 
                                banner_cd in ('SPC', 'ATM', 'MRK', 'PHL') 
                                )
                                or (
                                sbu_cd = 'CTR' and
                                store_num = '6997'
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

    def css_fgl_pos_detail(self, start_date):
        """
        Step 1, check if it's mix or pure css before call this function
        Step 2, define start date for css -- Need provide new date
        Step 3,
        :return:
        """

        fgl = (hc.sql(
            """
            with store as (
             select 
                        a.store_num,
                        a.store_name,
                        a.store_province,
                        a.store_city,
                        a.store_status,
                        a.store_postal_code,
                        a.store_fsa,
                        a.banner as store_banner,
                        case 
                            when b.bu_store_num is null and length(cast(a.store_num as string)) = 3 then concat('4', a.store_num)
                            when b.bu_store_num is null and length(cast(a.store_num as string)) = 4 then  a.store_num
                            else b.ctfs_store_num end 
                        as str_storid,
                        b.ctfs_store_num, 
                        b.bu_store_num
                        from (
                            select 
                            distinct 
                            store_num, store_name, state_province as store_province, city as store_city,
                            store_status, postal_code as store_postal_code, FSA as store_fsa, 
                            case 
                                when sbu_cd = 'CTR' and store_num = '6997' then 'PHL'
                                else banner_cd end as banner,
                            ROW_NUMBER() OVER (PARTITION BY store_num, banner_cd ORDER BY banner_cd, store_num,store_status) as rownumber
                            from 
                            bw_customer_analytics_preprod.prd_store_lookup
                            where   (
                                sbu_cd = 'FGL' and 
                                banner_cd in ('SPC', 'ATM', 'PHL') 
                                )
                                or (
                                sbu_cd = 'CTR' and
                                store_num = '6997'
                                )
                            )
                        as a 
                        left join 
                        ( select 
                                ctfs_store_num,  banner,
                                cast(bu_store_num as int) as bu_store_num
                                from bw_customer_analytics2.prd_ctfs_store_mapping
                                union all 
                                select 
                                    ctfs_store_num,
                                    'PHL' as banner,
                                    cast(bu_store_num as int) as bu_store_num
                                from 
                                    bw_customer_analytics2.prd_phl_ctfs_store_mapping
                        ) as b
                        on a.store_num = b.bu_store_num
                        and a.banner = b.banner
                        where a.rownumber = 1
            ),



            final as (
            select  
                    main.store_num,
                    main.transaction_id as pos_transaction_id,
                    main.register_num,
                    main.transaction_date,
                    case 
                        when main.ecomm_order_id is not null then 'Y'
                        else 'N' end 
                    as ecomm_flag,
                    main.ecomm_store_flag,
                    main.ecomm_order_id,
                    main.item_number as product_num,
                    regexp_replace(trim(main.upc_number), '^0+', '') as upc_no,
                    -- cast(cast(main.upc_number as bigint) as string) as upc_no,
                    main.quantity,
                    main.regular_unit_price + main.discount_amount as price,
                    main.sales,
                    main.actual_entry_price as transaction_unit_price_amt,

                    main.properties_data as lms_transaction_id,

                    case 
                        when store.store_banner is not null then store.store_banner
                        when store.store_banner is null and store.store_num = '494' then 'SPC'
                        when store.store_banner is null and store.store_num = '484' then 'ATM'
                        when store.store_banner is null and store.store_num = '6997' then 'PHL'
                        else 'SPC'  end
                    as BANNER,
                    store.store_name AS STORE_NAME,
                    store.store_province AS STORE_PROVINCE,
                    store.store_city AS STORE_CITY,
                    store.store_status AS STORE_STATUS,
                    store.store_postal_code AS STORE_POSTAL_CODE,
                    store.store_fsa AS STORE_FSA,

                    main.transaction_no as pos_str,
                    main.original_transaction_id,

                    main.order_timestamp,
                    main.consignment_code,
                    main.begin_timestamp,

                    main.cashier_no,
                    main.check_type as fixed_transaction_type_code,
                    main.fulfillment_system_code,
                    main.retail_txn_line_item_type_code,

                    main.cost,
                    main.card_number,
                    substring(regexp_replace(main.transaction_date, '-', ''), 1, 6) as p_trans_monthid,

                    case 
                        when store.str_storid is not null then store.str_storid
                        else store.store_num end 
                    as str_storid1, 

                    case 
                        when main.ecomm_store_flag = 'Y' then '9999'
                        else lpad(cast(main.register_num as string), 4, '0') end 
                    as str_opid,

                    regexp_replace(main.transaction_date, '-', '') as str_date,

                    case 
                        when main.ecomm_store_flag = 'Y' and main.check_type = 'SALE' then main.pos_str
                        when main.ecomm_store_flag = 'Y' and main.check_type = 'RETURN' then concat('RTN', main.pos_str)
                        else lpad(cast(main.pos_str as string), 9, '0') end 
                    as str_trans_num          
            from  
            {tbl} as main 
            left join 
            store
            on main.store_num = store.store_num
            where 
             main.transaction_date >= '{start_dt}'
            and main.transaction_date <= '{end_dt}' 
            and main.is_merchandised = 'Y'
            )


            select 
                final.store_num,
                final.pos_transaction_id,
                final.register_num,
                final.transaction_date,
                final.ecomm_flag,
                final.ecomm_order_id,
                final.product_num,
                final.upc_no,
                final.quantity,
                final.price,
                final.sales,
                final.transaction_unit_price_amt,
                case 
                    when final.fixed_transaction_type_code in ('SALE', 'EXCHANGE') then coalesce(final.lms_transaction_id, concat(final.banner, final.str_storid1, final.str_opid, final.str_date, final.str_trans_num)) 
                    when final.fixed_transaction_type_code = 'RETURN' and final.ecomm_store_flag = 'Y' then concat(final.banner, final.str_storid1, final.str_opid, final.str_date, final.str_trans_num)
                    -- when final.banner = 'PHL' then coalesce(final.lms_transaction_id, concat(final.banner, final.str_storid1, final.str_opid, final.str_date, final.str_trans_num, 'NONLOYALTY')) 
                    else coalesce(final.lms_transaction_id, concat(final.banner, final.str_storid1, final.str_opid, final.str_date, final.str_trans_num)) 
                    end as lms_transaction_id,
                final.banner as p_banner,
                final.banner,
                final.STORE_NAME,
                final.STORE_PROVINCE,
                final.STORE_CITY,
                final.STORE_STATUS,
                final.STORE_POSTAL_CODE,
                final.STORE_FSA,
                final.p_trans_monthid
                from final

            """.format(tbl=constants.CSS_V_TMP_POS_DETAIL,
                       start_dt=start_date,
                       end_dt=self.new_batch_dt)
        )
        )

        return fgl

    def fgl_pos_detail(self, end_dt):
        '''
        2022-06-14 New feature:
        ecomm order id join table: bw_customer_analytics_preprod.prd_fgl_marks_ecomm_order_mapping
        join key:
            ecomm_order_id
        fields :
            lms_transaction_id,
            orderdts,
            banner,
            p_order_date
        Available date:
            -- SPC 20201013
            -- ATM 20201013
            -- lequipeur 20221013
        Schedule (should add as dependence for CIA pipeline):
        http://p9cpwpds6e1.corp.ad.ctc:8089/tree?dag_id=prd_fgl_ecomm_order_mapping
        Refresh table:
        $ spark-submit --master yarn /home/yanwy.weiran/projects/prd_fgl_ecomm_order_mapping/pipeline.py --espdate 20201012 --job-conf conf/conf.json

        :param end_dt:
        :return:
        '''

        store = self.other_store

        fgl_store = store.filter(col('banner').isin(['SPC', 'ATM', 'PHL']))

        fgl_pos_detail = (hc.sql("""
        select pos.* ,
        ecomm.lms_transaction_id as ecom_lms_transaction_id,
        ecomm.ecomm_BANNER,
        ecomm.p_order_date,
        ecomm.orderdts
        from 
        (
        select * from {tbl} 
        where 
        day_dt >= "{start_dt}"
        and 
        day_dt <= "{end_dt}" --'2018-09-15' day_dt = '2018-12-06'
        ) as pos 
        left join  
        (
        select distinct 
        case when banner in ('lequipeur', 'marks') then 'MKS'
        when banner = 'atmo' then 'ATM'
        when banner = 'sportchek' then 'SPC'
        end AS ecomm_BANNER, 
        lms_transaction_id,
        orderdts,
        ecom_order_id,
        p_order_date,
        'Y' as ecomm_store_flag,
        '1' as line_action
        from 
        bw_customer_analytics_preprod.prd_fgl_marks_ecomm_order_mapping
        where 
        p_order_date >= regexp_replace(cast(date_sub(from_unixtime(unix_timestamp('{start_dt}','yyyy-MM-dd')), 15) as string), '-', '')
        and banner in ('atmo', 'sportchek')
        ) as ecomm
        on cast(pos.ecomm_order_id as BIGINT) = cast(ecomm.ecom_order_id as BIGINT)     
        and pos.ecomm_store_flag = ecomm. ecomm_store_flag
        and pos.line_action = ecomm.line_action

        """.format(
            tbl=constants.TMP_POS_DETAIL_FGL,
            start_dt=self.last_batch_dt,
            end_dt=end_dt))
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
                           .when((col('banner').isNull() &
                                  (col('store_num') == lit(6997))), lit('PHL'))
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
                           coalesce(
                               col('ecom_lms_transaction_id'),
                               concat('banner1', 'str_storid1', 'str_opid', 'str_date', 'str_trans_num')
                           )
                           )
               .withColumn('p_banner', col('banner1'))
               .drop('banner')
               .withColumnRenamed('banner1', 'banner')
               .drop('transaction_date')
               .withColumnRenamed('day_dt', 'transaction_date')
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
        '''
        2022-06-14 need to fix for ectm
        :return:
        '''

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
                                     where 
                                     -- partition_batch_ts between {start_ts} and {end_ts}
                                     partition_batch_ts >= {start_ts} 
                                     and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                     -- and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                     and record_type = 2
                                     --and product_status = 'A' 
                                     and transnumber = originating_transnumber
                                     and substr(transnumber, 1,3) in ('MRK','SPC','ATM', 'PHL') """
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
                                         where 
                                         --partition_batch_ts between {start_ts} and {end_ts}
                                         partition_batch_ts >= {start_ts} 
                                         and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                         -- and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                         and record_type = 2
                                         and product_status = 'I'
                                         and transnumber != originating_transnumber
                                         and  substr(transnumber, 1,3) in ('MRK','SPC','ATM', 'PHL') """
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
                                         .when(col('transnumber').substr(1, 3) == 'PHL',
                                               'PHL')  # fake banner to match PHL product by using SPC product dim
                                         .otherwise(lit(None))))
                  .filter(col('banner').isin(['MRK', 'SPC', 'ATM', 'PHL']))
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
                     .filter((sku_df['transaction_date'] <= bonus_ref['bonusend']))
                     .filter((sku_df['transaction_date'] >= bonus_ref['rulestart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['ruleend']))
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

        w = Window.partitionBy('banner', 'originating_transnumber', 'cardnumber')  # .orderBy('pointdate')

        point_dtl = (hc.sql("""
        select
            banner,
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
                        --partition_batch_ts between {start_ts} and {end_ts}
                        partition_batch_ts >= {start_ts} 
                        and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                        -- and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                        and record_type = 2
                        and banner in ('ATM','SPC','PHL','MRK')
                    ) as a
                ) as b
                order by banner, cardnumber, pointdate 
            ) as c
        ) as d
        group by
            banner,
            cardnumber,
            case 
            when transnumber like '%CNL%' then original_transaction_num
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
            banner_cd in ('SC', 'ATM', 'MKS')
            AND 
            transaction_date between {start_dt} and {end_dt}
            AND
            not (
             bonus_qualifier_cd like 'Transaction%'
            or 
            (bonus_qualifier_cd is null and bonus_cd = 'REDEEM')
            )
            """.format(tbl=constants.BASE_ECTM_ITEM_CHANGE_FCT,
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
            banner_cd in ('SC', 'ATM', 'MKS')
            AND 
            transaction_date between {start_dt} and {end_dt}
            AND 
            (bonus_qualifier_cd like 'Transaction%')
            """.format(tbl=constants.BASE_ECTM_ITEM_CHANGE_FCT,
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
            banner_cd in ('SC', 'ATM', 'MKS')
            AND 
            transaction_date between {start_dt} and {end_dt}
            AND 
            (bonus_qualifier_cd is null and bonus_cd = 'REDEEM')
            """.format(tbl=constants.BASE_ECTM_ITEM_CHANGE_FCT,
                       start_dt=self.last_batch_dt,
                       end_dt=self.new_batch_dt)
        )
        )

        return ectm_redeem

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
                     .select('ctc_join_key', 'originating_transnumber', 'cardnumber', 'upc_prd_num', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded')
                     )

        # lms_other.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(10, False)

        # w = Window.partitionBy('lms_transaction_id', 'dt')
        w = Window.partitionBy('lms_transaction_id')

        ################################################################################################################
        # New logic for auditworks + CSS start
        ################################################################################################################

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

        ################################################################################################################
        # New logic for auditworks + CSS end
        ################################################################################################################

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

        fgl_product = self.fgl_product_dim.filter(col('prd_upc') != lit(''))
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
        # Need to redesign for product divison missing issue like: SPC4280010620220613000005003
        fgl = (fgl
               .join(fgl_product, fgl['upc_no'] == fgl_product['prd_upc'], 'left')
               .withColumn('cost', lit(None).cast(DoubleType()))
               .withColumn('deal_num', lit(None).cast(StringType()))
               .withColumn('deal_year', lit(None).cast(StringType()))
               .withColumn('order_cancel_ind', lit(None).cast(StringType()))
        # TMP Fix for product number missing in CSS；2022-07
               .withColumn('product_number_new', coalesce(fgl_product['product_number'], fgl['product_num']))
               .drop(fgl_product['product_number']).withColumnRenamed('product_number_new', 'product_number')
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
        ectm_product = self.lms_ectm_product()
        ectm_other = self.lms_ectm_other()
        ectm_redeem = self.lms_ectm_redeem()

        product_issuance = (pos.join(lms_product,
                                     # lms_product contains all product specific lm transaction detail data at bonus_code X product level
                                     [pos['lms_transaction_id'] == lms_product['ctc_join_key'],
                                      pos['upc_no'] == lms_product['upc_prd_num']],
                                     'inner')
            .join(ectm_product,
                  [pos['lms_transaction_id'] == ectm_product['originating_lms_transaction_id'],
                   pos['upc_no'] == ectm_product['product_num']],
                  'left')
            .drop(lms_product['transaction_date'])
            .withColumn('product_bonuscode_detail_updated',
                        create_map(
                            lit('bonuscode'),
                            lms_product['product_bonuscode_detail_exploded'].getItem('bonuscode'),

                            lit('loyaltycurrency_earned'),
                            coalesce(
                                round(ectm_product['sku_loyalty_currency_amt'], 4),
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
                                              round(ectm_other['sku_loyalty_currency_amt'], 4),
                                              round((lms_other['other_bonuscode_detail_exploded'].getItem(
                                                  'loyaltycurrency_earned') * pos['weight']), 4)
                                          ),
                                          lit('loyaltycurrency_redeemed'),
                                          coalesce(
                                              round(ectm_redeem['sku_loyalty_currency_amt'], 4),
                                              round((lms_other['other_bonuscode_detail_exploded'].getItem(
                                                  'loyaltycurrency_redeemed') * pos['weight']), 4)
                                          ),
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

        return detail

    def test_func_css_pos(self):

        w = Window.partitionBy('lms_transaction_id', 'dt')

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
        # The boolean type filter in pyspark convert with have issue need to convert to STRING first
        # case when item.is_merchandised then 'Y' else 'N' end

        # Store number 6045 has no store information
        # PHL are labeled as CTR in
        # select * from
        # eim_unencrypted.base_organization_unit_dim
        # where record_current_ind = 1 and organization_unit_type_id = 11
        # and organization_unit_num = '6045';

        # 6997 --> PHL Ecomm

        # Fulfillment items are not aggregated

        ################################################################################################################
        # Write test table End
        ################################################################################################################

    def test_func_lms(self):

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
                     .select('ctc_join_key', 'originating_transnumber', 'cardnumber', 'upc_prd_num', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded')
                     )

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        (lms_product
         .write
         .saveAsTable('bw_customer_analytics2.ay_test_css_fgl_lms_product_v2',
                      format='orc',
                      mode='overwrite',
                      path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_css_fgl_lms_product_v2')
         )

        (lms_other
         .write
         .saveAsTable('bw_customer_analytics2.ay_test_css_fgl_lms_other_v2',
                      format='orc',
                      mode='overwrite',
                      path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_css_fgl_lms_other_v2')
         )

        # Checked & founded ...
        # PHL has no lms_product records
        # PHL only has lms_other records

        ################################################################################################################
        # Write test table End
        ################################################################################################################

    def test_func_final(self):

        final = self.trigger_func()

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        (final
         .write
         .saveAsTable('bw_customer_analytics2.ay_dev_cia_txn_dtl_ectm_v4',
                      format='orc',
                      mode='overwrite',
                      path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_dev_cia_txn_dtl_ectm_v4')
         )

        # Checked & founded ...
        #

        ################################################################################################################
        # Write test table End
        ################################################################################################################

    def test_func_ectm(self):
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
                     .select('ctc_join_key', 'originating_transnumber', 'cardnumber', 'upc_prd_num', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded')
                     )

        # lms_other.filter(col('originating_transnumber') == lit('SPC4370010120190309000005682')).show(10, False)

        # w = Window.partitionBy('lms_transaction_id', 'dt')
        w = Window.partitionBy('lms_transaction_id')

        ################################################################################################################
        # New logic for auditworks + CSS start
        ################################################################################################################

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

        ################################################################################################################
        # New logic for auditworks + CSS end
        ################################################################################################################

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

        fgl_product = self.fgl_product_dim.filter(col('prd_upc') != lit(''))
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
        ectm_product = self.lms_ectm_product()
        ectm_other = self.lms_ectm_other()
        ectm_redeem = self.lms_ectm_redeem()

        product_issuance = (pos.join(lms_product,
                                     # lms_product contains all product specific lm transaction detail data at bonus_code X product level
                                     [pos['lms_transaction_id'] == lms_product['ctc_join_key'],
                                      pos['upc_no'] == lms_product['upc_prd_num']],
                                     'inner')
            .join(ectm_product,
                  [pos['lms_transaction_id'] == ectm_product['originating_lms_transaction_id'],
                   pos['upc_no'] == ectm_product['product_num']],
                  'left')
            .drop(lms_product['transaction_date'])
            .withColumn('product_bonuscode_detail_updated',
                        create_map(
                            lit('bonuscode'),
                            lms_product['product_bonuscode_detail_exploded'].getItem('bonuscode'),

                            lit('loyaltycurrency_earned'),
                            coalesce(
                                round(ectm_product['sku_loyalty_currency_amt'], 4),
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
                                              round(ectm_other['sku_loyalty_currency_amt'], 4),
                                              round((lms_other['other_bonuscode_detail_exploded'].getItem(
                                                  'loyaltycurrency_earned') * pos['weight']), 4)
                                          ),
                                          lit('loyaltycurrency_redeemed'),
                                          coalesce(
                                              round(ectm_redeem['sku_loyalty_currency_amt'], 4),
                                              round((lms_other['other_bonuscode_detail_exploded'].getItem(
                                                  'loyaltycurrency_redeemed') * pos['weight']), 4)
                                          ),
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
        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        (product_issuance
         .write
         .saveAsTable('bw_customer_analytics2.ay_test_product_issuance_v3',
                      format='orc',
                      mode='overwrite',
                      path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_product_issuance_v3')
         )

        (other_issuance
         .write
         .saveAsTable('bw_customer_analytics2.ay_test_other_issuance_v3',
                      format='orc',
                      mode='overwrite',
                      path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_other_issuance_v3')
         )

        (detail
         .write
         .saveAsTable('bw_customer_analytics2.ay_test_detail_v3',
                      format='orc',
                      mode='overwrite',
                      path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_detail_v3')
         )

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
    conf.setAppName("step4_fgl_mks_product_issuance")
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

    # Performance test:
    product_issuance = BuildTransactionSku(load_type, last_batch_ts).test_func_final()

    """"

    product_issuance = BuildTransactionSku(load_type, last_batch_ts).trigger_func()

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

    ################################################################################################################

    sc.stop()
    
    """