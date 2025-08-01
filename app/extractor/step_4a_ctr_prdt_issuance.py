"""
spark-submit --master yarn /home/ye.lu/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20231205000000 50 350 qat
"""

import sys
from pyspark import SparkConf, SparkContext
import sys, os

sys.path.append(os.getcwd())
from pyspark.sql import HiveContext, SparkSession
from pyspark.sql.functions import *
from datetime import datetime, timedelta
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, DoubleType, ArrayType, StringType, DateType, LongType, MapType
import time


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

        self.last_batch_ts = last_batch_ts
        self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-' + str(last_batch_ts)[6:8]
        # self.new_batch_ts = str((datetime.now() - timedelta(days=30))
        #                         .strftime("%Y%m%d%H%M%S"))
        self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
        self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

        self.party_city_store = self.party_city_store()
        self.ctr_product_dim = self.ctr_product_dim()
        self.bonus_reference = self.lms_bonus_reference()
        self.other_bonus_refer = self.other_bonus_reference()
        self.lms_product_issuance = self.lms_product_issuance()
        self.ctr_pos_detail = self.ctr_pos_detail()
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
                         col('national_deal_num').cast(StringType()),
                         col('national_deal_year').cast(StringType()),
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
                         col('gift_card_redeem_flag').cast(StringType()),
                         col('gift_card_redeem_details'),
                         col('gift_card_purchase_flag').cast(StringType()),
                         col('gift_card_purchase_details'),
                         col('coupon_flag').cast(StringType()),
                         col('coupon_details'),
                         col('p_banner').cast(StringType()),
                         col('p_trans_monthid').cast(StringType()),
                         col('p_trans_dateid').cast(StringType()),
                         col('costar_invoice_num').cast(ArrayType(StringType())),
                         col('tokens').cast(ArrayType(StringType())),
                         col('lms_transaction_hash_ctfs').cast(ArrayType(StringType())),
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


    def ctr_product_dim(self):
        """
        ##### [20220915 Brand Offers]##################################################
        :return: ctr_product_current_dim which contains product hierarchy in data frame
        """
        # added new logic for product to add ctr sales adjusted product numbers
        product = (hc.sql("""
                       select distinct cast(product_num as bigint) as product_number,
                       digital_product_p_cd as digital_product_p_code,
                       merch_division_cd as DIVISION_CD,
                       merch_lob_cd as LOB_CD,
                       'N/A' as SUB_LOB_CD,
                       merch_bus_cat_cd as CATEGORY_CD,
                       merch_subcat_cd as SUBCATEGORY_CD,
                       merch_hierarchy_fineline_cd as FINELINE_CD,
                       brand_nm as BRAND_NAME,
                       sub_brand_nm as SUB_BRAND_NAME,
                       upper(substr(regexp_replace(brand_nm, ' ', ''), 1, 20)) as BRAND_NAME_CLEAN
                       from eim_unencrypted.base_ctr_product_current_dim
                       where merch_division_cd in ('AU','FX','GS', 'HA','NM','SP','PA')
                       and product_num_source_cd in ('IMS','MDM')

                       union all
                       select cast('8980000' as bigint) as product_number ,
                       NULL as digital_product_p_code,
                       NULL as DIVISION_CD,
                       NULL as LOB_CD,
                       'N/A' as SUB_LOB_CD,
                       NULL as CATEGORY_CD,
                       NULL as SUBCATEGORY_CD,
                       NULL as FINELINE_CD,
                       'Adjusted purchase item' as BRAND_NAME,
                       NULL as SUB_BRAND_NAME,
                       NULL as BRAND_NAME_CLEAN 

                       union all
                       select cast('8980001' as bigint) as product_number ,
                       NULL as digital_product_p_code,
                       NULL as DIVISION_CD,
                       NULL as LOB_CD,
                       'N/A' as SUB_LOB_CD,
                       NULL as CATEGORY_CD,
                       NULL as SUBCATEGORY_CD,
                       NULL as FINELINE_CD,
                       'Adjusted return item' as BRAND_NAME,
                       NULL as SUB_BRAND_NAME,
                       NULL as BRAND_NAME_CLEAN
                       """))

        return product

    def ctr_store(self):
        """
        :return: a dataframe which contains the most current ctr store info
        """
        store_lookup = (hc.sql("""
                select distinct store_num as storenum, store_name, state_province as store_province, city as store_city,
                        store_status, postal_code as store_postal_code, FSA as store_fsa,
                        ROW_NUMBER() OVER (PARTITION BY store_num ORDER BY store_num, store_status desc)
                         as rownumber
                from {tbl}
                where sbu_cd  IN ('PTY', 'CTR')"""
                               .format(tbl=constants.STORE_LOOKUP))
                        .filter(col('rownumber') == lit(1)))
        # Adding more PTY store info into store mapping table
        return store_lookup

    def party_city_store(self):
        df = hc.sql("""
                          select distinct store_num from bw_customer_analytics_preprod.prd_store_lookup
                          where banner_cd = 'PTY'
                          order by store_num
                          """)

        party_city_store_number_list = df.select("store_num").collect()
        party_city_store_number_array = tuple([int(i.store_num) for i in party_city_store_number_list])
        return party_city_store_number_array

    def ctr_pos_detail(self):
        """

        :return: a dataframe which is unique at a transaction X  product level; contains all POS store / sales attributes
        """

        start_ts = self.last_batch_ts
        end_ts = self.new_batch_ts

        ctr_pos_detail = (
            hc.sql(""" 
            select 
            case when cast(trim(store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
            lms_id,
            pos_transaction_id,
            loyalty_card_num,
            upc,
            store_num,
            cast(trim(store_num) as int) as store_num_joinkey, --added to use correct join keys with store lookup table
            cashier_num,
            cashier_register_seq_num,
            transdate_str,
            op_num_len,
            operatorid,
            product_number,
            transaction_unit_price_amt,
            price,
            cost,
            deal_num,
            deal_year,
            national_deal_num,
            national_deal_year,
            ecomm_order_id,
            order_cancel_ind,
            costar_invoice_num,
            ecomm_flag,
            quantity,
            sales,
            check_flag,
            transaction_date,
            transaction_time,
            check_array,
            exchange_flag,
            exchange_sales,
            tokens,
            lms_transaction_hash_ctfs
            from {CTR_POS_STG_HASH}
                -- bw_customer_analytics2.prd_ctr_pos_detail
                """.format(list=self.party_city_store, CTR_POS_STG_HASH=constants.CTR_POS_STG_HASH[env_code]))
                .withColumn('lms_transaction_id',
                            when((col('lms_id').isNull()),
                                 concat(
                                     lpad(col('store_num'), 5, '0'),  # 5
                                     substring(regexp_replace(col('transaction_date'), '-', ''), 3, 8),  # 6
                                     col('op_num_len'),  # 1
                                     col('operatorid'),  # 10
                                     substring(col('cashier_num'), 1, 2),  # 2
                                     col('cashier_register_seq_num'),  # 4
                                     lit('CTRPOS')
                                 )  # just for distinguishing non loyalty transactions
                                 )
                            .otherwise(col('lms_id')))
                .withColumn('transaction_date', to_date(to_timestamp(col("transdate_str"), "yyyyMMdd")))
                .filter(col('transaction_date') >= to_date(lit(self.last_batch_dt)))
                .filter(col('transaction_date') <= to_date(lit(self.new_batch_dt)))
                # .withColumn('p_banner', lit('CTR'))
                .withColumn('p_banner', col('banner'))
                .withColumn('p_trans_monthid', col("transdate_str").substr(1, 6))
                .drop('transdate_str'))

        return ctr_pos_detail

    def lms_bonus_reference(self):
        """

                :return: returns a dataframe which is at a bonuscode X sku level
                         additional note: epsilon_lms_unencrypted_raw.lms_bonus_reference contains both product related offers and "other" non-product specific offers. Example
                            1) product offers: buy any product from Living get 25 times ECTM  (Living is a tier 1, division offer)
                            2) non_product offers: spend $50 get $10 off
                         for a lower tier product offer such as category offer (tier 3), 4 lines will be found in epsilon_lms_unencrypted_raw.lms_bonus_reference with the same offer codes, here's a breakdown:
                            1) a header record
                            2) a record with keycode = 1 <- division
                            3) a record with keycode = 2 <- LOB
                            4) a record with keycode = 3 <- category <- we only want to read in the lowest hierarchy level record
                         Therefore, the challenge in this step is to get the LOWEST tier for product offer then join to the relevant SKUs in product_dim
                         To minimize the data volume of the output dataaset, we can first read on bonus offers which are still 'Active' in market
                         Bonus_code as of up till now, are all unique (not reused)
                """

        ctr_tier_offercode = (hc.sql("""
                        select distinct trim(regexp_replace(bonuscode,'"','')) as bonuscode , 'Y' as tier_flag
                        from epsilon_lms_unencrypted_raw.lms_bonus_reference
                        where record_type = 2
                        and regexp_replace(banner,'"','') IN ('CTR', 'PTY')
                        and regexp_replace(regexp_replace(keycode,'"',''), '[^0-9]', '') = '1'
                        -- and rulestatus = 'A'
                        and regexp_replace(bonusstatus,'"','') = 'A'
                        and to_date(substr(bonusend, 1, 10)) >= CAST(date_sub(to_date(from_unixtime(unix_timestamp("{start_dt}", 'yyyy-MM-dd'))), 30) as date) -- to increase the date range for ecomm fulfillment  
                        and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                        """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                              )
        ##### [20220915 Brand Offers]##################################################
        ctr_brand_offercode = (hc.sql("""
                                select distinct trim(regexp_replace(bonuscode,'"','')) as bonuscode , 'Y' as brand_flag
                                from epsilon_lms_unencrypted_raw.lms_bonus_reference
                                where record_type = 2
                                and regexp_replace(banner,'"','') IN ('CTR', 'PTY')
                                and regexp_replace(keycode,'"','') = 'BRAND'
                                -- and rulestatus = 'A'
                                and regexp_replace(bonusstatus,'"','')  = 'A'
                                and to_date(substr(bonusend, 1, 10)) >= CAST(date_sub(to_date(from_unixtime(unix_timestamp("{start_dt}", 'yyyy-MM-dd'))), 30) as date) -- to increase the date range for ecomm fulfillment  
                                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                               )

        ctr_bonus = (hc.sql("""select distinct 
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
                                regexp_replace(keyvalue,'"','') as keyvalue,
                                regexp_replace(type,'"','') as type,
                                regexp_replace(pointcap,'"','') as pointcap, -- (BONUS_POINT_LIFETIME_CAP_QTY)
                                regexp_replace(pointcapperiod,'"','') as pointcapperiod, -- (BONUS_MAX_PER_TRANS_AMT)
                                regexp_replace(variablefactor,'"','') as variablefactor	,
                                regexp_replace(calculationtype,'"','') as calculationtype	,
                                cast(regexp_replace(regexp_replace(keycode,'"',''), '[^0-9]', '') as bigint) as product_tier,
                                ROW_NUMBER() OVER (PARTITION BY 
                                                        regexp_replace(bonuscode,'"',''), 
                                                        regexp_replace(banner,'"',''), 
                                                        regexp_replace(keycode,'"',''), 
                                                        regexp_replace(keyvalue,'"','') ORDER BY batch_ts desc) as rownumber 
                        from epsilon_lms_unencrypted_raw.lms_bonus_reference
                        where record_type = 2
                        -- and banner = 'CTR'
                        and regexp_replace(banner,'"','') IN ('CTR', 'PTY')
                        -- and rulestatus = 'A'
                        and regexp_replace(bonusstatus,'"','') = 'A'
                        and to_date(substr(bonusend, 1, 10)) >= CAST(date_sub(to_date(from_unixtime(unix_timestamp("{start_dt}", 'yyyy-MM-dd'))), 30) as date) -- to increase the date range for ecomm fulfillment  
                        and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                        """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt)
                            )
                     .filter(col('rownumber') == lit(1))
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

        ctr_tier = (ctr_bonus.join(ctr_tier_offercode, 'bonuscode')
                    .withColumn('product_level',
                                when(ctr_bonus['product_tier'] == 1, lit('DIVISION'))
                                .when(ctr_bonus['product_tier'] == 2, lit('LOB'))
                                .when(ctr_bonus['product_tier'] == 3, lit('CATEGORY'))
                                .when(ctr_bonus['product_tier'] == 4, lit('SUBCATEGORY'))
                                .when(ctr_bonus['product_tier'] == 5, lit('FINELINE'))
                                .otherwise(lit(None)))
                    .withColumn('max_tier', max('product_tier').over(w))
                    .filter(col('product_tier') == col('max_tier'))
                    )
        ##### [20220915 Brand Offers]##################################################
        ctr_brand = (ctr_bonus.join(ctr_brand_offercode, 'bonuscode', 'inner')
                     .withColumn('product_level', lit('BRAND'))
                     )

        product = self.ctr_product_dim

        div = ctr_tier.filter(col('product_level') == lit('DIVISION'))
        lob = ctr_tier.filter(col('product_level') == lit('LOB'))
        cat = ctr_tier.filter(col('product_level') == lit('CATEGORY'))
        sbc = ctr_tier.filter(col('product_level') == lit('SUBCATEGORY'))
        fl = ctr_tier.filter(col('product_level') == lit('FINELINE'))
        sku = (ctr_bonus.filter(col('keycode') == lit('Line Item Sku'))
               .withColumn('keyvalue_int', col('keyvalue').cast(IntegerType()))
               .withColumn('product_level', lit('SKU'))
               )

        col_lst = ctr_bonus.columns + ['product_number', 'product_level',
                                       'DIVISION_CD', 'LOB_CD', 'CATEGORY_CD',
                                       'SUBCATEGORY_CD', 'FINELINE_CD',
                                       'BRAND_NAME', 'SUB_BRAND_NAME']

        div = div.join(product, div['keyvalue'] == product['DIVISION_CD']).select(col_lst)  # product X bonus_code level
        lob = lob.join(product, lob['keyvalue'] == product['LOB_CD']).select(col_lst)  # product X bonus_code level
        cat = cat.join(product, cat['keyvalue'] == product['CATEGORY_CD']).select(col_lst)  # product X bonus_code level
        sbc = sbc.join(product, sbc['keyvalue'] == product['SUBCATEGORY_CD']).select(
            col_lst)  # product X bonus_code level
        fl = fl.join(product, fl['keyvalue'] == product['FINELINE_CD']).select(col_lst)  # product X bonus_code level
        sku = sku.join(product, sku['keyvalue_int'] == product['product_number']).select(
            col_lst)  # product X bonus_code level
        brnd = ctr_brand.join(product, ctr_brand['keyvalue'] == product['BRAND_NAME_CLEAN']).select(
            col_lst)  # product X bonus_code level
        ##### [20220915 Brand Offers]##################################################
        bonus_reference = (div
                           .unionByName(lob)
                           .unionByName(cat)
                           .unionByName(sbc)
                           .unionByName(fl)
                           .unionByName(sku)
                           .unionByName(brnd)
                           .withColumn('p_banner', col('banner'))
                           )  # product X bonus_code level
        ##### [20220915 Brand Offers]##################################################

        return bonus_reference

    def other_bonus_reference(self):
        ctr_other_bonus = (hc.sql(
            """
            select distinct  
            'CTR_PTY' as banner_join,
            regexp_replace(bonuscode,'"','') as bonuscode,
            regexp_replace(description,'"','') as other_description
            from epsilon_lms_unencrypted_raw.lms_bonus_reference
            where record_type = 2
            and regexp_replace(banner,'"','') IN ('CTR', 'PTY')
            -- and rulestatus = 'A'
            and regexp_replace(bonusstatus,'"','') = 'A'
            and trim(regexp_replace(bonuscode,'"','')) NOT LIKE 'B%'
            and trim(regexp_replace(bonuscode,'"','')) NOT LIKE 'R%'
            """

        ))

        return ctr_other_bonus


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
                    select cardnumber, originating_transnumber, transnumber, 'I' as product_status, transdate,
                        ROW_NUMBER() OVER(PARTITION BY cardnumber, originating_transnumber, transnumber
                                                ORDER BY transdate desc) as rn
                    from epsilon_lms_encrypted_raw.lms_transaction_summary
                    where partition_batch_ts between {start_ts} and {end_ts}
                    and transactiontype in ('Return', 'Exchange')
                    and banner in ('CTR', 'PTY')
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
                select lms_id, loyalty_card_num, upc, product_number, transaction_unit_price_amt
                from {CTR_POS_STG_HASH}
                """.format(CTR_POS_STG_HASH=constants.CTR_POS_STG_HASH[env_code])
            )
        )
        pos_rtn_ext_txns.createOrReplaceTempView("pos_rtn_ext_txns_view")

        sku_return_df = (
            hc.sql(
                """
                select product_number as sku_int, cardnumber, originating_transnumber, transnumber,
                       product_status, transdate, transaction_unit_price_amt as netcost, 1 as rownumber
                from find_rtn_ext_txns_view smy
                left join pos_rtn_ext_txns_view pos
                on smy.transnumber = pos.lms_id
                and smy.cardnumber = pos.loyalty_card_num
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
                                                    cardnumber, originating_transnumber, transnumber, product_status,
                                                    transdate, netcost,
                                                    cast(sku as bigint) as sku_int,
                                                    -- case when quantity < 0 then 0 else quantity end as qty,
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
                                                 and substr(transnumber, 1,2) = '00' """
                                       .format(start_ts=gc_start_ts, end_ts=gc_end_ts,
                                               last_batch_dt=gc_start_dt, new_batch_dt=gc_end_dt))
                                .filter(col('rownumber') == lit(1))
                                )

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
        """
        This steps pulls all eligible loyalty transactions from epsilon_lms_encrypted_raw.lms_transaction_detail and joins with the output from the previous step: lms_bonus_reference()
        :return: a dataframe at transaction X product X bonus_code level
        """

        # transnumber, banner,netcost, quantity, cardnumber, originating_transnumber, product_status, transaction_date

        w = Window.partitionBy('transnumber', 'cardnumber').orderBy('orig_transdate')

        sku_purchase_df = (hc.sql("""
                         select 
                            cardnumber, originating_transnumber, transnumber, product_status,
                            transdate, netcost,
                            cast(coalesce(split(sku, '_')[1], sku) as bigint) as sku_int,
                            -- case when quantity is Null then -1 else quantity end as qty,
                            ROW_NUMBER() OVER (PARTITION BY transnumber, sku, linenumber
                             ORDER BY transdate asc) as rownumber 
                         from epsilon_lms_encrypted_raw.lms_transaction_detail -- only bonus-eligible products comes up in this table
                         where partition_batch_ts between {start_ts} and {end_ts}
                         and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}" -- eg. 20180915000000
                         and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}" -- eg. 20190915000000
                         and record_type = 2
                         -- and product_status = 'A' 
                         and transnumber = originating_transnumber
                         and substr(transnumber, 1,2) = '00' """
                                  .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                          last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                           .filter(col('rownumber') == lit(1))
                           )

        sku_return_df = self.get_sku_return_df()

        sku_df = (sku_purchase_df.unionByName(sku_return_df)
                  .withColumn('orig_transdate',
                              to_timestamp(split(col("transdate"), '\.').getItem(0),
                                           "yyyy-MM-ddHH:mm:ss"))
                  .filter(col('transnumber').substr(1, 2) == '00')
                  .filter(col('netcost') > lit(0))
                  .withColumn("transaction_date", max('orig_transdate').over(w))
                  .withColumn('banner_j', lit('CTR_PTY'))  # Removed for PTY
                  .select('sku_int', 'cardnumber', 'originating_transnumber', 'transnumber',
                          'product_status', 'transaction_date', 'banner_j')
                  .distinct()
                  # .select('sku_int','cardnumber', 'originating_transnumber', 'transnumber', 'qty', 'netcost',
                  #                      'product_status', 'transaction_date','banner')
                  # .groupBy('sku_int', 'cardnumber', 'originating_transnumber', 'transnumber',
                  #                      'product_status', 'transaction_date','banner')
                  # .agg(sum(col('qty')).alias('quantity'),
                  #      (sum(col('qty')*col('netcost'))/sum(col('qty'))).alias('nc')
                  #      )
                  # .drop('netcost')
                  # .withColumnRenamed('nc','netcost')
                  )

        bonus_ref = (self.bonus_reference
                     .drop('p_banner')
                     .withColumn('banner_join', when(col('banner') == 'CTR', 'CTR_PTY')
                                 .when(col('banner') == 'PTY', 'CTR_PTY').otherwise(col('banner')))

                     )

        col_lst = bonus_ref.columns + ['sku_int', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber',
                                       # 'net_cost', 'quantity',
                                       'product_status',
                                       # 'transaction_date',
                                       'transaction_date']

        bonus_sku = (sku_df.join(bonus_ref,  # join lms_transaction_detail with bonus_refrence
                                 [sku_df['sku_int'] == bonus_ref['product_number'],
                                  sku_df['banner_j'] == bonus_ref['banner_join']  # Removed for PTY
                                  ],
                                 'left')
                     .filter((sku_df['transaction_date'] >= bonus_ref['bonusstart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['new_bonusend']))
                     # .filter((sku_df['transaction_date'] >= bonus_ref['rulestart']))
                     # .filter((sku_df['transaction_date'] <= bonus_ref['new_ruleend']))
                     # .drop(bonus_ref['banner']) # Removed for PTY
                     # .withColumn('net_cost', when(sku_df['netcost'].cast(DoubleType()) >= lit(0),
                     #                              sku_df['netcost'].cast(DoubleType())).otherwise(lit(None))) # type casting in spark, you don't need to care about it
                     .select(col_lst)
                     .withColumn('p_banner', bonus_ref['banner'])
                     .withColumn('banner', bonus_ref['banner'])
                     .drop(bonus_ref['banner'])
                     .drop(bonus_ref['banner_join'])
                     .drop(sku_df['banner_j'])
                     .drop(col('banner_join'))
                     .drop(col('banner_j'))
                     .withColumn("p_trans_monthid",
                                 (regexp_replace(col("transaction_date"), '\-', '').substr(1, 6)))
                     )

        return bonus_sku

    def lms_product_issuance(self):  # :to all loyalty transactions
        """
        the point of this step is to read in point_issuance at a transaction X bonus_code level from epsilon_lms_encrypted_raw.lms_point_detail,
        and join it with the output from a previous step product_bonus_code_mapping

        :return: a dataframe at a bonus_code X product X transction level for all CTR loyalty transactions
        """

        bonus_sku = self.product_bonus_code_mapping().drop('banner', 'p_banner',
                                                           'p_trans_monthid')  # this contains product * bonus code level

        # bonus_sku.cache()
        # print('bonus_sku:', bonus_sku.count())
        # bonus_sku.filter(col('originating_transnumber')==lit('0025717110422600000000010021')).show(10, False)
<<<<<<< HEAD
        w = Window.partitionBy('originating_transnumber', 'cardnumber')  # .orderBy('pointdate')


        point_dtl = (hc.sql("""select cardnumber,
                                        originating_transnumber1 as originating_transnumber,  
                                        bonuscode,
                                        sum(earnedonvalue) as earned_on_value,
                                        sum(loyaltycurrency_earned) as loyalty_currency,
                                        sum(loyaltycurrency_redeemed) as loyalty_currency_redeemed,
                                        collect_set(transactiontype1) as transactiontype_array,
                                        collect_set(transdate) as transdate_array,
                                        collect_set(pointdate)as pointdate_array
                                    from (
                                     select 
                                     *,
                                     first_value(transactiontype0)  over (partition by originating_transnumber1 order by pointdate desc)  as transactiontype1
                                     from 
                                     (
                                        select * , 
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
                                            case when transnumber like '%_RT' then regexp_replace(transnumber, '_RT', '') 
                                            else transnumber end as transnumber1,
                                            case when originating_transnumber like '%_RT' then regexp_replace(originating_transnumber, '_RT', '') 
                                            else originating_transnumber end as originating_transnumber1,
                                            *

                                            from(

                                            select 
                                                collect_set(transactiontype) over (partition by originating_transnumber)  as c1,
                                                *
                                            from 
                                                epsilon_lms_encrypted_raw.lms_point_detail 
                                        where partition_batch_ts between {start_ts} and {end_ts}
                                         -- and partition_batch_ts > 20180915000000
                                         and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                                         and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                                            and record_type = 2
                                            and banner in ('CTR', 'PTY') ) as a
                                            ) as b
                                        order by banner, cardnumber, pointdate 
                                        ) as c
                                        ) as d

                                    group by  cardnumber,
                                        originating_transnumber1, 
                                        bonuscode
                        """
                            # .format(start_ts=20181001000000, end_ts=20181010000000,
                            #               last_batch_dt='2018-10-01', new_batch_dt='2018-10-10'))
                            .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                    last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
=======
        w = Window.partitionBy('originating_transnumber')  # .orderBy('pointdate')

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
                    collect_set(transactiontype) over (partition by originating_transnumber) as c1,
                    ROW_NUMBER() OVER (PARTITION BY originating_transnumber ORDER BY original_transaction_num DESC) AS rn
                from 
                    epsilon_lms_encrypted_raw.lms_point_detail
                where 
                    partition_batch_ts between {start_ts} and {end_ts}
                    and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                    and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                    and record_type = 2
                    and banner in ('CTR', 'PTY')
                """.format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                           last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt)
            )
        )
        raw_point_dtl.cache()
        print("raw_point_dtl: ", raw_point_dtl.take(1))  # triggering the cache

        raw_point_dtl.createOrReplaceTempView("raw_point_dtl") # To be utilized in point_dtl query

        point_dtl = (hc.sql("""select   originating_transnumber, 
                                                bonuscode,
                                                sum(earnedonvalue) as earned_on_value,
                                                sum(loyaltycurrency_earned) as loyalty_currency,
                                                sum(loyaltycurrency_redeemed) as loyalty_currency_redeemed,
                                                collect_set(transactiontype1) as transactiontype_array,
                                                collect_set(transdate) as transdate_array,
                                                collect_set(pointdate)as pointdate_array
                                            from (
                                             select 
                                             *,
                                             first_value(transactiontype0)  over (partition by originating_transnumber order by pointdate desc)  as transactiontype1
                                             from 
                                             (
                                                select * , 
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

                                            group by  originating_transnumber, bonuscode
                                """)
>>>>>>> a1488785a6b3a2a1d815e4a45940a43ad7f0ce3b
                     .withColumn('pointdate', to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                                                           "yyyy-MM-ddHH:mm:ss"))
                     .withColumn('transaction_date1',
                                 coalesce(to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                                                       "yyyy-MM-ddHH:mm:ss"),
                                          to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                                                       "yyyy-MM-ddHH:mm:ss"))
                                 # to_timestamp(lit("2029-12-3123:59:59"), "yyyy-MM-ddHH:mm:ss"))
                                 )
                     .withColumn('transaction_date', max('transaction_date1').over(w))
                     .withColumn("transactiontype", col('transactiontype_array')[0])
                     .filter(~((col("loyalty_currency") == 0) & (col("loyalty_currency_redeemed") == 0) &
                               ~array_contains(col('transactiontype_array'), 'Exchange')))
                     )  # this is at transaction X bonus code level

        point_dtl_col_lst = ['originating_transnumber',
                             'bonuscode',
                             'earned_on_value',
                             'loyalty_currency',
                             'loyalty_currency_redeemed',
                             'transactiontype_array',
                             'transdate_array',
                             'pointdate_array',
                             'pointdate',
                             'transaction_date1',
                             'transaction_date',
                             'transactiontype',
                             'cardnumber']

        # Fix columns for correct join
        raw_point_dtl = (raw_point_dtl
                         .withColumn('originating_transnumber1', col('originating_transnumber'))
                         .drop(raw_point_dtl['originating_transnumber'])
                         .drop(raw_point_dtl['pointdate'])
                         .drop(raw_point_dtl['bonuscode'])
                         .drop(raw_point_dtl['transactiontype'])
                         )

        point_dtl = point_dtl.join(
            raw_point_dtl,
            on=point_dtl['originating_transnumber'] == raw_point_dtl['originating_transnumber1']
        ).filter(raw_point_dtl['rn'] == 1).select(*point_dtl_col_lst)


        col_lst = bonus_sku.columns + [
            #'originating_transnumber',
                                       'earnedonvalue',
                                       'loyaltycurrency',
                                       'loyaltycurrency_redeemed',
                                       'transaction_datetime',
                                       'p_trans_monthid',
                                       'transactiontype']


        lms_product_issuance = (point_dtl  # this is at originating_transnumber X bosnus_code level
                                .join(bonus_sku,  # this is at originating_transnumber X product X bosnus_code level
                                      [bonus_sku['originating_transnumber'] == point_dtl['originating_transnumber'],
                                       bonus_sku['bonuscode'] == point_dtl['bonuscode'],
                                       substring(bonus_sku['transaction_date'], 1, 10) == substring(point_dtl['transaction_date'], 1, 10)],
                                      'left')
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
                                .withColumnRenamed('product_number', 'p')
                                .withColumn('product_number', when(col('p').isNull(), lit(9999999))
                                            .otherwise(col('p')))
                                .withColumn("p_trans_monthid",
                                            (regexp_replace(col("transaction_datetime"), '\-', '').substr(1, 6)))
                                .select(col_lst)
                                )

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
            """.format(tbl=constants.CTR_COUPON_DETAIL[env_code])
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
            """.format(tbl=constants.CTR_GIFT_REDEEM_DETAIL[env_code])
        )
        )
        return df_gift_redeem


    def get_gift_purchase(self):
        df_gift_purchase = (hc.sql(
            """
            select 
            pos_transaction_id,
            gift_card_purchase_details
            from 
            {tbl}
            """.format(tbl=constants.CTR_GIFT_PURCHASE_DETAIL[env_code])
        )
        )
        return df_gift_purchase

    def get_not_earn_lms_txn(self):

        not_earn_lms_txn = (hc.sql("""
            select * 
            from {tbl}
            where txn_banner IN ('CTR', 'PTY')
        """.format(tbl=constants.NOT_EARN_LMS_TXN)
        )
        )
        return not_earn_lms_txn

    def ctr_product_issuance(self):
        """
        The point of this step is to join the output from ctr_pos_detail with output of lms_product_issuance
        :return: a final dataframe which is at a product X transaction X bonus_code level
        """

        # and transnumber = '0000118100132000000000010031'

        store = self.ctr_store()
        store.cache()
        print('store:', store.count())

        lms = (self.lms_product_issuance
               .repartition(600, ['originating_transnumber', 'product_number', 'transaction_date'])
               )

        lms.cache()
        print('lms:', lms.count())


        other_bonus_ref = (self.other_bonus_refer)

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

        # to get non-product specific (a.k.a mass offers) bonus and aggregate issuance at product level
        lms_other = (lms.filter(lms['product_number'] == lit(9999999))
                     .join(other_bonus_ref,
                           [
                               lms['bonuscode'] == other_bonus_ref['bonuscode']
                           ], 'left')
                     .withColumn('new_description', coalesce(lms['description'], other_bonus_ref['other_description']))
                     .withColumn('tmp_earn_points_flag', lit('Y'))
                     .withColumn('tmp_loyalty_flag', lit('Y'))
                     .drop(lms['description'])
                     .drop(other_bonus_ref['other_description'])
                     .drop(other_bonus_ref['bonuscode'])
                     ## .withColumnRenamed('new_description', 'description')
                     .withColumn('other_bonuscode_detail_exploded',
                                 create_map(lit('bonuscode'), col('bonuscode'),
                                            lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                            lit('loyaltycurrency_redeemed'), col('loyaltycurrency_redeemed'),
                                            lit('earnedonvalue'), col('earnedonvalue'),
                                            lit('description'),
                                            col('new_description')))  # this creates an array of map type
                     .select('originating_transnumber', 'cardnumber', 'product_number', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded', 'tmp_earn_points_flag', 'tmp_loyalty_flag')
                     )

        product = self.ctr_product_dim
        product.cache()
        print('product:', product.count())

        w = Window.partitionBy('lms_transaction_id', 'transaction_date')

        ctr_purchase = (self.ctr_pos_detail
                        .filter(col('exchange_flag') == False)
                        .withColumn('total_sales',
                                    when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
                                         round(sum(col('sales')).over(w), 2))
                                    .otherwise(lit(0)))
                        .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                    .otherwise(round((col('sales') / col('total_sales')), 6))
                                    )
                        .drop('total_sales')
                        )

        ctr_exchange = (self.ctr_pos_detail
                        .filter(col('exchange_flag') == True)
                        .withColumn('total_sales',
                                    when((abs(round(sum(col('exchange_sales')).over(w), 2)) > lit(0.01)),
                                         round(sum(col('exchange_sales')).over(w), 2))
                                    .otherwise(lit(0)))
                        .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                    .otherwise(round((col('exchange_sales') / col('total_sales')), 6))
                                    )
                        .drop('total_sales')
                        )

        ctr = ctr_purchase.unionByName(ctr_exchange)

        ctr_cols = ctr.columns + ['store_name', 'store_province', 'store_city',
                                  'store_status', 'store_postal_code', 'store_fsa']

        ctr_detail = (ctr.join(broadcast(store), ctr['store_num_joinkey'] == store['storenum'], 'left')  # changed store_num joinkey
                      .select(ctr_cols)
                      .withColumn('dummy_product_number', lit(9999999))
                      .repartition(1200, ['lms_transaction_id', 'product_number',
                                          'transaction_date']))  # ctr pos detail joined with store dim

        ctr_cols = ctr_detail.columns + ['DIVISION_CD', 'LOB_CD', 'SUB_LOB_CD', 'CATEGORY_CD', 'SUBCATEGORY_CD',
                                         'FINELINE_CD', 'BRAND_NAME', 'SUB_BRAND_NAME', 'digital_product_p_code']

        # add product hierarchy fields
        # ctr_detail is the dataframe that contains 100% of CTR POS transaction detail records
        # product is the product_dim
        #### ctr = (ctr_detail.join(broadcast(product), ctr_detail['product_number'] == product['product_number'], 'left')
        ctr = (ctr_detail.join(product, ctr_detail['product_number'] == product['product_number'], 'left')
               .drop(product['product_number'])
               .select(ctr_cols)
               )  # ctr pos detail joined with store dim joined with product dim

        ctr.cache()
        # print('ctr:', ctr.count())  # 1,449,390,778

        ctr_product_issuance = (ctr.join(lms_product,
                                         [ctr['lms_transaction_id'] == lms_product['originating_transnumber'],
                                          ctr['product_number'] == lms_product['product_number'],
                                          ctr['transaction_date'] == lms_product['transaction_date']],
                                         ### Fix duplicate cards
                                         'inner')
            .drop(lms_product['product_number'])
            .drop(lms_product['transaction_date'])
            .withColumn('product_bonuscode_detail_updated',
                        create_map(lit('bonuscode'),
                                   lms_product['product_bonuscode_detail_exploded'].getItem(
                                       'bonuscode'),
                                   lit('loyaltycurrency_earned'),
                                   # point issuance of the product for the bonus_code
                                   round(
                                       (lms_product['product_bonuscode_detail_exploded'].getItem(
                                           'loyaltycurrency_earned')
                                        *
                                        (ctr['sales'] / lms_product[
                                            'product_bonuscode_detail_exploded'].getItem(
                                            'earnedonvalue'))
                                        # earnedonvalue is the total sales amount in the basket that's contributing the issuance of the bonus code (source : lms_point_detail)
                                        ), 4).cast(StringType()),
                                   lit('description'),
                                   lms_product['product_bonuscode_detail_exploded'].getItem(
                                       'description')
                                   )
                        )
            .select(ctr['lms_transaction_id'].alias('lms_transaction_id1'),
                    ctr['product_number'].alias('product_number1'),
                    ctr['transaction_date'].alias('transaction_date1'),
                    lms_product['cardnumber'].alias('cardnumber1'), # using CTR POS as source for card number
                    col('product_bonuscode_detail_updated'))
            .groupBy('lms_transaction_id1',
                     'product_number1',
                     'transaction_date1',
                     'cardnumber1'
                     )
            .agg(
            collect_list(col('product_bonuscode_detail_updated')).alias('product_bonuscode_detail'),
            sum(col('product_bonuscode_detail_updated').getItem('loyaltycurrency_earned')).alias(
                'product_loyaltycurrency_earned')
        )
        )

        # ctr_product_issuance.cache()
        # print('ctr_product_issuance:', ctr_product_issuance.count())
        # ctr_product_issuance.filter(col('lms_transaction_id1') == lit('0025717110422600000000010021')).show(20, False)

        col_other = ctr.columns + ['cardnumber', 'other_bonuscode_detail_updated', 'transactiontype','earn_points_flag','loyalty_flag']
        col_other1 = ctr.columns + ['cardnumber','transactiontype','earn_points_flag','loyalty_flag']

        ctr_other_issuance = (ctr.join(lms_other,
                                       [ctr['lms_transaction_id'] == lms_other['originating_transnumber'],
                                        ctr['dummy_product_number'] == lms_other['product_number'],
                                        ctr['transaction_date'] == lms_other['transaction_date']],  ### Fix duplicate cards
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
                                                          # * (ctr['sales'] / lms_other['other_bonuscode_detail_exploded'].getItem('earnedonvalue'))
                                                          * ctr['weight']
                                                          ), 4).cast(StringType()),
                                                     lit('loyaltycurrency_redeemed'),
                                                     round(
                                                         (lms_other['other_bonuscode_detail_exploded'].getItem(
                                                             'loyaltycurrency_redeemed')
                                                          * ctr['weight']
                                                          ), 4).cast(StringType()),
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

        not_earn_lms_txn = self.get_not_earn_lms_txn()

        # ctr_other_issuance.cache()
        # ctr_other_issuance.filter(col('lms_transaction_id') == lit('0025717110422600000000010021')).show(20, False)
        # print('ctr_other_issuance:', ctr_other_issuance.count())

        # lms.unpersist()
        # ctr.unpersist()

        w = Window.partitionBy('lms_transaction_id', 'transaction_date')

        df_coupon = self.get_coupon()
        df_gift_redeem = self.get_gift_redeem()
        df_gift_purchase = self.get_gift_purchase()
        lms_account_dim = self.get_lms_account_dim()

        ctr_issuance = (ctr_other_issuance
                        .join(ctr_product_issuance,
                              [ctr_other_issuance['lms_transaction_id'] == ctr_product_issuance['lms_transaction_id1'],
                               ctr_other_issuance['product_number'] == ctr_product_issuance['product_number1'],
                               ctr_other_issuance['transaction_date'] == ctr_product_issuance['transaction_date1']],
                              'left')
                        .withColumn('total_loyaltycurrency_earned',
                                    coalesce(col('other_loyaltycurrency_earned'), lit(0)) + coalesce(
                                        col('product_loyaltycurrency_earned'), lit(0))
                                    )
                        .withColumn("p_trans_dateid",
                                    (regexp_replace(col("transaction_date"), '\-', '').substr(1, 8)))
                        .filter(col('transaction_date') >= to_date(lit(self.last_batch_dt)))
                        .withColumn('tmp',
                                    coalesce(ctr_product_issuance['cardnumber1'], ctr_other_issuance['cardnumber']))
                        .withColumn('loyalty_card_num', max('tmp').over(w))
                        .withColumn('earn_points_flag',ctr_other_issuance['earn_points_flag'])
                        .withColumn('loyalty_flag',ctr_other_issuance['loyalty_flag'])
                        .join(df_coupon,
                              [ctr_other_issuance['pos_transaction_id'] == df_coupon['pos_transaction_id']],
                              'left')
                        .withColumn("coupon_flag", lit(None).cast(StringType()))
                        .withColumn("coupon_details", df_coupon['coupon_details'])
                        .join(df_gift_redeem,
                              [ctr_other_issuance['pos_transaction_id'] == df_gift_redeem['pos_transaction_id']],
                              'left')
                        .withColumn("gift_card_redeem_flag",
                                    when(df_gift_redeem['gift_card_redeem_flag_stg'] == lit('Y'), lit('Y'))
                                    .otherwise(lit('N'))
                                    )
                        .withColumn("gift_card_redeem_details", df_gift_redeem['gift_card_redeem_details'])
                        .join(df_gift_purchase,
                              [ctr_other_issuance['pos_transaction_id'] == df_gift_purchase['pos_transaction_id']],
                              'left')
                        .withColumn("gift_card_purchase_flag",
                                    when(df_gift_purchase['pos_transaction_id'].isNotNull(), lit('Y'))
                                    .otherwise(lit('N'))
                                    )
                        .join(lms_account_dim,
                              [col('loyalty_card_num') == lms_account_dim['cardnumber']],
                              'left')
                        .select(*self.col_list
                                )
                        )

        # adding info for loyalty txn that dont earn to ctr_other_issuance -- change Jan 2025

        # seperating the df based on current loyalty flag
        ctr_issuance_loyalty = ctr_issuance.filter(col('loyalty_flag') == lit('Y'))
        ctr_issuance_non_loyalty = ctr_issuance.filter(col('loyalty_flag') == lit('N'))

        # retrieve loyalty info for not_earn_lms_txn in main df

        ctr_issuance_non_loyalty = (ctr_issuance_non_loyalty.join(broadcast(not_earn_lms_txn),ctr_issuance_non_loyalty['lms_transaction_id'] == not_earn_lms_txn['lms_id'],'left')
                               .withColumn('loyalty_flag',
                                           when((not_earn_lms_txn['lms_id'].isNotNull()), lit('Y'))
                                           .otherwise(ctr_issuance_non_loyalty['loyalty_flag'])) ##updating the loyalty flag if needed
                               .withColumn('loyalty_card_num', coalesce(ctr_issuance_non_loyalty['loyalty_card_num'], not_earn_lms_txn['cardnumber']))
                               .withColumn('epcl_profileid', coalesce(ctr_issuance_non_loyalty['epcl_profileid'], not_earn_lms_txn['epcl_profile_id']))
                               .withColumn('enrollment_status', coalesce(ctr_issuance_non_loyalty['enrollment_status'],not_earn_lms_txn['epcl_enrollment_status']))
                               .withColumn('epcl_cardstatus', coalesce(ctr_issuance_non_loyalty['epcl_cardstatus'],not_earn_lms_txn['epcl_card_status']))
                               .withColumn('suspendedflag', coalesce(ctr_issuance_non_loyalty['suspendedflag'],not_earn_lms_txn['suspended_flag']))
                               .withColumn('transactiontype', coalesce(ctr_issuance_non_loyalty['transactiontype'], not_earn_lms_txn['transaction_type']))
                               .withColumn('banner', coalesce(ctr_issuance_non_loyalty['banner'], not_earn_lms_txn['txn_banner']))
                               .select(*self.col_list)
        )

        ctr_issuance_final = ctr_issuance_loyalty.union(ctr_issuance_non_loyalty)

        return ctr_issuance_final


if __name__ == '__main__':
    start_time = time.time()
    conf = SparkConf()
    conf.setAppName("step3_ctr_product_issuance")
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
    # conf.set("spark.dynamicAllocation.enabled", False)

    conf.set("spark.executor.memory", "100g")
    # conf.set("spark.executor.instances", 20)
    conf.set("spark.driver.memory", "150g")
    conf.set("spark.executor.cores", 4)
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

    ctr_product_issuance = BuildTransactionSku(load_type, last_batch_ts).ctr_product_issuance()

    dbname, tblname = constants.TRANSACTION_DETAIL[env_code].lower().split('.')
    print('+++++ For ENV: {ENV} +++++'.format(ENV=env_code))
    print('+++++ Database & Table: {dbname}, {tblname}+++++'.format(dbname=dbname, tblname=tblname))

    suffix = ''
    mode = 'append'

    tbl_path = '/business_workspace/encrypted/customer_analytics_preprod/database/{tbl}{suf}'.format(tbl=tblname,
                                                                                                     suf=suffix)
    print('+++++ HDFS Path: {tbl_path}+++++'.format(tbl_path=tbl_path))

    ################################################################################################################
    # Write test table Start
    ################################################################################################################
    # # for test pty:
    # (ctr_product_issuance
    #  .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
    #  .write.mode('overwrite')
    #  .partitionBy('AmericanKobe08@
    #  ', 'p_trans_monthid', 'p_trans_dateid')
    #  .option("maxRecordsPerFile", 1000000)
    #  .saveAsTable('bw_customer_analytics_preprod.ay_cia_txn_detail_ctr_pty_2022'))

    # (ctr_product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.ay_test_product_issuance_ctr',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_product_issuance_ctr')
    #  )

    # Checked & founded ...

    ################################################################################################################
    # Write test table End
    ################################################################################################################

    (ctr_product_issuance
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode(mode)
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet(tbl_path))

    # (ctr_product_issuance
    #  .write
    #  .saveAsTable('bw_customer_analytics2.rv_test_product_issuance_ctr_broadcast',
    #               format='orc',
    #               mode='overwrite',
    #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/rv_test_product_issuance_ctr_broadcast')
    #  )

    # # hc.sql("""drop table bw_customer_analytics_preprod.{tbl}{suf}""".format(tbl=tblname, suf=suffix))
    # hc.sql("""drop table if exists bw_customer_analytics_preprod.{tbl}{suf}_ctr""".format(tbl=tblname, suf=suffix))
    #
    # (hc.sql("""CREATE EXTERNAL TABLE IF NOT EXISTS bw_customer_analytics_preprod.{tbl}{suf}_ctr
    #                 (
    #                   banner string,
    #                   store_num string,
    #                   lms_transaction_id string, --
    #                   loyalty_card_num string,
    #                   transactiontype string,
    #                   product_number string, --
    #                   digital_product_p_code string,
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
    #                   costar_invoice_num  array<string>,
    #                   tokens array<string>,
    #                   lms_transaction_hash_ctfs array<string>)
    #                 PARTITIONED BY (
    #                   p_trans_monthid string,
    #                   p_trans_dateid string)
    #                 STORED AS PARQUET
    #                 LOCATION
    #                   'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/{tbl}{suf}/p_banner=CTR'
    #                   """.format(tbl=tblname, suf=suffix)))
    #
    # hc.sql('''MSCK REPAIR TABLE {tbl}{suffix}_ctr'''.format(tbl=constants.TRANSACTION_DETAIL[env_code], suffix=suffix))

    print("--- %s seconds before sc.stop()---" % (time.time() - start_time))

    sc.stop()


# TEST PTY:
# spark-submit --master yarn /home/yanwy.weiran//projects/prd_cia_trans_detail/app/extractor/demo_pty_step_3_ctr_product_issuance.py O 20210425000000 20 250
# spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr_v2/step_3_ctr_prdt_issuance_lit.py O 20230706000000 50 350