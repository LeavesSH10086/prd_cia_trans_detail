"""
spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/brand_fix/step_3_ctr_product_issuance.py O 20210101000000 20 250
nohup spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/brand_fix/step_3_ctr_product_issuance.py O 20210101000000 20 250 > /home/yanwy.weiran/backfill_ctr_2.log 2>&1 &
"""

import sys
from pyspark import SparkConf, SparkContext
import sys, os

sys.path.append(os.getcwd())

from pyspark.sql import HiveContext, SparkSession
from pyspark.sql.functions import *
from datetime import datetime, timedelta
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, DoubleType, ArrayType, StringType, DateType, LongType
import time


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
            - 'O':  LMS : 20181225~current
                    POS : 20181225~current
        :param last_batch_ts:
        """
        self.load_type = load_type
        if self.load_type == 'I':
            self.last_batch_ts = 20181015000000
            self.last_batch_dt = '2014-10-28'

            self.new_batch_ts = 20190430000000
            self.new_batch_dt = '2017-12-18'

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
                                            '20190403205606',--
                                            '20190402204634',--
                                            '20190403161445',--
                                            '20190403171502',--
                                            '20190403175513',--
                                            '20190403182843',--
                                            '20190403185852',--
                                            '20190403195910',--
                                            '20190403202237',--
                                            '20190403212615',--
                                            '20190403215303',--
                                            '20190403223314'--
                                            )"""

        elif self.load_type == 'D':
            self.last_batch_ts = 20181115000000
            self.last_batch_dt = '2017-12-19'

            self.new_batch_ts = 20190430000000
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
                                        )"""  # 20190402202307 contains 201712 data


        else:
            self.last_batch_ts = last_batch_ts
            self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-' + str(last_batch_ts)[6:8]
            # self.new_batch_ts = str((datetime.now() - timedelta(days=30))
            #                         .strftime("%Y%m%d%H%M%S"))
            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
            self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

        self.party_city_store = self.party_city_store()
        self.ctr_product_dim = self.ctr_product_dim()
        self.bonus_reference = self.lms_bonus_reference()
        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (self.bonus_reference
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_ctr_bonus_reference',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_ctr_bonus_reference')
        #  )
        #
        ################################################################################################################
        # Write test table End
        ################################################################################################################
        self.lms_product_issuance = self.lms_product_issuance()

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (self.lms_product_issuance
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_lms_product_issuance',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_lms_product_issuance')
        #  )

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        self.ctr_pos_detail = self.ctr_pos_detail()
        self.col_list = [col('banner').cast(StringType()),
                         col('store_num').cast(StringType()),
                         col('lms_transaction_id').cast(StringType()),
                         col('loyalty_card_num').cast(StringType()),
                         col('transactiontype'),
                         col('product_number').cast(StringType()),
                         col('digital_product_p_code').cast(StringType()),
                         lit(None).cast(StringType()).alias('upc_no'),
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
                         col('p_trans_dateid').cast(StringType()),
                         col('costar_invoice_num').cast(StringType())
                         ]

        print('last_batch_dt:', self.last_batch_dt)

    def ctr_product_dim(self):
        """
        ##### [20220915 Brand Offers]##################################################
        :return: ctr_product_current_dim which contains product hierarchy in data frame
        """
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
        upper(substr(regexp_replace(brand_nm, ' ', ''), 1, 20)) as BRAND_NAME_CLEAN,
        upper(regexp_replace(substr(brand_nm, 1, 20), '[^0-9A-Za-z]+', '')) as BRAND_NAME_CLEANED
        from eim_unencrypted.base_ctr_product_current_dim
        where merch_division_cd in ('AU','FX','GS', 'HA','NM','SP')
        and product_num_source_cd in ('IMS','MDM')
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

        if self.load_type != 'I':

            if self.load_type == 'O':
                start_ts = self.last_batch_ts
                end_ts = self.new_batch_ts
            else:
                start_ts = 20171218000000
                end_ts = 20190130000000

            ctr_pos_detail = (hc.sql("""
                    --select 'CTR' as banner,
                    select case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
                        substr(a.lms_transaction_id, 23, 28) as lms_id, 
                        a.loyalty_card_num,
                        b.upc, 
                        a.store_num, 
                        a.cashier_num,
                        a.cashier_register_seq_num,
                        substr(a.transaction_date, 2,6) as transdate_str,
                        --length(cast(substr(a.cashier_num,3,6) as int)) as op_num_len, 
                         length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
                        rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,  
                        cast(b.product_num as bigint) as product_number,
                        cast(sum(b.transaction_unit_price_amt * b.qty) / sum(b.qty)  as double) as transaction_unit_price_amt,
                        cast(sum(b.price * b.qty) / sum(qty) as double) as price,
                        cast(sum(b.cost * b.qty) / sum(qty) as double) as cost,
                        b.deal_num,
                        b.deal_year,
                        b.ecomm_order_id,
                        b.order_cancel_ind,
                        trim(b.costar_invoice_num) as costar_invoice_num,
                        case when cast(trim(ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
                        sum(b.qty) as quantity,
                        sum(cast(b.transaction_unit_price_amt*b.qty as double)) as sales
                    from (
                        select
                            transmit_date,
                            transmit_time,
                            store_num,
                            record_type,
                            posting_date,
                            posting_version,
                            transaction_date,
                            transaction_time,
                            cashier_register_seq_num,
                            cashier_num,
                            federal_tax,
                            province_tax,
                            total_tender_records,
                            total_detail_records,
                            total_transaction_amt,
                            store_labour_amt,
                            shop_labour_amt,
                            coupons_issued,
                            coupons_recvd,
                            lms_transaction_id,
                            loyalty_card_num,
                            entry_method,
                            offline_ind,
                            base_points_earned,
                            bonus_points_earned,
                            credit_points_earned,
                            manual_points_adj_issued,
                            manual_points_adj_issued_ind,
                            reprocess_flag,
                            batch_ts,
                            partition_batch_ts,
                            row_number() over (partition by a.lms_transaction_id,
                                a.loyalty_card_num,
                                a.store_num,
                                a.cashier_num,
                                a.cashier_register_seq_num,
                                a.transaction_date,
                                a.transaction_time order by a.partition_batch_ts desc) as rn
                            from ctr_equity_encrypted_raw.ctr_sales_header_record a 
                            where 
                                 a.partition_batch_ts between {start_ts} and {end_ts}
                            and 
                                trim(a.record_type) = 'H'
                            group by 
                            transmit_date,
                            transmit_time,
                            store_num,
                            record_type,
                            posting_date,
                            posting_version,
                            transaction_date,
                            transaction_time,
                            cashier_register_seq_num,
                            cashier_num,
                            federal_tax,
                            province_tax,
                            total_tender_records,
                            total_detail_records,
                            total_transaction_amt,
                            store_labour_amt,
                            shop_labour_amt,
                            coupons_issued,
                            coupons_recvd,
                            lms_transaction_id,
                            loyalty_card_num,
                            entry_method,
                            offline_ind,
                            base_points_earned,
                            bonus_points_earned,
                            credit_points_earned,
                            manual_points_adj_issued,
                            manual_points_adj_issued_ind,
                            reprocess_flag,
                            batch_ts,
                            partition_batch_ts  
                    )a 
                    inner join ctr_equity_encrypted_raw.ctr_sales_detail_record b
                        on a.transaction_date = b.transaction_date
        					and a.store_num = b.store_num
        					and a.transaction_date = b.transaction_date
        					and a.transaction_time = b.transaction_time
        					and a.cashier_num = b.cashier_num
        					and a.cashier_register_seq_num = b.cashier_register_seq_num
        					and a.transmit_time = b.transmit_time
        					and a.transmit_date = b.transmit_date
                    Where a.partition_batch_ts between {start_ts} and {end_ts}
                        and b.partition_batch_ts between {start_ts} and {end_ts}
                        and trim(a.record_type) = 'H'
                        and trim(b.record_type) = 'D'
                        and transaction_unit_price_amt !=0 
                        and a.rn = 1
                        --and b.order_cancel_ind is Null
                    group by  
                        a.transaction_date,
                        a.store_num, 
                        a.cashier_num,
                        a.cashier_register_seq_num,
                        a.lms_transaction_id, 
                        a.loyalty_card_num,
                        a.cashier_num,
                        b.upc, 
                        b.product_num,
                        trim(b.costar_invoice_num),
                        --b.transaction_unit_price_amt,
                        --b.price,
                        --b.cost,
                        b.deal_num,
                        b.deal_year,
                        b.ecomm_order_id,
                        b.order_cancel_ind 
                     """
                                     .format(start_ts=start_ts, end_ts=end_ts, list=self.party_city_store))
                              .withColumn('lms_transaction_id',
                                          when((col('lms_id') == lit('0' * 28)),
                                               concat(lpad(col('store_num'), 5, '0'),  # 5
                                                      col('transdate_str'),  # 6
                                                      col('op_num_len'),  # 1
                                                      col('operatorid'),  # 10
                                                      substring(col('cashier_num'), 1, 2),  # 2
                                                      col('cashier_register_seq_num'),  # 4
                                                      lit('CTRPOS'))  # just for distinguishing non loyalty transactions
                                               )
                                          .otherwise(col('lms_id')))
                              .withColumn('transaction_date', to_date(to_timestamp(col("transdate_str"), "yyMMdd")))
                              .filter(col('transaction_date') >= to_date(lit(self.last_batch_dt)))
                              .filter(col('transaction_date') <= to_date(lit(self.new_batch_dt)))
                              # .withColumn('p_banner', lit('CTR'))
                              .withColumn('p_banner', col('banner'))
                              .withColumn('p_trans_monthid', concat(lit('20'), col("transdate_str").substr(1, 4)))
                              .drop('transdate_str'))

        else:
            ctr_pos_detail = (hc.sql("""
             select  'CTR' as banner,'CTR' as p_banner,
                    regexp_replace(substr(transaction_date, 1, 7), '-','') as p_trans_monthid,
                    concat(lpad(store_num, 5, '0'),
                      regexp_replace(substr(transaction_date, 3, 8), '-',''),
                      cast(length(cast(substr(lpad(trim(cashier_num), 8, '0'),3,6) as int)) as string),
                      rpad(cast(cast(substr(lpad(trim(cashier_num), 8, '0'),3,6) as int) as string),10,'0'),
                      substring(lpad(trim(cashier_num), 8, '0'), 1, 2),
                      lpad(cash_register_seq_num, 4, '0')) as lms_transaction_id,
                    upc,
                    store_num,
                    lpad(trim(cashier_num), 8, '0') as cashier_num,
                    trim(cash_register_seq_num) as cash_register_seq_num,
                    transaction_date,
                    trim(product_num) as product_number,
                    cast((sum(item_actual_selling_price_amt * (coalesce(item_transaction_qty, 0) + coalesce(item_return_qty, 0)))
                          / sum(coalesce(item_transaction_qty, 0) + coalesce(item_return_qty, 0)))
                         as double) as transaction_unit_price_amt,
                    cast(max(active_consumer_price_amt) as double) as price,
                    cast(max(active_dealer_cost_amt) as double) as cost,
                    deal_num,
                    deal_year,
                    trim(ecomm_order_id) as ecomm_order_id,
                    ecomm_order_cancellation_ind as order_cancel_ind,
                    trim(automotive_invoice_num) as costar_invoice_num, 
                    case when trim(ecomm_order_id) is not Null then 'Y' else 'N' end as ecomm_flag,
                    sum(coalesce(item_transaction_qty, 0) + coalesce(item_return_qty, 0)) as quantity,
                    sum(item_actual_selling_price_amt * (item_transaction_qty + item_return_qty)) as sales
             from   businessvault_encrypted.base_ctr_sales_item_fct
                     where ( (trim(ecomm_order_cancellation_ind) != 'Y') or
                             (ecomm_order_cancellation_ind is null))
                     and transaction_date between '{start_date}' and '{end_date}'
                     and trim(banner_cd) ='CTR'
             group by upc, store_num, product_num, transaction_date,
                    deal_num,
                    deal_year,
                    ecomm_order_cancellation_ind,
                    trim(automotive_invoice_num),
                    cash_register_seq_num,
                    ecomm_order_id,
                    cashier_num """
                                     .format(start_date=self.last_batch_dt, end_date=self.new_batch_dt))
                              )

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
                select distinct trim(bonuscode) as bonuscode , 'Y' as tier_flag
                from epsilon_lms_unencrypted_raw.lms_bonus_reference
                where record_type = 2
                and banner IN ('CTR', 'PTY')
                and regexp_replace(keycode, '[^0-9]', '') = '1'
                and rulestatus = 'A'
                and bonusstatus = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                              )
        ##### [20220915 Brand Offers]##################################################
        ctr_brand_offercode = (hc.sql("""
                        select distinct trim(bonuscode) as bonuscode , 'Y' as brand_flag
                        from epsilon_lms_unencrypted_raw.lms_bonus_reference
                        where record_type = 2
                        and banner IN ('CTR', 'PTY')
                        and keycode = 'BRAND'
                        and rulestatus = 'A'
                        and bonusstatus = 'A'
                        and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                        and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                        """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
                              )

        ctr_bonus = (hc.sql("""select distinct 
                        banner	,
                        bonuscode	,
                        bonusstatus	,
                        description	,
                        shortdesc	,
                        from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                        from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                        case when substring(bonusend, 1, 4) <> '2099'
                            then add_months(from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")), 1)
                            else from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) 
                        end as new_bonusend,
                        fixedpoints , --(BONUS_POINT_FIXED_VALUE_QTY)
                        pointtype	,
                        maxperperiod	,
                        maxpervisit, --(BONUS_POINT_CAP_PER_TRAN_QTY)
                        isbase	,
                        ruledescription	,
                        from_unixtime(unix_timestamp(rulestart,"yyyy-MM-ddHH:mm:ss")) as rulestart,
                        from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) as  ruleend,
                        case when substring(ruleend, 1, 4) <> '2099'
                            then add_months(from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")), 1)
                            else from_unixtime(unix_timestamp(ruleend,"yyyy-MM-ddHH:mm:ss")) 
                        end as new_ruleend,
                        keycode	,
                        operator,
                        keyvalue,
                        type,
                        pointcap, -- (BONUS_POINT_LIFETIME_CAP_QTY)
                        pointcapperiod, -- (BONUS_MAX_PER_TRANS_AMT)
                        variablefactor	,
                        calculationtype	,
                        cast(regexp_replace(keycode, '[^0-9]', '') as bigint) as product_tier         
                from epsilon_lms_unencrypted_raw.lms_bonus_reference 
                where record_type = 2
                -- and banner = 'CTR'
                and banner IN ('CTR', 'PTY')
                and rulestatus = 'A'
                and bonusstatus = 'A'
                and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt)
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
                               'rulestart',
                               'ruleend'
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
                     .withColumn('brand_name_c',
                                 when(
                                     upper(
                                         regexp_replace(substring(ctr_bonus['keyvalue'], 1, 20), "[^0-9A-Za-z]+", "")).like(
                                         "HELLYHANSEN%"), lit('HELLYHANSEN'))
                                 .otherwise(
                                     upper(regexp_replace(substring(ctr_bonus['keyvalue'], 1, 20), "[^0-9A-Za-z]+", "")))
                                 )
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
        sbc = sbc.join(product, sbc['keyvalue'] == product['SUBCATEGORY_CD']).select(col_lst)  # product X bonus_code level
        fl = fl.join(product, fl['keyvalue'] == product['FINELINE_CD']).select(col_lst)  # product X bonus_code level
        sku = sku.join(product, sku['keyvalue_int'] == product['product_number']).select(col_lst)  # product X bonus_code level
        brnd = ctr_brand.join(product, ctr_brand['brand_name_c'] == product['BRAND_NAME_CLEANED']).select(col_lst)  # product X bonus_code level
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

    def product_bonus_code_mapping(self):
        """
        This steps pulls all eligible loyalty transactions from epsilon_lms_encrypted_raw.lms_transaction_detail and joins with the output from the previous step: lms_bonus_reference()
        :return: a dataframe at transaction X product X bonus_code level
        """

        # transnumber, banner,netcost, quantity, cardnumber, originating_transnumber, product_status, transaction_date

        w = Window.partitionBy('transnumber', 'cardnumber').orderBy('orig_transdate')

        sku_purchase_df = (hc.sql("""
                         select *, cast(sku as bigint) as sku_int, 
                            -- case when quantity is Null then -1 else quantity end as qty,
                            ROW_NUMBER() OVER (PARTITION BY transnumber, sku, linenumber
                             ORDER BY transdate asc) as rownumber 
                         from epsilon_lms_encrypted_raw.lms_transaction_detail -- only bonus-eligible products comes up in this table
                         where partition_batch_ts between {start_ts} and {end_ts}
                         and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}" -- eg. 20180915000000
                         and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}" -- eg. 20190915000000
                         and record_type = 2
                         and product_status = 'A' 
                         and transnumber = originating_transnumber
                         and substr(transnumber, 1,2) = '00' """
                                  .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                          last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                           .filter(col('rownumber') == lit(1))
                           )

        sku_return_df = (hc.sql("""
                                 select * , cast(sku as bigint) as sku_int, 
                                    -- case when quantity < 0 then 0 else quantity end as qty,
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
                                 and substr(transnumber, 1,2) = '00' """
                                .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                        last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                         .filter(col('rownumber') == lit(1))
                         )

        sku_df = (sku_purchase_df.unionByName(sku_return_df)
                  .withColumn('orig_transdate',
                              to_timestamp(split(col("transdate"), '\.').getItem(0),
                                           "yyyy-MM-ddHH:mm:ss"))
                  .filter(col('transnumber').substr(1, 2) == '00')
                  .filter(col('netcost') > lit(0))
                  .withColumn("transaction_date", first('orig_transdate').over(w))
                  .withColumn('banner_j', lit('CTR_PTY')) # Removed for PTY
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
                                 .when(col('banner') == 'PTY', 'CTR_PTY').otherwise(col('banner') ))

                     )

        col_lst = bonus_ref.columns + ['sku_int', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber',
                                       # 'net_cost', 'quantity',
                                       'product_status', 'transaction_date']

        bonus_sku = (sku_df.join(bonus_ref,  # join lms_transaction_detail with bonus_refrence
                                 [sku_df['sku_int'] == bonus_ref['product_number'],
                                  sku_df['banner_j'] == bonus_ref['banner_join'] # Removed for PTY
                                  ],
                                 'left')
                     .filter((sku_df['transaction_date'] >= bonus_ref['bonusstart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['new_bonusend']))
                     # .filter((sku_df['transaction_date'] <= bonus_ref['bonusend']) & (substring(sku_df['originating_transnumber'], 13, 10) != '4164803000') ) # 20221027 for online transactions delay situation
                     .filter((sku_df['transaction_date'] >= bonus_ref['rulestart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['new_ruleend']))
                     # .filter((sku_df['transaction_date'] <= bonus_ref['ruleend']) & (substring(sku_df['originating_transnumber'], 13, 10) != '4164803000') )  # 20221027 for online transactions delay situation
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

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (bonus_sku
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_bonus_sku',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_bonus_sku')
        #  )

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        # bonus_sku.cache()
        # print('bonus_sku:', bonus_sku.count())
        # bonus_sku.filter(col('originating_transnumber')==lit('0025717110422600000000010021')).show(10, False)
        w = Window.partitionBy('originating_transnumber', 'cardnumber')  # .orderBy('pointdate')

        if self.load_type in ('I', 'D'):
            point_dtl = (hc.sql("""select cardnumber,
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
                                     case when originating_transnumber != transnumber then new_transactiontype 
                                         when originating_transnumber = transnumber 
                                            and new_transactiontype like '%Redeem%' then 'Purchase'
                                        else new_transactiontype end as transactiontype1,
                                    case when  new_transactiontype like '%Redeem%' or pointtype = 'REDEEM' 
                                            then loyaltycurrency 
                                        else 0 end as loyaltycurrency_redeemed, 
                                    case when  new_transactiontype not like '%Redeem%' and pointtype != 'REDEEM'
                                            then loyaltycurrency 
                                        else 0 end as loyaltycurrency_earned                    
                                from epsilon_lms_encrypted_raw.lms_point_detail 
                                where partition_batch_ts in {bts}
                                 -- and partition_batch_ts > 20180915000000
                                 and to_date(substr(pointdate, 1, 10)) >= "{last_batch_dt}"
                                 and to_date(substr(pointdate, 1, 10)) <= "{new_batch_dt}"
                                    and record_type = 2
                                    and substr(transnumber, 1, 2) = '00'
                                order by banner, cardnumber, pointdate 
                                ) a
                            group by  cardnumber,
                                originating_transnumber, 
                                bonuscode
                            """
                                # .format(start_ts=20181001000000, end_ts=20181010000000,
                                #               last_batch_dt='2018-10-01', new_batch_dt='2018-10-10'))
                                .format(bts=self.point_bf_batch_ts,
                                        last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                         .withColumn('pointdate', to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                                                               "yyyy-MM-ddHH:mm:ss"))
                         .withColumn('transaction_date1',
                                     coalesce(to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                                                           "yyyy-MM-ddHH:mm:ss"),
                                              to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                                                           "yyyy-MM-ddHH:mm:ss"))
                                     # to_timestamp(lit("2029-12-3123:59:59"), "yyyy-MM-ddHH:mm:ss"))
                                     )
                         .withColumn('transaction_date', min('transaction_date1').over(w))
                         .withColumn("transactiontype", col('transactiontype_array')[0])
                         )  # this is at transaction X bonus code level

        else:
            point_dtl = (hc.sql("""select cardnumber,
                                            originating_transnumber, 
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
                                            originating_transnumber, 
                                            bonuscode
                            """
                                # .format(start_ts=20181001000000, end_ts=20181010000000,
                                #               last_batch_dt='2018-10-01', new_batch_dt='2018-10-10'))
                                .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                        last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                         .withColumn('pointdate', to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                                                               "yyyy-MM-ddHH:mm:ss"))
                         .withColumn('transaction_date1',
                                     coalesce(to_timestamp(split(col("transdate_array")[0], '\.').getItem(0),
                                                           "yyyy-MM-ddHH:mm:ss"),
                                              to_timestamp(split(col("pointdate_array")[0], '\.').getItem(0),
                                                           "yyyy-MM-ddHH:mm:ss"))
                                     # to_timestamp(lit("2029-12-3123:59:59"), "yyyy-MM-ddHH:mm:ss"))
                                     )
                         .withColumn('transaction_date', min('transaction_date1').over(w))
                         .withColumn("transactiontype", col('transactiontype_array')[0])
                         )  # this is at transaction X bonus code level

        col_lst = bonus_sku.columns + [
            # 'originating_transnumber',
                                       'earnedonvalue',
                                       'loyaltycurrency',
                                       'loyaltycurrency_redeemed',
                                       'transaction_datetime',
                                       'p_trans_monthid',
                                       'transactiontype']

        ################################################################################################################
        # Write test table Start
        ################################################################################################################
        # (point_dtl
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_point_dtl',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_point_dtl')
        #  )

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        lms_product_issuance = (point_dtl  # this is at originating_transnumber X bosnus_code level
                                .join(bonus_sku,  # this is at originating_transnumber X product X bosnus_code level
                                      [bonus_sku['originating_transnumber'] == point_dtl['originating_transnumber'],
                                       bonus_sku['bonuscode'] == point_dtl['bonuscode'],
                                       substring(bonus_sku['transaction_date'], 1, 16) == substring(point_dtl['transaction_date'], 1, 16)],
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

        ################################################################################################################
        # Write test table Start
        # ################################################################################################################
        # (lms
        #  .write
        #  .saveAsTable('bw_customer_analytics2.ay_test_lms',
        #               format='orc',
        #               mode='overwrite',
        #               path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_lms')
        #  )

        ################################################################################################################
        # Write test table End
        ################################################################################################################

        lms.cache()
        print('lms:', lms.count())
        # lms.filter(col('originating_transnumber') == lit('0012214120331160000000010376')).show(20, False)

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

        # to get non-product specific (a.k.a mass offers) bonus and aggregate issuance at product level
        lms_other = (lms.filter(lms['product_number'] == lit(9999999))
                     .withColumn('other_bonuscode_detail_exploded',
                                 create_map(lit('bonuscode'), col('bonuscode'),
                                            lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                            lit('loyaltycurrency_redeemed'), col('loyaltycurrency_redeemed'),
                                            lit('earnedonvalue'), col('earnedonvalue'),
                                            lit('description'),
                                            col('description')))  # this creates an array of map type
                     .select('originating_transnumber', 'cardnumber', 'product_number', 'transaction_date',
                             'transactiontype', 'other_bonuscode_detail_exploded')
                     )

        product = self.ctr_product_dim
        product.cache()
        print('product:', product.count())

        w = Window.partitionBy('lms_transaction_id', 'transaction_date')

        ctr = (self.ctr_pos_detail
               .withColumn('total_sales',
                           when((abs(round(sum(col('sales')).over(w), 2)) > lit(0.01)),
                                round(sum(col('sales')).over(w), 2))
                           .otherwise(lit(0)))
               .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                           .otherwise(round((col('sales') / col('total_sales')), 6))
                           )
               .drop('total_sales')
               )

        ctr_cols = ctr.columns + ['store_name', 'store_province', 'store_city',
                                  'store_status', 'store_postal_code', 'store_fsa']

        ctr_detail = (ctr.join(broadcast(store), ctr['store_num'] == store['storenum'], 'left')
                      .select(ctr_cols)
                      .withColumn('dummy_product_number', lit(9999999))
                      .repartition(1200, ['lms_transaction_id', 'product_number',
                                          'transaction_date']))  # ctr pos detail joined with store dim

        ctr_cols = ctr_detail.columns + ['DIVISION_CD', 'LOB_CD', 'SUB_LOB_CD', 'CATEGORY_CD', 'SUBCATEGORY_CD',
                                         'FINELINE_CD', 'BRAND_NAME', 'SUB_BRAND_NAME', 'digital_product_p_code']

        # add product hierarchy fields
        # ctr_detail is the dataframe that contains 100% of CTR POS transaction detail records
        # product is the product_dim
        ctr = (ctr_detail.join(broadcast(product), ctr_detail['product_number'] == product['product_number'], 'left')
               .drop(product['product_number'])
               .select(ctr_cols)
               )  # ctr pos detail joined with store dim joined with product dim

        ctr.cache()
        print('ctr:', ctr.count())  # 1,449,390,778

        ctr_product_issuance = (ctr.join(lms_product,
                                         [ctr['lms_transaction_id'] == lms_product['originating_transnumber'],
                                          ctr['product_number'] == lms_product['product_number'],
                                          ctr['transaction_date'] == lms_product['transaction_date'],
                                          ctr['loyalty_card_num'] == lms_product['cardnumber']], ### Fix duplicate cards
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

        # ctr_product_issuance.cache()
        # print('ctr_product_issuance:', ctr_product_issuance.count())
        # ctr_product_issuance.filter(col('lms_transaction_id1') == lit('0025717110422600000000010021')).show(20, False)

        col_other = ctr.columns + ['cardnumber', 'other_bonuscode_detail_updated', 'transactiontype']
        col_other1 = ctr.columns + ['cardnumber', 'transactiontype']

        ctr_other_issuance = (ctr.join(lms_other,
                                       [ctr['lms_transaction_id'] == lms_other['originating_transnumber'],
                                        ctr['dummy_product_number'] == lms_other['product_number'],
                                        ctr['transaction_date'] == lms_other['transaction_date'],
                                        ctr['loyalty_card_num'] == lms_other['cardnumber']],  ### Fix duplicate cards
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

        # ctr_other_issuance.cache()
        # ctr_other_issuance.filter(col('lms_transaction_id') == lit('0025717110422600000000010021')).show(20, False)
        # print('ctr_other_issuance:', ctr_other_issuance.count())

        # lms.unpersist()
        # ctr.unpersist()

        w = Window.partitionBy('lms_transaction_id', 'transaction_date')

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
                        .select(*self.col_list
                                )
                        )

        return ctr_issuance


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

    conf.set("spark.shuffle.service.enabled", True)
    conf.set("spark.dynamicAllocation.enabled", True)
    conf.set("spark.dynamicAllocation.minExecutors", minExecutors)
    conf.set("spark.dynamicAllocation.maxExecutors", maxExecutors)
    # conf.set("spark.dynamicAllocation.enabled", False)

    conf.set("spark.executor.memory", "20g")
    # conf.set("spark.executor.instances", 20)
    conf.set("spark.driver.memory", "55g")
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

    # br = BuildTransactionSku(load_type, last_batch_ts).bonus_reference
    #
    # (br.write.mode('overwrite')
    #  .option("maxRecordsPerFile", 1000000)
    #  .saveAsTable('bw_customer_analytics2.cchen_test_ctr_bonus_reference'))
    #

    constants = CiaTransDetailConfig()

    ctr_product_issuance = BuildTransactionSku(load_type, last_batch_ts).ctr_product_issuance()

    # Prod
    # dbname, tblname = constants.TRANSACTION_DETAIL.lower().split('.')

    # Test
    dbname, tblname = constants.TEST_TRANSACTION_DETAIL.lower().split('.')

    if load_type == 'O':
        suffix = ''
        mode = 'append'
    elif load_type == 'I':
        suffix = '_backfill_ctr_20141028_20171218'
        mode = 'overwrite'
    elif load_type == 'D':
        suffix = '_backfill_ctr_20171219_20181231'
        mode = 'overwrite'

    tbl_path = '/business_workspace/encrypted/customer_analytics_preprod/database/{tbl}{suf}'.format(tbl=tblname,
                                                                                                     suf=suffix)
    # # for test pty:
    # (ctr_product_issuance
    #  .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
    #  .write.mode('overwrite')
    #  .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
    #  .option("maxRecordsPerFile", 1000000)
    #  .saveAsTable('bw_customer_analytics_preprod.ay_cia_txn_detail_ctr_pty'))


    ####################################################################################################################
    # for Brand offer test:
    # (ctr_product_issuance
    #  .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
    #  .write
    #  .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
    #  .option("maxRecordsPerFile", 1000000)
    #  .saveAsTable('bw_customer_analytics2.ay_test_cia_transaction_detail',
    #             format='orc',
    #             mode='overwrite',
    #             path='hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_cia_transaction_detail'
    #             # path='hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/test_cia_transaction_detail'
    #               ))

    ### $ hdfs dfs -rm -r hdfs://prd/warehouse/tablespace/external/hive/bw_customer_analytics_preprod.db/test_cia_transaction_detail

    ####################################################################################################################
    tbl_path = 'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail'
    mode = 'append'
    (ctr_product_issuance
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode(mode)
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet(tbl_path))

    # if load_type == 'O':
    #     # hc.sql("""drop table bw_customer_analytics_preprod.{tbl}{suf}""".format(tbl=tblname, suf=suffix))
    #     hc.sql("""drop table if exists bw_customer_analytics_preprod.{tbl}{suf}_ctr""".format(tbl=tblname, suf=suffix))
    #
    #     (hc.sql("""CREATE EXTERNAL TABLE IF NOT EXISTS bw_customer_analytics_preprod.{tbl}{suf}_ctr
    #                     (
    #                       banner string,
    #                       store_num string,
    #                       lms_transaction_id string, --
    #                       loyalty_card_num string,
    #                       transactiontype string,
    #                       product_number string, --
    #                       digital_product_p_code string,
    #                       transaction_unit_price_amt double,
    #                       price double,
    #                       cost double,
    #                       deal_num string,
    #                       deal_year string,
    #                       ecomm_order_id string,
    #                       order_cancel_ind string,
    #                       ecomm_flag string,
    #                       quantity double,
    #                       sales double,
    #                       transaction_time int, --
    #                       transaction_date date, --
    #                       weight double,
    #                       store_name string,
    #                       store_province string,
    #                       store_city string,
    #                       store_status string,
    #                       store_postal_code string,
    #                       store_fsa string,
    #                       division_cd string,
    #                       lob_cd string,
    #                       sub_lob_cd string,
    #                       category_cd string,
    #                       subcategory_cd string,
    #                       fineline_cd string,
    #                       brand_name string,
    #                       sub_brand_name string,
    #                       other_bonuscode_detail array<map<string,string>>,
    #                       product_bonuscode_detail array<map<string,string>>,
    #                       other_loyaltycurrency_earned double,
    #                       product_loyaltycurrency_earned double,
    #                       total_loyaltycurrency_earned double,
    #                       loyaltycurrency_redeemed double,
    #                       costar_invoice_num string)
    #                     PARTITIONED BY (
    #                       p_trans_monthid string,
    #                       p_trans_dateid string)
    #                     STORED AS PARQUET
    #                     LOCATION
    #                       'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/{tbl}{suf}/p_banner=CTR'
    #                       """.format(tbl=tblname, suf=suffix)))
    #
    #     hc.sql('''MSCK REPAIR TABLE {tbl}{suffix}_ctr'''.format(tbl=constants.TRANSACTION_DETAIL, suffix=suffix))

    print("--- %s seconds before sc.stop()---" % (time.time() - start_time))

    sc.stop()


# TEST PTY:
# spark-submit --master yarn /home/yanwy.weiran//projects/prd_cia_trans_detail/app/extractor/demo_pty_step_3_ctr_product_issuance.py O 20210425000000 20 250
#