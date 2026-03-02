# import constants
# import utils

import sys, os
from pyspark import SparkConf, SparkContext
from pathlib import Path

sys.path.append(os.getcwd())

from pyspark.sql import HiveContext
from pyspark.sql.functions import *
from datetime import datetime, timedelta, date
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, DoubleType, ArrayType, StringType, DateType, LongType, MapType
import time
import subprocess

project_root = Path(__file__).resolve().parent.parent.parent
# import modules.constants as constants
sys.path.append(str(project_root))
from app.configuration.config import CiaTransDetailConfig
sys.path.remove(str(project_root))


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

        self.last_batch_ts = last_batch_ts
        self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-' + str(last_batch_ts)[6:8]
        self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
        self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")
        print('new_batch_dt:', self.new_batch_dt)
        print('new_batch_ts:', self.new_batch_ts)
        print('last_batch_dt:', self.last_batch_dt)

        self.rebrand_sites = [row.store_num for row in self.ctp_pos_detail().select("store_num").distinct().collect() if row.store_num != "25305"]
        self.rebrand_sites_str = ",".join(f"'{site}'" for site in self.rebrand_sites)
        print('rebrand sites in string: ', self.rebrand_sites_str)

        self.banner_mapping = self.get_banner_mapping()
        ctp_product_dim = self.ctp_product_dim()
        ctp_product_dim.cache()
        ctp_product_dim.count()
        self.ctp_product_dim = ctp_product_dim

        self.bonus_reference = self.lms_bonus_reference()
        self.bonus_reference.cache()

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
                         # col("regular_unit_price_amt").cast(DoubleType()), #new column
                         # col("ticket_unit_price_amt").cast(DoubleType()), #new column
                         lit(None).cast(DoubleType()).alias('price'),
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
                         # .alias('transaction_time'),
                         lit(None).cast(IntegerType()).alias("transaction_time"), #new logic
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
                         lit(None).cast(ArrayType(StringType())).alias('token'),
                         lit(None).cast(ArrayType(StringType())).alias('lms_transaction_hash_ctfs'),
                         col("loyalty_flag").cast(StringType()), #new column
                         col('gift_card_redeem_flag').cast(StringType()),
                         col('gift_card_redeem_details'),
                         col('gift_card_purchase_flag').cast(StringType()),
                         col('gift_card_purchase_details'),
                         col('coupon_flag').cast(StringType()),
                         col('coupon_details'),
                         col('p_banner').cast(StringType()),
                         col('p_trans_monthid').cast(StringType()),
                         col('p_trans_dateid').cast(StringType())
                         ]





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

    def get_banner_mapping(self):

        banner_mapping = (
            hc.sql("""
             WITH BannerCounts AS (
                SELECT 
                    storeid, 
                    substring(transdate, 1, 10) AS txn_date, 
                    banner, 
                    COUNT(*) AS banner_count
                FROM 
                    epsilon_lms_encrypted_raw.lms_transaction_summary
                WHERE partition_batch_ts between '20250401000000' and '20250831000000'
                and substring(transdate, 1, 10) between '2025-04-01' and '2025-08-01'
                and banner in ('CTP','CIR')
                GROUP BY 
                    storeid, 
                    substring(transdate, 1, 10), 
                    banner
                    ),
                RankedBanners AS (
                    SELECT 
                        storeid, 
                        txn_date, 
                        banner, 
                        banner_count,
                        ROW_NUMBER() OVER (PARTITION BY storeid, txn_date ORDER BY banner_count DESC) AS rn
                    FROM 
                        BannerCounts
                )
                SELECT distinct
                    storeid,
                    txn_date,
                    banner as txn_banner
                FROM 
                    RankedBanners
                WHERE 
                    rn = 1
                ORDER BY 
                    storeid, txn_date
            """) )
        return banner_mapping

    def ctp_product_dim(self):
        """
        :return: ctp_product_current_dim which contains product hierarchy in data frame
        """
        product = (hc.sql(""" 
                SELECT DISTINCT 
                    CAST(duaboc AS BIGINT) AS product_number, 
                    'N/A' AS digital_product_p_code,
                    'N/A' AS DIVISION_CD,
                    'N/A' AS LOB_CD, 
                    'N/A' AS SUB_LOB_CD, 
                    'N/A' AS CATEGORY_CD, 
                    'N/A' AS SUBCATEGORY_CD, 
                    'N/A' AS FINELINE_CD,
                    'N/A' AS BRAND_NAME,
                    duaayt AS SUB_BRAND_NAME 
                FROM 
                    (
                        select * , row_number () over ( partition by duaboc order by batch_ts desc, duaays asc) as rn
                        FROM 
                            ctp_bulloch_unencrypted_raw.synonobj_deasrep
                        WHERE
                            batch_ts >= date_sub(to_date(current_timestamp), 5) 
                                                    and duaays = 'A'
                                                    and partition_batch_ts <> '20210213'
                    ) prod
                WHERE rn = 1 or rn is null 
                
                UNION ALL
                
                SELECT
                    CAST(product_number AS BIGINT) AS product_number,
                    'N/A' AS digital_product_p_code,
                    'N/A' AS DIVISION_CD,
                    'N/A' AS LOB_CD, 
                    'N/A' AS SUB_LOB_CD, 
                    'N/A' AS CATEGORY_CD, 
                    'N/A' AS SUBCATEGORY_CD, 
                    'N/A' AS FINELINE_CD,
                    'N/A' AS BRAND_NAME,
                    product_description AS SUB_BRAND_NAME
                FROM (
                    SELECT '001' as product_number, 'REGULAR' as product_description UNION ALL
                    SELECT '002', 'PLUS' UNION ALL
                    SELECT '003', 'SUPREME' UNION ALL
                    SELECT '004', 'SUPER 94' UNION ALL
                    SELECT '005', 'ULTRA 93' UNION ALL
                    SELECT '011', 'REGULAR UNLEADED ETHANOL' UNION ALL
                    SELECT '013', 'PLUS UNLEADED ETHANOL' UNION ALL
                    SELECT '021', 'DIESEL'
                ) new_products

            """))

        return product

    def lms_bonus_reference(self):

        gas = (hc.sql("""
                    select distinct 
                        trim(regexp_replace(bonuscode,'"','')) as bonuscode ,
                        trim(regexp_replace(bonuscode,'"','')) as bc,
                        -- regexp_replace(ruledescription,'"','') as ruledescription,
                        regexp_replace(bonusstatus,'"','')  as bonusstatus	,
                        max(regexp_replace(description,'"','')) as description,
                        -- regexp_replace(shortdesc,'"','') as shortdesc,
                        from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                        from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                        9999999 as keyvalue        
                    from epsilon_lms_unencrypted_raw.lms_bonus_reference
                    where record_type = 2
                        and regexp_replace(banner,'"','') in ('CTP', 'CIR')
                        and trim(regexp_replace(keycode,'"','')) in ('Product Level 1','Product Level 2')
                        and trim(regexp_replace(keyvalue,'"','')) in ('1001','2001')
                        and regexp_replace(bonusstatus,'"','') = 'A'
                        and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                        and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                    group by
                        trim(regexp_replace(bonuscode,'"','')),
                        regexp_replace(bonusstatus,'"',''),
                        from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")),
                        from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss"))
                    """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
               )

        sku = (hc.sql("""
                        select trim(regexp_replace(bonuscode,'"','')) as bonuscode ,
                            -- regexp_replace(ruledescription,'"','') as ruledescription	,
                            regexp_replace(bonusstatus,'"','')  as bonusstatus	,
                            max(regexp_replace(description,'"','')) as description,
                            -- regexp_replace(shortdesc,'"','') as shortdesc,
                            from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")) as  bonusstart,
                            from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")) as bonusend,
                            regexp_replace(keycode,'"','') as keycode	,
                            -- regexp_replace(operator,'"','') as operator,
                            cast(coalesce(split(regexp_replace(keyvalue,'"',''), '_')[1], regexp_replace(keyvalue,'"','')) as bigint) as keyvalue                         
                        from epsilon_lms_unencrypted_raw.lms_bonus_reference
                        where record_type = 2
                            and regexp_replace(banner,'"','') in ('CTP', 'CIR')
                            and trim(regexp_replace(keycode,'"','')) = 'Line Item Sku'
                            and regexp_replace(bonusstatus,'"','') = 'A'
                            and cast(coalesce(split(regexp_replace(keyvalue,'"',''), '_')[1], regexp_replace(keyvalue,'"','')) as bigint) is not null 
                            and to_date(substr(bonusend, 1, 10)) >= "{start_dt}" 
                            and to_date(substr(bonusstart, 1, 10)) <= "{end_dt}" 
                        group by
                            trim(regexp_replace(bonuscode,'"','')),
                            regexp_replace(bonusstatus,'"',''),
                            from_unixtime(unix_timestamp(bonusstart,"yyyy-MM-ddHH:mm:ss")),
                            from_unixtime(unix_timestamp(bonusend,"yyyy-MM-ddHH:mm:ss")),
                            regexp_replace(keycode,'"',''),
                            cast(coalesce(split(regexp_replace(keyvalue,'"',''), '_')[1], regexp_replace(keyvalue,'"','')) as bigint)
                            """.format(start_dt=self.last_batch_dt, end_dt=self.new_batch_dt))
               )

        sku = (sku.join(gas.select('bc').distinct(),
                        gas['bc'] == sku['bonuscode'],
                        'left')
               .filter(gas['bc'].isNull())
               )

        product = self.ctp_product_dim

        col_lst = ['bonuscode', #'ruledescription',  # 'rulestart', 'ruleend',
                   'bonusstatus', 'description', #'shortdesc',
                   'bonusstart', 'bonusend',
                   'product_number', 'DIVISION_CD', 'LOB_CD', 'CATEGORY_CD',
                   'SUBCATEGORY_CD', 'FINELINE_CD',
                   'BRAND_NAME', 'SUB_BRAND_NAME']

        gas_product = (product
                       .filter(col('product_number').isin([1, 2, 3, 4, 5, 11, 13, 21]))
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

    def get_epcl_sku_return_df(self, last_batch_ts, new_batch_ts, rebrand_sites_str):
        """
        updated logic for EPCL
        Find all return & exchange transactions from lms_transaction_summary, and get the return & exchange txns'
        item level information from the POS
        :return: All return & exchange txns found
        """

        find_rtn_ext_txns = (
            hc.sql(
                """
                select 
                    distinct cardnumber, originating_transnumber, transnumber, product_status, transdate
                from (
                    select cardnumber, originating_transnumber, transnumber, 'I' as product_status, 
                        from_unixtime(unix_timestamp(substr(regexp_replace(transdate, ' ',''), 1, 18),
                                'yyyy-MM-ddHH:mm:ss')) as transdate,
                        ROW_NUMBER() OVER(PARTITION BY cardnumber, originating_transnumber, transnumber
                                                ORDER BY transdate desc) as rn
                    from epsilon_lms_encrypted_raw.lms_transaction_summary
                    where partition_batch_ts between {start_ts} and {end_ts}
                    and transactiontype in ('Return', 'Exchange')
                    and banner in ('CTP', 'CIR')
                    and (epcl_profileid is not null and trim(epcl_profileid) <> '')
                    and storeid in ({rebrand_sites})
                ) as a
                where a.rn = 1
                """.format(start_ts=last_batch_ts, end_ts=new_batch_ts, rebrand_sites=rebrand_sites_str )
            )
        )
        find_rtn_ext_txns.createOrReplaceTempView("find_rtn_ext_txns_view")

        pos_rtn_ext_txns = (
            hc.sql(
                    """
                    select 
                        lms_transaction_id, 
                        product_num as product_number,
                        loyalty_card_number as loyalty_card_num,
                        transaction_unit_price_amt as netcost
                    from {CTP_RB_POS_DETAIL}
                    """.format(CTP_RB_POS_DETAIL=constants.CTP_RB_POS_DETAIL[env_code])
                # """.format(CTP_POS_STG_HASH=constants.CTP_POS_STG_HASH[env_code]) #once CTFS info is added - change to STG table
                )
            )
        pos_rtn_ext_txns.createOrReplaceTempView("pos_rtn_ext_txns_view")

        sku_return_df = (
            hc.sql(
                """
            select product_number as sku_num, 
                   cardnumber, 
                   originating_transnumber, transnumber,
                   product_status, transdate, 
                   netcost, 
                   1 as rownumber
            from find_rtn_ext_txns_view smy
            left join pos_rtn_ext_txns_view pos
            --on smy.transnumber = pos.lms_transaction_id
            ON SUBSTRING(smy.transnumber, 16, 28) = pos.lms_transaction_id
            """
            )
        )

        return sku_return_df

    def lms_product_bought(self):

        print('last_batch_ts >= epcl switch date, therefore run EPCL logic')
        epcl_start_ts, epcl_end_ts = self.last_batch_ts, self.new_batch_ts
        rebrand_sites_str = self.rebrand_sites_str

        w = Window.partitionBy('transnumber', 'cardnumber').orderBy('orig_transdate')

        sku_purchase_df = (hc.sql("""
                                 select 
                                    cardnumber, 
                                    originating_transnumber, 
                                    transnumber, 
                                    product_status, 
                                    netcost,
                                    FROM_UNIXTIME(UNIX_TIMESTAMP(SUBSTR(REGEXP_REPLACE(transdate, ' ', ''), 1, 18), 'yyyy-MM-ddHH:mm:ss')) AS transdate,
                                    cast(regexp_replace(coalesce(split(trim(sku), '_')[1], trim(sku)), '^0+','') as bigint) as sku_num, 
                                    ROW_NUMBER() OVER (PARTITION BY transnumber, sku, linenumber ORDER BY transdate asc) as rownumber 
                                 from epsilon_lms_encrypted_raw.lms_transaction_detail
                                 where partition_batch_ts between {start_ts} and {end_ts}
                                     and to_date(substr(transdate, 1, 10)) >= "{last_batch_dt}"
                                     and to_date(substr(transdate, 1, 10)) <= "{new_batch_dt}"
                                     and record_type = 2
                                     and transnumber = originating_transnumber
                                     and substr(transnumber, 1,3) in ('CTP','CIR') """
                                  .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                          last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt))
                           .filter(col('rownumber') == lit(1))
                           # .filter(col('product_status') == lit('A')) -- not implemented on iHUB
                           )

        sku_return_df = self.get_epcl_sku_return_df(epcl_start_ts, epcl_end_ts, rebrand_sites_str)

        sku_df = (
                sku_purchase_df
                  .unionByName(sku_return_df)
                  .withColumn('orig_transdate',
                              to_timestamp(split(col("transdate"), '\.').getItem(0),
                                           "yyyy-MM-ddHH:mm:ss"))
                  .withColumn('banner', lit('CTP'))
                  .withColumn("transaction_date", first('orig_transdate').over(w))
                  .select('sku_num', 'banner', 'cardnumber', 'originating_transnumber', 'transnumber',
                          'product_status', 'transaction_date')
                  .distinct()
                  )

        bonus_ref = self.bonus_reference

        # print('bonus reference record count: ')
        # print(bonus_ref.count())

        col_lst = bonus_ref.columns + ['sku_num', 'cardnumber', 'originating_transnumber', 'transnumber', 'product_status', 'transaction_date']

        bonus_sku = (sku_df.join(broadcast(bonus_ref),
                                 sku_df['sku_num'] == bonus_ref['product_number'])
                     .filter((sku_df['transaction_date'] >= bonus_ref['bonusstart']))
                     .filter((sku_df['transaction_date'] <= bonus_ref['bonusend']))
                     .select(col_lst)
                     # .repartition(220, ['originating_transnumber', 'bonuscode', 'transaction_date'])
                     )

        return bonus_sku

    def lms_product_issuance(self):  # :to all loyalty transactions
        """
        the point of this step is to read in point_issuance at a transaction X bonus_code level from epsilon_lms_encrypted_raw.lms_point_detail,
        and join it with the output from a previous step product_bonus_code_mapping

        :return: a dataframe at a bonus_code X product X transction level for all ctp loyalty transactions
        """

        bonus_sku = self.lms_product_bought().drop('banner')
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
                                        and substring(transnumber, 1, 3) in ('CTP' ,'CIR')
                                        and cast(storeid as int) != 2100
                                        and storeid in ({rebrand_sites})
                                   order by banner, cardnumber, pointdate 
                                   ) a
                               group by storeid, 
                                   cardnumber,
                                   originating_transnumber, 
                                   bonuscode
                               """
                            .format(start_ts=self.last_batch_ts, end_ts=self.new_batch_ts,
                                    last_batch_dt=self.last_batch_dt, new_batch_dt=self.new_batch_dt
                                    ,rebrand_sites=self.rebrand_sites_str))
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
                     )  # this is at transaction X bonus code level

        col_lst = bonus_sku.columns + [
            # 'originating_transnumber',
                                 'earnedonvalue',
                                 'loyaltycurrency',
                                 'loyaltycurrency_redeemed',
                                 'transaction_datetime',
                                 'transactiontype'
                                 ]

        lms_product_issuance = (point_dtl  # this is at originating_transnumber X bonus_code level
                                .join(bonus_sku,  # this is at originating_transnumber X product level X bosnus_code
                                      [bonus_sku['originating_transnumber'] == point_dtl['originating_transnumber'],
                                       bonus_sku['bonuscode'] == point_dtl['bonuscode'],
                                       bonus_sku['transaction_date'] == point_dtl['transaction_date']],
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
                                .select(col_lst)
                                )

        return lms_product_issuance

    def get_not_earn_lms_txn(self):

        not_earn_lms_txn = (hc.sql("""
            select * 
            from {tbl}
            where txn_banner IN ('CTP','CIR')
        """.format(tbl=constants.NOT_EARN_LMS_TXN[env_code])
        )
        )
        return not_earn_lms_txn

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

        start_dt_str = self.last_batch_ts[:8]
        end_dt_str = self.new_batch_ts[:8]

        ctp_pos_detail = (hc.sql("""
                    select 
                        banner,
                        p_banner,
                        store_num,
                        pos_transaction_id,
                        register_num,
                        CAST(transaction_date AS STRING) AS transaction_date,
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
                        posttax_sales,
                        sales,
                        cost,
                        gas_flag,
                        deal_num,
                        deal_year,
                        ticket_unit_price_amt, 
                        regular_unit_price_amt,
                        transaction_unit_price_amt,
                        store_name,
                        store_province,
                        store_city,
                        store_status,
                        store_postal_code,
                        store_fsa,
                        loyalty_card_number,
                        --, ctfs_banner,
                        --ctfs_trans_dt,
                        --cia_store_num,
                        --auth_id_rsp,
                        --ctfs_seq_num,
                         Null as tokens,
                         Null as lms_transaction_hash_ctfs                
                    from {tbl}
                    where CAST(transaction_date AS STRING) between '{start_dt}' and '{end_dt}'
                    """.format(start_dt=start_dt_str,
                               end_dt=end_dt_str,
                               tbl=constants.CTP_RB_POS_DETAIL[env_code])
                    ))
        ctp_pos_detail = ctp_pos_detail.withColumn('transaction_date',
                                                   date_format(to_date(col('transaction_date'), 'yyyyMMdd'),
                                                               'yyyy-MM-dd'))

        return ctp_pos_detail

    def get_survivor(self, pos_detail):
        survivor_mapping = hc.sql(
            """
            select distinct victim, survivor
            from bw_customer_analytics_preprod.prd_loyalty_card_survivor_mapping
            lateral view explode(victim_array) tmp as victim
            where survivor is not null
              and survivor <> victim -- there are records that has same victim and survivor, will result in duplication
            """
        )

        pos_detail = (
            pos_detail.join(
                survivor_mapping,
                pos_detail['loyalty_card_number'] == survivor_mapping['victim'],
                'left'
            ).withColumn('survivor_card_num', col('survivor'))
            .drop(survivor_mapping['victim'])
        )

        return pos_detail

    def ctp_product_issuance(self):

        product = self.ctp_product_dim

        w = Window.partitionBy('lms_transaction_id', 'transaction_date','loyalty_card_number')

        ctp_detail = (
            self.ctp_pos_detail.withColumn('total_sales',
                                  when((abs(round(sum(col('posttax_sales')).over(w), 2)) > lit(0.01)),
                                       round(sum(col('posttax_sales')).over(w), 2))
                                  .otherwise(lit(0)))
                      .withColumn('weight', when((col('total_sales') == lit(0)), lit(0))
                                  .otherwise(round((col('posttax_sales') / col('total_sales')), 6))
                                  )
                      .drop('total_sales')
                      .withColumn('dummy_product_number', lit(9999999))
                      )

        ctp_cols = ctp_detail.columns + ['DIVISION_CD', 'LOB_CD', 'SUB_LOB_CD', 'CATEGORY_CD', 'SUBCATEGORY_CD',
                                         'FINELINE_CD', 'BRAND_NAME', 'SUB_BRAND_NAME', 'digital_product_p_code']

        ctp = (ctp_detail.join(broadcast(product), ctp_detail['product_num'] == product['product_number'], 'left')
               .drop(product['product_number'])
               .select(ctp_cols)
               .repartition(880, ['lms_transaction_id', 'product_num', 'transaction_date'])
               )

        lms = (self.lms_product_issuance
               .repartition(880, ["cardnumber", 'originating_transnumber', 'product_number', 'transaction_date'])
               )

        # to get product specific bonus and aggregate issuance at product level
        lms_product = (lms.filter(lms['product_number'] != lit(9999999))
                       .withColumn('product_bonuscode_detail_exploded',
                                   create_map(lit('bonuscode'), col('bonuscode'),
                                              lit('loyaltycurrency_earned'), col('loyaltycurrency'),
                                              lit('earnedonvalue'), col('earnedonvalue'),
                                              lit('description'),
                                              col('description')))  # this creates an array of map type
                       # .withColumn('tmp_earn_points_flag', lit('Y'))
                       .withColumn("lmsid", substring(col("originating_transnumber"), 16, 28))
                       .withColumn(
                                "transaction_date",
                                to_date(
                                    concat_ws("-",
                                              substring(col("originating_transnumber"), -8, 4),
                                              substring(col("originating_transnumber"), -4, 2),
                                              substring(col("originating_transnumber"), -2, 2)
                                              ),
                                    "yyyy-MM-dd"
                                )
                            )
                       .select('originating_transnumber', 'cardnumber', 'product_number', 'transaction_date',
                               'transactiontype', 'product_bonuscode_detail_exploded',"lmsid"
                               # , 'tmp_earn_points_flag'
                               )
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
                     # .withColumn('tmp_earn_points_flag', lit('Y'))
                     .withColumn("lmsid", substring(col("originating_transnumber"), 16, 28))
                     .withColumn("tmp_banner", substring(col("originating_transnumber"), 1, 3))
                     .withColumn(
                            "transaction_date",
                            to_date(
                                concat_ws("-",
                                          substring(col("originating_transnumber"), -8, 4),
                                          substring(col("originating_transnumber"), -4, 2),
                                          substring(col("originating_transnumber"), -2, 2)
                                          ),
                                "yyyy-MM-dd"
                            ))
                     .select("originating_transnumber", "cardnumber", "product_number", "transaction_date",
                             "transactiontype", "other_bonuscode_detail_exploded", "lmsid", "tmp_banner")
                     )

        w = Window.partitionBy('lms_transaction_id', 'transaction_date', 'bonuscode','cardnumber')

        ctp = self.get_survivor(ctp)

        ctp_product_issuance = (ctp.join(lms_product,
                                         [ctp['lms_transaction_id'] == lms_product['lmsid'],
                                          ctp['product_num'] == lms_product['product_number'],
                                          ctp['transaction_date'] == lms_product['transaction_date'],
                                          # ctp['loyalty_card_number'] == lms_product['cardnumber']
                                          ((ctp['loyalty_card_number'] == lms_product['cardnumber']) |
                                           (ctp['survivor_card_num'] == lms_product['cardnumber']))
                                          ],
                                         'inner')
                            .drop(lms_product['product_number'])
                            .drop(lms_product['transaction_date'])
                            .withColumn('bonuscode',
                                        lms_product['product_bonuscode_detail_exploded'].getItem('bonuscode'))
                            .withColumn('earned_weight',
                                        when(lms_product['product_bonuscode_detail_exploded'].getItem(
                                            'earnedonvalue') > lit(0),
                                             (ctp['posttax_sales'] / lms_product[
                                                 'product_bonuscode_detail_exploded'].getItem('earnedonvalue')))
                                        .otherwise(ctp['posttax_sales'] / sum(ctp['posttax_sales']).over(w))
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
                            .withColumn("tmp_banner1", substring(lms_product["originating_transnumber"], 1, 3))
                            # .withColumn('earn_points_flag_product',
                            #             when(lms_product['tmp_earn_points_flag'] == lit('Y'),
                            #                  lms_product['tmp_earn_points_flag'])
                            #             .otherwise(lit('N')))
                            .select(ctp['lms_transaction_id'].alias('lms_transaction_id1'),
                                    lms_product["originating_transnumber"].alias("originating_transnumber1"),
                                    col("tmp_banner1"),
                                    ctp['product_num'].alias('product_number1'),
                                    ctp['transaction_date'].alias('transaction_date1'),
                                    lms_product['cardnumber'].alias('cardnumber1'),
                                    lms_product["transactiontype"].alias("transactiontype1"),
                                    col('product_bonuscode_detail_updated')
                                    # ,
                                    # col('earn_points_flag_product')
                                    )
                            .groupBy('lms_transaction_id1',"originating_transnumber1","tmp_banner1",
                                     'product_number1',
                                     'transaction_date1',
                                     'cardnumber1','transactiontype1'
                                     # 'earn_points_flag_product'
                                     )
                            .agg(
                                collect_list(col("product_bonuscode_detail_updated")).alias("product_bonuscode_detail"),
                                sum(col("product_bonuscode_detail_updated").getItem("loyaltycurrency_earned")).alias(
                                    "product_loyaltycurrency_earned")
                            )
                            )
        col_other = ctp.columns + ['cardnumber', 'other_bonuscode_detail_updated', 'transactiontype',
                                                       # 'earn_points_flag_other'
                                    "lmsid", "tmp_banner"]
        col_other1 = ctp.columns + ["cardnumber","lmsid", "transactiontype", "tmp_banner"
                                                                             # 'earn_points_flag_other'
                                    ]

        ctp_other_issuance = (ctp.join(lms_other,
                                       [ctp['lms_transaction_id'] == lms_other['lmsid'],
                                        ctp['dummy_product_number'] == lms_other['product_number'],
                                        ctp['transaction_date'] == lms_other['transaction_date'],
                                        # ctp['loyalty_card_number'] == lms_other['cardnumber']
                                        ((ctp['loyalty_card_number'] == lms_other['cardnumber']) |
                                         (ctp['survivor_card_num'] == lms_other['cardnumber']))
                                        ],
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
                              # .withColumn('earn_points_flag_other',
                              #             when(lms_other['tmp_earn_points_flag'] == lit('Y'),
                              #                  lms_other['tmp_earn_points_flag'])
                              #             .otherwise(lit('N')))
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
        lms_account_dim = self.get_lms_account_dim()

        ctp_issuance = (ctp_other_issuance
                        .join(ctp_product_issuance,
                              [ctp_other_issuance['lms_transaction_id'] == ctp_product_issuance['lms_transaction_id1'],
                               ctp_other_issuance['product_num'] == ctp_product_issuance['product_number1'],
                               ctp_other_issuance['transaction_date'] == ctp_product_issuance['transaction_date1'],
                               # ctp_other_issuance['loyalty_card_number'] == ctp_product_issuance['cardnumber1']
                               ((ctp_other_issuance['loyalty_card_number'] == ctp_product_issuance['cardnumber1']) |
                                (ctp_other_issuance['survivor_card_num'] == ctp_product_issuance['cardnumber1']))
                               ],
                              'left')
                        .withColumn('total_loyaltycurrency_earned',
                                    coalesce(col('other_loyaltycurrency_earned'), lit(0))
                                    + coalesce(col('product_loyaltycurrency_earned'), lit(0))
                                    )
                        .withColumn("p_trans_dateid",
                                    (regexp_replace(col("transaction_date"), '\-', '').substr(1, 8)))
                        .filter(col('transaction_date') >= to_date(lit(self.last_batch_dt)))
                        .withColumnRenamed('product_num', 'product_number')
                        .withColumn("tmp",coalesce(ctp_product_issuance["cardnumber1"], ctp_other_issuance["loyalty_card_number"]))
                        .withColumn("transactiontype2",coalesce(ctp_product_issuance["transactiontype1"], ctp_other_issuance["transactiontype"]))
                        .drop(ctp_other_issuance["transactiontype"])
                        .withColumnRenamed("transactiontype2", "transactiontype")
                        .withColumn("loyalty_card_num", col('loyalty_card_number'))
                        # .withColumn("loyalty_card_num", max("tmp").over(w))
                        .join(lms_account_dim,
                              [col('loyalty_card_number') == lms_account_dim['cardnumber']],
                              'left')
                        .withColumn('coupon_flag', lit(None).cast(StringType()))
                        .withColumn("coupon_details", lit(None).cast(ArrayType(MapType(StringType(), StringType()))))
                        .withColumn('gift_card_redeem_flag', lit(None).cast(StringType()))
                        .withColumn("gift_card_redeem_details",lit(None).cast(ArrayType(MapType(StringType(), StringType()))))
                        .withColumn('gift_card_purchase_flag', lit(None).cast(StringType()))
                        .withColumn("gift_card_purchase_details",lit(None).cast(ArrayType(MapType(StringType(), StringType()))))
                        )

        banner_mapping = self.banner_mapping

        # Join detail with banner_mapping on storeid and txn_date
        detail = (
            ctp_issuance.join(
                banner_mapping,
                [
                    ctp_issuance["store_num"] == banner_mapping["storeid"],
                    ctp_issuance["transaction_date"] == banner_mapping["txn_date"]
                ]
                , "left"
            )
        )
        # Update lms_transaction_id2 construction with joined banner column
        detail = (
            detail
            .withColumn(
                "lms_transaction_id2",
                concat(
                    coalesce(col("txn_banner"), lit("CTP")),
                    substring(col("lms_transaction_id"), 1, 6),  # First 6 digits POS lms_transaction_id
                    substring(col("p_trans_dateid"), 3, 6),  # YYMMDD
                    col("lms_transaction_id")  # Original POS lms_transaction_id
                )
            )
            .drop("lms_transaction_id")
            .withColumnRenamed("lms_transaction_id2", "lms_transaction_id")
            .withColumn(
                'loyalty_flag',
                when(col("loyalty_card_number").isNotNull(), lit('Y')).otherwise(lit('N'))
                # when(coalesce(product_issuance_df["cardnumber1"], other_issuance_df["cardnumber"]).isNotNull(), lit('Y')).otherwise(lit('N'))
            )
            .select(*self.col_list)
        )

        return detail

if __name__ == '__main__':
    start_time = time.time()
    conf = SparkConf()
    conf.setAppName("step6_ctp_rb_product_issuance")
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

    conf.set("spark.port.maxRetries", "50")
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

    constants = CiaTransDetailConfig(env=env_code)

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

    tbl_path = '{path}{tbl}{suf}'.format(path=constants.HDFS_PATH[env_code], tbl=tblname, suf=suffix)
    print(tbl_path)

    (ctp_product_issuance
     .repartition('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .write.mode(mode)
     .partitionBy('p_banner', 'p_trans_monthid', 'p_trans_dateid')
     .option("maxRecordsPerFile", 1000000)
     .parquet(tbl_path))

    sc.stop()
    print("--- %s seconds after sc.stop()---" % (time.time() - start_time))

# ongoing:
# spark-submit --master yarn /home/kanika.deepakparikh/workstation/dev/prd_cia_trans_detail/app/extractor/step_4g_ctp_rb_prdt_issuance.py O 20250401000000 20 250 qat