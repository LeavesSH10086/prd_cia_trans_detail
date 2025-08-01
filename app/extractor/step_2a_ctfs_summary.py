"""
TEST:
spark-submit --master yarn /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_2a_ctfs_summary.py 20231205000000 False 35 250 qat

"""
import sys, os

sys.path.append(os.getcwd())

from pyspark import SparkConf, SparkContext

from pyspark.sql import HiveContext, SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta
# import constants
# import utils
from pyspark.sql.types import StringType, IntegerType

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



class BuildMarksCarTransSummary:
    def __init__(self,  last_batch_ts):
        self.last_batch_ts = last_batch_ts
        self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-'+ str(last_batch_ts)[6:8]
        self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
        self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

    def marks_car_trans(self):
        """
        ctfs_banner == ctfs_banner
        ctfs_trans_dt == transaction_date
        store_num ==  store_num
        ctfs_ref8 : if store_num == 6344 then array_contains(ecomm_order_id,ctfs_ref8); else array_contains(pos_transaction_id,ctfs_ref8)
        :return:
        """

        marks_tmp = (hc.sql("""select 'MRK' as ctfs_banner,
                            to_date(concat(substr(trandate,1,4), '-',substr(trandate,5,2), '-',substr(trandate,7,2))) as ctfs_trans_dt,
                            case when tender_type in ('OMC','OMX') then 'Base'
                                        when tender_type in ('OMJ','OMY') then 'World'
                                        when tender_type in ('OMZ') then 'World Elite'
                                        when tender_type in ('OMP') then 'Gas Advantage'
                                        when tender_type = 'V' then 'Visa'
                                        when tender_type = 'M' then 'MasterCard'
                                        when tender_type in ('D', 'DBT') then 'Debit'
                                        else 'Other' end as ctfs_tender_type,
                            transtype as ctfs_transtype,
                            case when transtype = 'DEFERRED SALE RETURN' or transtype = 'REFUND' then tranamount*-1
                                    else tranamount
                                 end as ctfs_amount,
                            retrieval_reference_nr,
                            case when cast(trim(plan_id) as int) > 0 then 'Y' else 'N' end as ISF_flag,
                            stor_nbr as ctfs_store_num,
                            case when cast(substr(trim(retrieval_reference_nr), 2, 3) as int) = 0 then 6344
                                 else cast(substr(trim(retrieval_reference_nr), 2, 3) as int)
                                 end as cia_store_num,
                            case when (trim(stor_nbr) ='M344') then cast(hybris_order_nbr as string)
                                else 'NA'
                                end as hybris_order_nbr,
                            case when trim(stor_nbr) ='M344' then 'NA'
                                else cast(cast(substr(trim(retrieval_reference_nr), 5, 8) as bigint) as string) end as pos_trans_num,
                            token,
                            cust_id as ctfs_cust_id,
                            acct_id as ctfs_acct_id,
                            lms_transaction_id,
                            ROW_NUMBER() OVER (PARTITION BY  retrieval_reference_nr, stor_nbr, cust_id, acct_id, trandate, token ORDER BY partition_batch_ts desc) as rownumber,
                            ROW_NUMBER() OVER (PARTITION BY  hybris_order_nbr, cust_id, acct_id, trandate, token ORDER BY trantime desc) as ecomm_rn
                        from
                            ctfs_acxiom_encrypted_raw.mrk_car_trans
                        where cast(trandate as int) >= cast(substr('{last_batch_ts}', 1, 8) as int)
                        and cast(trandate as int) <= cast(substr('{new_batch_ts}', 1, 8) as int)
                        and partition_batch_ts >= {last_batch_ts} 
                        and partition_batch_ts <= {new_batch_ts}
                        and tranamount !=0
                                        """
                            .format(last_batch_ts=self.last_batch_ts,
                                    new_batch_ts=self.new_batch_ts))
                     .filter(col('rownumber') == lit(1))
                     .filter(~((col('hybris_order_nbr') != lit('NA')) & ~(col('ecomm_rn') == lit(1))))
                     )

        marks = (marks_tmp
                 .withColumn('tender_detail',
                             create_map(
                                 lit('ctfs_tender_type'), col('ctfs_tender_type'),
                                 lit('ctfs_transtype'), col('ctfs_transtype'),
                                 lit('token'), col('token'),
                                 lit('ctfs_amount'), col('ctfs_amount'),
                                 lit('ISF_flag'), col('ISF_flag'),
                                 lit('ctfs_cust_id'), col('ctfs_cust_id'),
                                 lit('ctfs_acct_id'), col('ctfs_acct_id')
                             )
                             )
                 .select('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr', 'ctfs_transtype',
                         'hybris_order_nbr', 'pos_trans_num', 'ctfs_store_num', 'tender_detail', 'ISF_flag', 'token',
                         'lms_transaction_id')
                 .groupBy('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr',
                          'lms_transaction_id',
                          'ctfs_transtype', 'hybris_order_nbr', 'pos_trans_num', 'ctfs_store_num')
                 .agg(collect_list('tender_detail').alias('tender_details'),
                      max('ISF_flag').alias('ISF_flag'),
                      collect_set('token').alias('tokens')
                      )
                 )

        return marks


class BuildFGLCarTransSummary:
    def __init__(self,  last_batch_ts):
        self.last_batch_ts = last_batch_ts
        self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-'+ str(last_batch_ts)[6:8]
        self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
        self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

    def fgl_car_trans(self):
        """
        2022-06-02: Add PHL logic for all ctfs :
            spc_car_trans only has 6997 for PHL ecomm
        ctfs_banner == ctfs_banner
        ctfs_trans_dt == transaction_date
        cia_store_num ==  store_num
        ctfs_ref8 : if store_num in 484 or 494 then array_contains(ecomm_order_id,ctfs_ref8);
        ctfs_ref3 == registor_no
        ctfs_ref5 == pos_transaction_id
        :return:
        """

        spc_tmp = (hc.sql("""select case when cast(trim(stor_nbr) as string) = '6997' then 'PHL'
                                            when cast(trim(stor_nbr) as string) = '0484' then 'ATM'
                                            else 'SPC' end as ctfs_banner,
                                            to_date(concat(substr(trandate,1,4), '-',substr(trandate,5,2), '-',substr(trandate,7,2))) as ctfs_trans_dt,
                                            case when tender_type = 'OML' then 'Options Low Limit'
                                                    when tender_type in ('OMG') then 'Options Gold Mastercard'
                                                    when tender_type in ('OMC','OMX') then 'Options Base MasterCard'
                                                    when tender_type in ('OMJ','OMY') then 'Triangle World MasterCard'
                                                    when tender_type in ('OMZ') then 'Triangle World Elite MasterCard'
                                                    when tender_type in ('OMP') then 'Gas Advantage MasterCard'
                                                    when tender_type in ('OMR') then 'Cash Advantage MasterCard'
                                                    when tender_type in ('OMA') then 'FGL MasterCard'
                                                    when tender_type in ('OVC') then 'Options Visa Card'
                                                    when tender_type in ('OVCG') then 'Options Visa Card Gold'
                                                    when tender_type = 'V' then 'Visa'
                                                    when tender_type = 'M' then 'MasterCard'
                                                    when tender_type in ('D', 'DBT') then 'Debit'
                                                    when tender_type = 'A' then 'Amex'
                                                    when tender_type = 'R' then 'Retail'
                                                    else 'Other' end as ctfs_tender_type,
                                            transtype as ctfs_transtype,
                                            case when transtype = 'DEFERRED SALE RETURN' or transtype = 'REFUND' then tranamount*-1
                                                    else tranamount
                                                 end as ctfs_amount,
                                            retrieval_reference_nr,
                                            case when cast(trim(plan_id) as int) > 0 then 'Y' else 'N' end as ISF_flag,
                                            cast(stor_nbr as int) as cia_store_num,
                                            case
                                            when cast(substr(trim(retrieval_reference_nr), 1, 4) as int) = 0 and cast(trim(stor_nbr) as string) = '6997' then 6997
                                            when cast(substr(trim(retrieval_reference_nr), 1, 4) as int) = 0 and cast(trim(stor_nbr) as string) <> '6997' then 494
                                                    else cast(substr(trim(retrieval_reference_nr), 1, 4) as int)
                                                    end as ctfs_store_num,
                                            case when cast(trim(stor_nbr) as int) in (484,494) then cast(hybris_order_nbr as string)
                                                else 'NA'
                                            end as hybris_order_nbr,
                                            cast(cast(substr(trim(retrieval_reference_nr), 5, 3) as int) as string) as ctfs_register_no, -- last 3 digits of register_no
                                            cast(cast(substr(trim(retrieval_reference_nr), 8, 5) as int) as string)  as ctfs_tran_no,  -- last 5 digits of transaction_no
                                            token,
                                            cust_id as ctfs_cust_id,
                                            acct_id as ctfs_acct_id,
                                            ROW_NUMBER() OVER (PARTITION BY  retrieval_reference_nr, stor_nbr, cust_id, acct_id, trandate, token ORDER BY partition_batch_ts desc) as rownumber,
                                            ROW_NUMBER() OVER (PARTITION BY  hybris_order_nbr, cust_id, acct_id, trandate, token ORDER BY trantime desc) as ecomm_rn
                                        from
                                            ctfs_acxiom_encrypted_raw.spc_car_trans
                                        where cast(trandate as int) >= cast(substr('{last_batch_ts}', 1, 8) as int)
                                        and cast(trandate as int) <= cast(substr('{new_batch_ts}', 1, 8) as int)
                                        and partition_batch_ts >= {last_batch_ts}
                                        and partition_batch_ts <= {new_batch_ts}
                                        and tranamount !=0 
                                        """
                          .format(last_batch_ts=self.last_batch_ts,
                                  new_batch_ts=self.new_batch_ts))
                   .filter(col('rownumber') == lit(1))
                   .filter(~(
                (col('hybris_order_nbr') != lit('NA')) & ~(col('ecomm_rn') == lit(1))
        ))
                   )

        atm_tmp = (hc.sql("""select 'ATM' as ctfs_banner,
                                            to_date(concat(substr(trandate,1,4), '-',substr(trandate,5,2), '-',substr(trandate,7,2))) as ctfs_trans_dt,
                                            case when tender_type = 'OML' then 'Options Low Limit'
                                                    when tender_type in ('OMG') then 'Options Gold Mastercard'
                                                    when tender_type in ('OMC','OMX') then 'Options Base MasterCard'
                                                    when tender_type in ('OMJ','OMY') then 'Triangle World MasterCard'
                                                    when tender_type in ('OMZ') then 'Triangle World Elite MasterCard'
                                                    when tender_type in ('OMP') then 'Gas Advantage MasterCard'
                                                    when tender_type in ('OMR') then 'Cash Advantage MasterCard'
                                                    when tender_type in ('OMA') then 'FGL MasterCard'
                                                    when tender_type in ('OVC') then 'Options Visa Card'
                                                    when tender_type in ('OVCG') then 'Options Visa Card Gold'
                                                    when tender_type = 'V' then 'Visa'
                                                    when tender_type = 'M' then 'MasterCard'
                                                    when tender_type in ('D', 'DBT') then 'Debit'
                                                    when tender_type = 'A' then 'Amex'
                                                    when tender_type = 'R' then 'Retail'
                                                    else 'Other' end as ctfs_tender_type,
                                            transtype as ctfs_transtype,
                                            case when transtype = 'DEFERRED SALE RETURN' or transtype = 'REFUND' then tranamount*-1
                                                    else tranamount
                                                 end as ctfs_amount,
                                            retrieval_reference_nr,
                                            case when cast(trim(plan_id) as int) > 0 then 'Y' else 'N' end as ISF_flag,
                                            cast(stor_nbr as int) as cia_store_num,
                                            case when cast(substr(trim(retrieval_reference_nr), 1, 4) as int) = 0 then 484
                                                    else cast(substr(trim(retrieval_reference_nr), 1, 4) as int)
                                                    end as ctfs_store_num,
                                            case when cast(trim(stor_nbr) as int) in (484,494) then cast(hybris_order_nbr as string)
                                                else 'NA'
                                            end as hybris_order_nbr,
                                            cast(cast(substr(trim(retrieval_reference_nr), 5, 3) as int) as string) as ctfs_register_no, -- last 3 digits of register_no
                                            cast(cast(substr(trim(retrieval_reference_nr), 8, 5) as int) as string) as ctfs_tran_no,  -- last 5 digits of transaction_no
                                            token,
                                            cust_id as ctfs_cust_id,
                                            acct_id as ctfs_acct_id,
                                            ROW_NUMBER() OVER (PARTITION BY  retrieval_reference_nr, stor_nbr, cust_id, acct_id, trandate, token ORDER BY partition_batch_ts desc) as rownumber,
                                            ROW_NUMBER() OVER (PARTITION BY  hybris_order_nbr, cust_id, acct_id, trandate, token ORDER BY trantime desc) as ecomm_rn
                                        from
                                            ctfs_acxiom_encrypted_raw.atm_car_trans
                                        where cast(trandate as int) >= cast(substr('{last_batch_ts}', 1, 8) as int)
                                        and cast(trandate as int) <= cast(substr('{new_batch_ts}', 1, 8) as int)
                                        and partition_batch_ts >= {last_batch_ts}
                                        and partition_batch_ts <= {new_batch_ts}
                                        and tranamount !=0
                                        """
                          .format(last_batch_ts=self.last_batch_ts,
                                  new_batch_ts=self.new_batch_ts))
                   .filter(col('rownumber') == lit(1))
                   .filter(~((col('hybris_order_nbr') != lit('NA')) & ~(col('ecomm_rn') == lit(1))))
                   )

        fgl_tmp = (atm_tmp.unionByName(spc_tmp))

        fgl = (fgl_tmp
               .withColumn('tender_detail',
                           create_map(
                               lit('ctfs_tender_type'), col('ctfs_tender_type'),
                               lit('ctfs_transtype'), col('ctfs_transtype'),
                               lit('token'), col('token'),
                               lit('ctfs_amount'), col('ctfs_amount'),
                               lit('ISF_flag'), col('ISF_flag'),
                               lit('ctfs_cust_id'), col('ctfs_cust_id'),
                               lit('ctfs_acct_id'), col('ctfs_acct_id')
                           )
                           )
               .select('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr', 'hybris_order_nbr',
                       'ctfs_register_no', 'ctfs_tran_no', 'ctfs_store_num', 'tender_detail', 'ISF_flag',
                       'token')
               .groupBy('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr', 'hybris_order_nbr',
                        'ctfs_register_no', 'ctfs_tran_no', 'ctfs_store_num')
               .agg(collect_list('tender_detail').alias('tender_details'),
                    max('ISF_flag').alias('ISF_flag'),
                    collect_set('token').alias('tokens')
                    )
               )

        return fgl


class BuildFGLFranchiseCarTransSummary:
    """
    2022-06-02: Add PHL logic for all ctfs :
        PHL Instore transaction found in FGLF car trans table
    """
    def __init__(self, initial_load, last_batch_ts):
        self.launch_ts = 20190415000000
        self.launch_dt = '2019-04-15'
        if initial_load is True:
            self.last_batch_ts = self.launch_ts
            self.last_batch_dt = self.launch_dt
            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
            self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")
            # self.new_batch_ts = 20180920000000
            # self.new_batch_dt = "2018-09-15"
        else:
            self.last_batch_ts = last_batch_ts
            self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-'+ str(last_batch_ts)[6:8]
            self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
            self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

    def fglf_car_trans(self):

        fglf_tmp = (hc.sql("""select banner as ctfs_banner,
                                            to_date(concat(substr(trandate,1,4), '-',substr(trandate,5,2), '-',substr(trandate,7,2))) as ctfs_trans_dt,
                                            case when tender_type = 'OML' then 'Options Low Limit'
                                                    when tender_type in ('OMG') then 'Options Gold Mastercard'
                                                    when tender_type in ('OMC','OMX') then 'Options Base MasterCard'
                                                    when tender_type in ('OMJ','OMY') then 'Triangle World MasterCard'
                                                    when tender_type in ('OMZ') then 'Triangle World Elite MasterCard'
                                                    when tender_type in ('OMP') then 'Gas Advantage MasterCard'
                                                    when tender_type in ('OMR') then 'Cash Advantage MasterCard'
                                                    when tender_type in ('OMA') then 'FGL MasterCard'
                                                    when tender_type in ('OVC') then 'Options Visa Card'
                                                    when tender_type in ('OVCG') then 'Options Visa Card Gold'
                                                    when tender_type = 'V' then 'Visa'
                                                    when tender_type = 'M' then 'MasterCard'
                                                    when tender_type in ('D', 'DBT') then 'Debit'
                                                    when tender_type = 'A' then 'Amex'
                                                    when tender_type = 'R' then 'Retail'
                                                    else 'Other' end as ctfs_tender_type,
                                            transtype as ctfs_transtype,
                                            case when transtype = 'DEFERRED SALE RETURN' or transtype = 'REFUND' then tranamount*-1
                                                    else tranamount
                                                 end as ctfs_amount,
                                            retrieval_reference_nr,
                                            case when cast(trim(plan_id) as int) > 0 then 'Y' else 'N' end as ISF_flag,
                                            stor_nbr as ctfs_store_num,
                                            cast(substr(trim(retrieval_reference_nr), 1, 4) as int)  as cia_store_num, -- store_no
                                            cast(cast(substr(trim(retrieval_reference_nr), 5, 3) as int) as string) as ctfs_register_no, -- last 3 digits of register_no
                                            -- cast(cast(substr(trim(retrieval_reference_nr), 8, 5) as int) as string)  as ctfs_ref5,  -- last 5 digits of transaction_no
                                            lpad(cast(cast(substr(trim(retrieval_reference_nr), 8, 5) as int) as string), 5, '0')  as ctfs_tran_no, -- last 5 digits of transaction_no
                                            token,
                                            cust_id as ctfs_cust_id,
                                            acct_id as ctfs_acct_id,
                                            ROW_NUMBER() OVER (PARTITION BY  retrieval_reference_nr, stor_nbr, cust_id, acct_id, trandate, token ORDER BY partition_batch_ts desc, trantime desc) as rownumber
                                        from
                                            ctfs_acxiom_encrypted_raw.fglf_car_trans
                                        where cast(trandate as int) >= cast(substr('{last_batch_ts}', 1, 8) as int)
                                        and cast(trandate as int) <= cast(substr('{new_batch_ts}', 1, 8) as int)
                                        and partition_batch_ts >= {last_batch_ts}
                                        and partition_batch_ts <= {new_batch_ts}
                                        and tranamount !=0
                                        """
                           .format(last_batch_ts=self.last_batch_ts,
                                   new_batch_ts=self.new_batch_ts))
                    .filter(col('rownumber') == lit(1))
                    )

        fglf = (fglf_tmp
                .withColumn('tender_detail',
                            create_map(
                                lit('ctfs_tender_type'), col('ctfs_tender_type'),
                                lit('ctfs_transtype'), col('ctfs_transtype'),
                                lit('token'), col('token'),
                                lit('ctfs_amount'), col('ctfs_amount'),
                                lit('ISF_flag'), col('ISF_flag'),
                                lit('ctfs_cust_id'), col('ctfs_cust_id'),
                                lit('ctfs_acct_id'), col('ctfs_acct_id')
                            )
                            )
                .select('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr', 'ctfs_register_no',
                        'ctfs_tran_no', 'ctfs_store_num', 'tender_detail', 'ISF_flag', 'token')
                .groupBy('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr', 'ctfs_register_no',
                         'ctfs_tran_no', 'ctfs_store_num')
                .agg(collect_list('tender_detail').alias('tender_details'),
                     max('ISF_flag').alias('ISF_flag'),
                     collect_set('token').alias('tokens')
                     )
                )

        return fglf


class BuildCTPCarTransSummary:
    def __init__(self, last_batch_ts):
        self.last_batch_ts = last_batch_ts
        self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-'+ str(last_batch_ts)[6:8]
        self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
        self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")

    def ctp_car_trans(self):
        """
        ctfs_banner == p_banner
        ctfs_trans_dt == transaction_date
        store_num ==  store_num
        auth_id_rsp == auth_num
        ctfs_seq_num == ctfs_sequence_number

        :return:
        """

        ctp_tmp = (hc.sql("""select case when trim(site_nbr) = '2100' then 'HUS' else 'CTP' end as ctfs_banner,
                                            to_date(concat(substr(trandate,1,4), '-',substr(trandate,5,2), '-',substr(trandate,7,2))) as ctfs_trans_dt,
                                            cast(trim(site_nbr) as int) as cia_store_num,
                                            trim(terminal_id) as terminal_id,                   -- ie. 0501 where 1 is the terminal_number in bt9000
                                            trim(auth_id_rsp) as auth_id_rsp,         --auth_num in bt9000
                                            cast(trim(tran_nr) as int) as ctfs_seq_num, --ctfs_seq_num in bt9000
                                            case when tender_type = 'OML' then 'Options Low Limit'
                                                    when tender_type in ('OMG') then 'Options Gold Mastercard'
                                                    when tender_type in ('OMC','OMX') then 'Options Base MasterCard'
                                                    when tender_type in ('OMJ','OMY') then 'Triangle World MasterCard'
                                                    when tender_type in ('OMZ') then 'Triangle World Elite MasterCard'
                                                    when tender_type in ('OMP') then 'Gas Advantage MasterCard'
                                                    when tender_type in ('OMR') then 'Cash Advantage MasterCard'
                                                    when tender_type in ('OMA') then 'FGL MasterCard'
                                                    when tender_type in ('OVC') then 'Options Visa Card'
                                                    when tender_type in ('OVCG') then 'Options Visa Card Gold'
                                                    when tender_type = 'V' then 'Visa'
                                                    when tender_type = 'M' then 'MasterCard'
                                                    when tender_type in ('D', 'DBT') then 'Debit'
                                                    when tender_type = 'A' then 'Amex'
                                                    when tender_type = 'R' then 'Retail'
                                                    else 'Other' end as ctfs_tender_type,
                                            transtype as ctfs_transtype,
                                            case when transtype = 'DEFERRED SALE RETURN' or transtype = 'REFUND' then tranamount*-1
                                                    else tranamount
                                                 end as ctfs_amount,
                                            'N' as ISF_flag,
                                            token,
                                            cust_id as ctfs_cust_id,
                                            acct_id as ctfs_acct_id,
                                            ROW_NUMBER() OVER (PARTITION BY  site_nbr, terminal_id, auth_id_rsp, tran_nr, cust_id, acct_id, trandate, token ORDER BY partition_batch_ts desc) as rownumber
                                        from
                                            ctfs_acxiom_encrypted_raw.ctp_car_trans
                                        where partition_batch_ts >= cast(substr('{last_batch_ts}', 1, 8) as int)
                                        and cast(trandate as int) <= cast(substr('{new_batch_ts}', 1, 8) as int)
                                        and partition_batch_ts >= {last_batch_ts}
                                        and partition_batch_ts <= {new_batch_ts}
                                        and transtype != 'KIOSK VOID'
                                        and tranamount !=0
                                        """
                          .format(last_batch_ts=self.last_batch_ts,
                                  new_batch_ts=self.new_batch_ts))
                   .filter(col('rownumber') == lit(1))
                   )

        ctp = (ctp_tmp
               .withColumn('tender_detail',
                           create_map(
                               lit('ctfs_tender_type'), col('ctfs_tender_type'),
                               lit('ctfs_transtype'), col('ctfs_transtype'),
                               lit('token'), col('token'),
                               lit('ctfs_amount'), col('ctfs_amount'),
                               lit('ISF_flag'), col('ISF_flag'),
                               lit('ctfs_cust_id'), col('ctfs_cust_id'),
                               lit('ctfs_acct_id'), col('ctfs_acct_id')
                           )
                           )
               .select('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'terminal_id', 'auth_id_rsp', 'ctfs_seq_num',
                       'tender_detail', 'ISF_flag', 'token')
               .groupBy('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'terminal_id', 'auth_id_rsp', 'ctfs_seq_num')
               .agg(collect_list('tender_detail').alias('tender_details'),
                    max('ISF_flag').alias('ISF_flag'),
                    collect_set('token').alias('tokens')
                    )
               )

        return ctp


class BuildCTRCarTransSummary:
    def __init__(self, initial_load, last_batch_ts):
        self.last_batch_ts = last_batch_ts
        self.last_batch_dt = str(last_batch_ts)[:4] + '-' + str(last_batch_ts)[4:6] + '-'+ str(last_batch_ts)[6:8]
        self.new_batch_ts = str(datetime.now().strftime("%Y%m%d%H%M%S"))
        self.new_batch_dt = datetime.now().strftime("%Y-%m-%d")
        self.initial_load = initial_load
        self.party_city_store = self.party_city_store()

    def party_city_store(self):
        df = hc.sql("""
                          select distinct store_num from bw_customer_analytics_preprod.prd_store_lookup
                          where banner_cd = 'PTY'
                          order by store_num
                          """)

        party_city_store_number_list = df.select("store_num").collect()
        party_city_store_number_array = tuple([int(i.store_num) for i in party_city_store_number_list])
        return party_city_store_number_array

    # total 586 stores:
    def ctr_car_trans(self):
        """
        ctfs_banner == ctfs_banner
        ctfs_trans_dt == transaction_date
        store_num ==  store_num
        when hybris_order_nbr is not null:  array_contains(pos_transaction_id,hybris_order_nbr)
        when hybris_order_nbr is null: cashier_id == cashier_id
                                       register_id == register_id
        :return:
        """
        if self.initial_load is True:
            last_batch_ts = 20180501000000
            new_batch_ts = self.new_batch_ts

            # ctr_tmp = (hc.sql("""select 'CTR' as ctfs_banner,
            ctr_tmp = (hc.sql("""select case when cast(trim(store_num) as int) in {list} then 'PTY' else 'CTR' end as ctfs_banner,
                                transaction_date as ctfs_trans_dt,
                                cast(trim(store_num) as int) as cia_store_num,
                                case when trim(account_type_cd) = 'OML' then 'Options Low Limit'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OMG') then 'Options Gold Mastercard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OMC','OMX') then 'Options Base MasterCard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OMJ','OMY') then 'Triangle World MasterCard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OMZ') then 'Triangle World Elite MasterCard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OMP') then 'Gas Advantage MasterCard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OMR') then 'Cash Advantage MasterCard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OMA') then 'FGL MasterCard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OVC') then 'Options Visa Card'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('OVCG') then 'Options Visa Card Gold'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) = 'V' then 'Visa'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) = 'M' then 'MasterCard'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) in ('D', 'DBT') then 'Debit'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) = 'A' then 'Amex'
                                        when coalesce(TENDER_TYPE_CD,account_type_cd) = 'R' then 'Retail'
                                        when token_card_type_cd = 3 then 'Debit'
                                        when token_card_type_cd = 2 then 'Other Credit Card'
                                        else 'Other' end as ctfs_tender_type,
                                transaction_type as ctfs_transtype,
                                case when transaction_type = 'DEFERRED SALE RETURN' or transaction_type = 'REFUND' then tender_amt*-1
                                        else tender_amt
                                     end as ctfs_amount,
                                'NA' as retrieval_reference_nr,
                                case when isf_plan_num > 0 then 'Y' else 'N' end as ISF_flag,
                                cast(cash_register_seq_num as string) as ctfs_register_id,
                                cast(cashier_num as string) as ctfs_cashier_id,
                                trim(token_id) as token,
                                cast(customer_id as string) as ctfs_cust_id,
                                cast(account_id as string) as ctfs_acct_id,
                                'NA' as hybris_order_nbr
                            from
                                ctfs_acxiom_encrypted_raw.backfill_edw_ctr_sales_customer_extension
                            where transaction_date >= '2014-10-28'
                            and transaction_date <= '2018-04-30'
                            """.format(list=self.party_city_store)
                              )
                       )


            ctr_hist = (ctr_tmp
                        .withColumn('tender_detail',
                                    create_map(
                                        lit('ctfs_tender_type'), col('ctfs_tender_type'),
                                        lit('ctfs_transtype'), col('ctfs_transtype'),
                                        lit('token'), col('token'),
                                        lit('ctfs_amount'), col('ctfs_amount'),
                                        lit('ISF_flag'), col('ISF_flag'),
                                        lit('ctfs_cust_id'), col('ctfs_cust_id'),
                                        lit('ctfs_acct_id'), col('ctfs_acct_id')
                                    )
                                    )
                        .select('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr',
                                'ctfs_cashier_id', 'ctfs_register_id', 'hybris_order_nbr',
                                'tender_detail', 'ISF_flag', 'token')
                        .groupBy('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr',
                                 'ctfs_cashier_id', 'ctfs_register_id', 'hybris_order_nbr')
                        .agg(collect_list('tender_detail').alias('tender_details'),
                             max('ISF_flag').alias('ISF_flag'),
                             collect_set('token').alias('tokens')
                             )
                        )


        else:
            last_batch_ts = self.last_batch_ts
            new_batch_ts = self.new_batch_ts


        # ctr_tmp = (hc.sql("""select 'CTR' as ctfs_banner,
            ctr_tmp = (hc.sql("""select case when cast(trim(stor_nbr) as int) in {list} then 'PTY' else 'CTR' end as ctfs_banner,
                                                to_date(concat(substr(trandate,1,4), '-',substr(trandate,5,2), '-',substr(trandate,7,2))) as ctfs_trans_dt,
                                                cast(trim(stor_nbr) as int) as cia_store_num,
                                                case when tender_type = 'OML' then 'Options Low Limit'
                                                        when tender_type in ('OMG') then 'Options Gold Mastercard'
                                                        when tender_type in ('OMC','OMX') then 'Options Base MasterCard'
                                                        when tender_type in ('OMJ','OMY') then 'Triangle World MasterCard'
                                                        when tender_type in ('OMZ') then 'Triangle World Elite MasterCard'
                                                        when tender_type in ('OMP') then 'Gas Advantage MasterCard'
                                                        when tender_type in ('OMR') then 'Cash Advantage MasterCard'
                                                        when tender_type in ('OMA') then 'FGL MasterCard'
                                                        when tender_type in ('OVC') then 'Options Visa Card'
                                                        when tender_type in ('OVCG') then 'Options Visa Card Gold'
                                                        when tender_type = 'V' then 'Visa'
                                                        when tender_type = 'M' then 'MasterCard'
                                                        when tender_type in ('D', 'DBT') then 'Debit'
                                                        when tender_type = 'A' then 'Amex'
                                                        when tender_type = 'R' then 'Retail'
                                                        else 'Other' end as ctfs_tender_type,
                                                transtype as ctfs_transtype,
                                                case when transtype = 'DEFERRED SALE RETURN' or transtype = 'REFUND' then tranamount*-1
                                                        else tranamount
                                                     end as ctfs_amount,
                                                retrieval_reference_nr,
                                                case when cast(trim(plan_id) as int) > 0 then 'Y' else 'N' end as ISF_flag,
                                                cast(cast(substr(trim(retrieval_reference_nr), 9, 4) as int) as string) as ctfs_register_id,
                                                cast(cast(substr(trim(retrieval_reference_nr), 1, 8) as bigint) as string) as ctfs_cashier_id,
                                                token,
                                                cust_id as ctfs_cust_id,
                                                acct_id as ctfs_acct_id,
                                                cast(hybris_order_nbr as string) as hybris_order_nbr,
                                                ROW_NUMBER() OVER (PARTITION BY  retrieval_reference_nr, stor_nbr, cust_id, acct_id, trandate, token ORDER BY partition_batch_ts desc, trantime desc) as rownumber,
                                                ROW_NUMBER() OVER (PARTITION BY  hybris_order_nbr, cust_id, acct_id, trandate, token ORDER BY trantime desc) as ecomm_rn
                                            from
                                                ctfs_acxiom_encrypted_raw.ctr_car_trans
                                            where cast(trandate as int) >= cast(substr('{last_batch_ts}', 1, 8) as int)
                                            and cast(trandate as int) <= cast(substr('{new_batch_ts}', 1, 8) as int)
                                            and partition_batch_ts >= {last_batch_ts}
                                            and partition_batch_ts <= {new_batch_ts}
                                            and tranamount != 0
                                            """
                              .format(list=self.party_city_store,
                                      last_batch_ts=last_batch_ts,
                                      new_batch_ts=new_batch_ts))
                       .filter(col('rownumber') == lit(1))
                       .filter(~(col('hybris_order_nbr').isNotNull() & ~(col('ecomm_rn') == lit(1))))
                       )

        ctr = (ctr_tmp
               .withColumn('tender_detail',
                           create_map(
                               lit('ctfs_tender_type'), col('ctfs_tender_type'),
                               lit('ctfs_transtype'), col('ctfs_transtype'),
                               lit('token'), col('token'),
                               lit('ctfs_amount'), col('ctfs_amount'),
                               lit('ISF_flag'), col('ISF_flag'),
                               lit('ctfs_cust_id'), col('ctfs_cust_id'),
                               lit('ctfs_acct_id'), col('ctfs_acct_id')
                           )
                           )
               .select('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr', 'ctfs_cashier_id',
                       'ctfs_register_id', 'hybris_order_nbr', 'tender_detail', 'ISF_flag', 'token')
               .groupBy('ctfs_banner', 'ctfs_trans_dt', 'cia_store_num', 'retrieval_reference_nr', 'ctfs_cashier_id',
                        'ctfs_register_id', 'hybris_order_nbr')
               .agg(collect_list('tender_detail').alias('tender_details'),
                    max('ISF_flag').alias('ISF_flag'),
                    collect_set('token').alias('tokens')
                    )
               )

        if self.initial_load is True:
            ctr = ctr_hist.unionByName(ctr)


        return ctr


if __name__ == '__main__':

    print("starting step3_ctfs_summary")

    conf = SparkConf()
    conf.setAppName("step3_ctfs_summary")
    print("This is the name of the script: ", sys.argv[0])
    print("initial_load: {}".format(str(sys.argv[2])))
    print("minExecutors: {}".format(str(sys.argv[3])))
    print("maxExecutors: {}".format(sys.argv[4]))
    print("last_batch_ts: {}".format(sys.argv[1]))
    minExecutors = int(sys.argv[3])
    maxExecutors = int(sys.argv[4])
    initial_load = (str.lower(sys.argv[2]) =='true')
    last_batch_ts = sys.argv[1]
    print("Environment Variables: {}".format(sys.argv[5]))
    # ENV: prd / qat
    env_code = sys.argv[5]

    conf.set("spark.shuffle.service.enabled", True)
    conf.set("spark.dynamicAllocation.enabled", True)
    conf.set("spark.dynamicAllocation.minExecutors", minExecutors)
    conf.set("spark.dynamicAllocation.maxExecutors", maxExecutors)
    conf.set("spark.dynamicAllocation.enabled", True)


    conf.set("spark.executor.memory", "20g")
    conf.set("spark.driver.memory", "30g")
    conf.set("spark.driver.cores", 4)

    # spark = SparkSession.builder \
    #                     .config(conf=conf) \
    #                     .getOrCreate()
    # sc = spark.sparkContext

    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")

    hc = HiveContext(sc)

    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    hc.sql("SET hive.mapred.supports.subdirectories=true")
    hc.sql("SET mapreduce.input.fileinputformat.input.dir.recursive=true")

    print("*" * 80)
    print("*starting Marks CTFS summary")
    print("*" * 80)

    constants = CiaTransDetailConfig()

    dbname, tblname = constants.MARKS_CTFS_SUMMARY[env_code].split('.')
    grp_totals_marks_df = BuildMarksCarTransSummary(last_batch_ts).marks_car_trans()

    (grp_totals_marks_df
     .repartition(150)
     .write
     .option("path", "hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{env_code}_ctfs_total_marks_detail".format(env_code=env_code))
     .mode('overwrite')
     .option("maxRecordsPerFile", 1000000)
     .saveAsTable(constants.MARKS_CTFS_SUMMARY[env_code]))

    print("*" * 80)
    print("*starting FGL CTFS summary")
    print("*" * 80)

    dbname, tblname = constants.FGL_CTFS_SUMMARY[env_code].split('.')
    grp_totals_fgl_df = BuildFGLCarTransSummary(last_batch_ts).fgl_car_trans()

    (grp_totals_fgl_df
     .repartition(150)
     .write
     .option("path", "hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{env_code}_ctfs_total_fgl_detail".format(env_code=env_code))
     .mode('overwrite')
     .option("maxRecordsPerFile", 1000000)
     .saveAsTable(constants.FGL_CTFS_SUMMARY[env_code]))

    print("*" * 80)
    print("*starting FGL Franchise CTFS summary")
    print("*" * 80)

    dbname, tblname = constants.FGLF_CTFS_SUMMARY[env_code].split('.')
    grp_totals_fglf_df = BuildFGLFranchiseCarTransSummary(initial_load, last_batch_ts).fglf_car_trans()

    (grp_totals_fglf_df
     .repartition(150)
     .write
     .option("path", "hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{env_code}_ctfs_total_fglf_detail".format(env_code=env_code))
     .mode('overwrite')
     .option("maxRecordsPerFile", 1000000)
     .saveAsTable(constants.FGLF_CTFS_SUMMARY[env_code]))

    print("*" * 80)
    print("*starting CTP CTFS summary")
    print("*" * 80)

    dbname, tblname = constants.CTP_CTFS_SUMMARY[env_code].split('.')
    grp_totals_ctp_df = BuildCTPCarTransSummary(last_batch_ts).ctp_car_trans()

    (grp_totals_ctp_df
     .repartition(150)
     .write
     .option("path", "hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{env_code}_ctfs_total_ctp_detail".format(env_code=env_code))
     .mode('overwrite')
     .option("maxRecordsPerFile", 1000000)
     .saveAsTable(constants.CTP_CTFS_SUMMARY[env_code]))

    print("*" * 80)
    print("*starting CTR CTFS summary")
    print("*" * 80)

    dbname, tblname = constants.CTR_CTFS_SUMMARY[env_code].split('.')
    grp_totals_ctr_df = BuildCTRCarTransSummary(initial_load, last_batch_ts).ctr_car_trans()

    (grp_totals_ctr_df
     .repartition(150)
     .write
     .option("path", "hdfs://prd/business_workspace/encrypted/customer_analytics2/database/{env_code}_ctfs_total_ctr_detail".format(env_code=env_code))
     .mode('overwrite')
     .option("maxRecordsPerFile", 1000000)
     .saveAsTable(constants.CTR_CTFS_SUMMARY[env_code]))

    sc.stop()