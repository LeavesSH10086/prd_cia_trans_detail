import os
import yaml
from pathlib import Path
## Check from first
## Check join

def load_yaml(path):
    with open(path, 'r') as f:
        return yaml.safe_load(f)

CONFIG_DIR = Path(__file__).parent.parent / "development"

class CiaTransDetailConfig(object):
    """
    Config temp:
    TABLE_NAME = {
        'prd': 'prd_dataset.prd_table_name',
        'qat': 'qat_dataset.qat_table_name'
    }

    """
    # # Step_1a_ctr_pos_setup
    # CTR_POS_DETAIL = 'bw_customer_analytics2.prd_ctr_pos_detail'
    #
    # # Step_1b_fgl_auditworks_setup
    # TMP_FGL_POS_DETAIL = 'bw_customer_analytics2.prd_d_tmp_fgl_pos_detail'
    # V_TMP_POS_DETAIL_FGL = 'bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl'
    # PRDUPCEE = 'bw_customer_analytics2.prd_d_prdupcee'
    #
    # # Step_1c_fgl_css_setup
    # FGL_CSS_POS_DETAIL = 'bw_customer_analytics2.prd_css_pos_detail_tmp'
    # V_FGL_CSS_POS_DETAIL = 'bw_customer_analytics2.prd_css_tmp_pos_detail_fgl'
    # FGL_GIFT_REDEEM_DETAIL = 'bw_customer_analytics2.prd_temp_gift_redeem_details'
    # FGL_GIFT_PURCHASE_DETAIL = 'bw_customer_analytics2.prd_temp_gift_purchase_details'
    # FGL_COUPON_DETAIL = 'bw_customer_analytics2.prd_temp_coupon_info'
    #
    # # Step_1d_mks_setup
    # MKS_POS_DETAIL = 'bw_customer_analytics2.prd_stg_mks_pos_detail'
    #
    # # Step_1e_fglf_setup
    # FGLF_POS_DETAIL = 'bw_customer_analytics2.prd_d_tmp_fglf_pos_detail'
    # V_FGLF_POS_DETAIL = 'bw_customer_analytics2.prd_v_fglf_pos_detail'
    #
    # # Step_2a_ctfs_summary
    # MARKS_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_marks_detail'
    # FGL_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_fgl_detail'
    # FGLF_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_fglf_detail'
    # CTP_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_ctp_detail'
    # CTR_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_ctr_detail'
    #
    # # Step_2b_ctfs_stg_md5
    # MARKS_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_marks_detail'
    # FGL_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_fgl_detail'
    # FGLF_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_fglf_detail'
    # CTP_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_ctp_detail'
    # CTR_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_ctr_detail'
    #
    #
    # # Step_3_a/b/c/d/e/f
    # CTR_POS_STG_HASH = 'bw_customer_analytics2.prd_ctr_pos_detail_ctfs_hash_tokens'
    # FGL_AUDITWORKS_POS_STG_HASH = 'bw_customer_analytics2.prd_fgl_auditworks_pos_detail_ctfs_hash_tokens'
    # FGL_CSS_POS_STG_HASH = 'bw_customer_analytics2.prd_fgl_css_pos_detail_ctfs_hash_tokens'
    # MAKRS_POS_STG_HASH = 'bw_customer_analytics2.prd_marks_pos_detail_ctfs_hash_tokens'
    # FGLF_POS_STG_HASH = 'bw_customer_analytics2.prd_fglf_pos_detail_ctfs_hash_tokens'
    # CTP_POS_STG_HASH = 'bw_customer_analytics2.prd_ctp_pos_detail_ctfs_hash_tokens'

    # # Step_4a
    # TRANSACTION_DETAIL = 'bw_customer_analytics_preprod.prd_cia_transaction_detail'
    # TRANSACTION_DETAIL_CTR = 'bw_customer_analytics_preprod.prd_cia_transaction_detail_ctr'

    # # Step_4bc
    # BASE_ECTM_ITEM_CHANGE_FCT = 'bw_customer_analytics_preprod.base_ctc_loyalty_ectm_transaction_item_change_fct'

    def __init__(self, env):
        self.env = env

        # get developer prefix and feature change from yaml file
        config_path = CONFIG_DIR / "dev.yaml"
        config = load_yaml(config_path)
        self.prefix = config["env"][env]["prefix"]
        self.feature_change = config["env"][env]["feature_change"]

        # CONSTANTS
        self.STORE_LOOKUP = 'bw_customer_analytics_preprod.prd_store_lookup'
        self.PHL_CTFS_STORE_MAP = 'bw_customer_analytics2.prd_phl_ctfs_store_mapping'

        # Step_1a_ctr_pos_setup
        self.CTR_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_ctr_pos_detail',
            'qat': 'bw_customer_analytics2.qat_ctr_pos_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctr_pos_detail'
        }

        # Step_1b_fgl_auditworks_setup
        self.TMP_FGL_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_d_tmp_fgl_pos_detail',
            'qat': 'bw_customer_analytics2.qat_d_tmp_fgl_pos_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_d_tmp_fgl_pos_detail'
        }
        self.V_TMP_POS_DETAIL_FGL = {
            'prd': 'bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl',
            'qat': 'bw_customer_analytics2.qat_d_v_tmp_pos_detail_fgl',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_d_v_tmp_pos_detail_fgl'
        }
        self.PRDUPCEE = {
            'prd': 'bw_customer_analytics2.prd_d_prdupcee',
            'qat': 'bw_customer_analytics2.qat_d_prdupcee',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_d_prdupcee'
        }

        # Step_1c_fgl_css_setup
        self.FGL_CSS_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_css_pos_detail_tmp',
            'qat': 'bw_customer_analytics2.qat_css_pos_detail_tmp',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_css_pos_detail_tmp'
        }
        self.V_FGL_CSS_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_css_tmp_pos_detail_fgl',
            'qat': 'bw_customer_analytics2.qat_css_tmp_pos_detail_fgl',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_css_tmp_pos_detail_fgl'
        }

        # Step_1d_mks_setup
        self.MKS_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_stg_mks_pos_detail',
            'qat': 'bw_customer_analytics2.qat_stg_mks_pos_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_stg_mks_pos_detail'
        }

        # Step_1e_fglf_setup
        self.FGLF_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_d_tmp_fglf_pos_detail',
            'qat': 'bw_customer_analytics2.qat_d_tmp_fglf_pos_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_d_tmp_fglf_pos_detail'
        }
        self.V_FGLF_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_v_fglf_pos_detail',
            'qat': 'bw_customer_analytics2.qat_v_fglf_pos_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_v_fglf_pos_detail'
        }

        # step_1f_ctp_rebrand_setup
        self.CTP_RB_POS_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_ctp_rb_pos_detail',
            'qat': 'bw_customer_analytics2.qat_ctp_rb_pos_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctp_rb_pos_detail'
        }

        # Step_1a/c/d/e/f gift card redeem
        self.CTR_GIFT_REDEEM_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_ctr_gift_redeem_details',
            'qat': 'bw_customer_analytics2.qat_ctr_gift_redeem_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctr_gift_redeem_details'
        }
        self.MKS_GIFT_REDEEM_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_mks_gift_redeem_details',
            'qat': 'bw_customer_analytics2.qat_mks_gift_redeem_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_mks_gift_redeem_details'
        }
        self.FGL_GIFT_REDEEM_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_fgl_gift_redeem_details',
            'qat': 'bw_customer_analytics2.qat_fgl_gift_redeem_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fgl_gift_redeem_details'
        }
        self.FGLF_GIFT_REDEEM_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_fglf_gift_redeem_details',
            'qat': 'bw_customer_analytics2.qat_fglf_gift_redeem_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fglf_gift_redeem_details'
        }

        # Step_1a/c/d/e/f gift card purchase
        self.CTR_GIFT_PURCHASE_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_ctr_gift_purchase_details',
            'qat': 'bw_customer_analytics2.qat_ctr_gift_purchase_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctr_gift_purchase_details'
        }
        self.MKS_GIFT_PURCHASE_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_mks_gift_purchase_details',
            'qat': 'bw_customer_analytics2.qat_mks_gift_purchase_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_mks_gift_purchase_details'
        }
        self.FGL_GIFT_PURCHASE_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_fgl_gift_purchase_details',
            'qat': 'bw_customer_analytics2.qat_fgl_gift_purchase_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fgl_gift_purchase_details'
        }
        self.FGLF_GIFT_PURCHASE_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_fglf_gift_purchase_details',
            'qat': 'bw_customer_analytics2.qat_fglf_gift_purchase_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fglf_gift_purchase_details'
        }

        # Step_1a/c/d/e/f coupon redeem
        self.CTR_COUPON_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_ctr_coupon_details',
            'qat': 'bw_customer_analytics2.qat_ctr_coupon_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctr_coupon_details'
        }
        self.MKS_COUPON_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_mks_coupon_details',
            'qat': 'bw_customer_analytics2.qat_mks_coupon_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_mks_coupon_details'
        }
        self.FGL_COUPON_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_fgl_coupon_details',
            'qat': 'bw_customer_analytics2.qat_fgl_coupon_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fgl_coupon_details'
        }
        self.FGLF_COUPON_DETAIL = {
            'prd': 'bw_customer_analytics2.prd_fglf_coupon_details',
            'qat': 'bw_customer_analytics2.qat_fglf_coupon_details',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fglf_coupon_details'
        }

        # Step_2a_ctfs_summary
        self.MARKS_CTFS_SUMMARY = {
            'prd': 'bw_customer_analytics2.prd_ctfs_total_marks_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_total_marks_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_total_marks_detail'
        }
        self.FGL_CTFS_SUMMARY = {
            'prd': 'bw_customer_analytics2.prd_ctfs_total_fgl_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_total_fgl_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_total_fgl_detail'
        }
        self.FGLF_CTFS_SUMMARY = {
            'prd': 'bw_customer_analytics2.prd_ctfs_total_fglf_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_total_fglf_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_total_fglf_detail'
        }
        self.CTP_CTFS_SUMMARY = {
            'prd': 'bw_customer_analytics2.prd_ctfs_total_ctp_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_total_ctp_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_total_ctp_detail'
        }
        self.CTR_CTFS_SUMMARY = {
            'prd': 'bw_customer_analytics2.prd_ctfs_total_ctr_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_total_ctr_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_total_ctr_detail'
        }


        # Step_2b_ctfs_stg_md5
        self.MARKS_CTFS_STAGING = {
            'prd': 'bw_customer_analytics2.prd_ctfs_stg_marks_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_stg_marks_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_stg_marks_detail'
        }
        self.FGL_CTFS_STAGING = {
            'prd': 'bw_customer_analytics2.prd_ctfs_stg_fgl_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_stg_fgl_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_stg_fgl_detail'
        }
        self.FGLF_CTFS_STAGING = {
            'prd': 'bw_customer_analytics2.prd_ctfs_stg_fglf_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_stg_fglf_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_stg_fglf_detail'
        }
        self.CTP_CTFS_STAGING = {
            'prd': 'bw_customer_analytics2.prd_ctfs_stg_ctp_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_stg_ctp_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_stg_ctp_detail'
        }
        self.CTR_CTFS_STAGING = {
            'prd': 'bw_customer_analytics2.prd_ctfs_stg_ctr_detail',
            'qat': 'bw_customer_analytics2.qat_ctfs_stg_ctr_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctfs_stg_ctr_detail'
        }

        # Step_3_a/b/c/d/e/f
        self.CTR_POS_STG_HASH = {
            'prd': 'bw_customer_analytics2.prd_ctr_pos_detail_ctfs_hash_tokens',
            'qat': 'bw_customer_analytics2.qat_ctr_pos_detail_ctfs_hash_tokens',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctr_pos_detail_ctfs_hash_tokens'
        }
        self.FGL_AUDITWORKS_POS_STG_HASH = {
            'prd': 'bw_customer_analytics2.prd_fgl_auditworks_pos_detail_ctfs_hash_tokens',
            'qat': 'bw_customer_analytics2.qat_fgl_auditworks_pos_detail_ctfs_hash_tokens',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fgl_auditworks_pos_detail_ctfs_hash_tokens'
        }
        self.FGL_CSS_POS_STG_HASH = {
            'prd': 'bw_customer_analytics2.prd_fgl_css_pos_detail_ctfs_hash_tokens',
            'qat': 'bw_customer_analytics2.qat_fgl_css_pos_detail_ctfs_hash_tokens',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fgl_css_pos_detail_ctfs_hash_tokens'
        }
        self.MAKRS_POS_STG_HASH = {
            'prd': 'bw_customer_analytics2.prd_marks_pos_detail_ctfs_hash_tokens',
            'qat': 'bw_customer_analytics2.qat_marks_pos_detail_ctfs_hash_tokens',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_marks_pos_detail_ctfs_hash_tokens'
        }
        self.FGLF_POS_STG_HASH = {
            'prd': 'bw_customer_analytics2.prd_fglf_pos_detail_ctfs_hash_tokens',
            'qat': 'bw_customer_analytics2.qat_fglf_pos_detail_ctfs_hash_tokens',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_fglf_pos_detail_ctfs_hash_tokens'
        }
        self.CTP_POS_STG_HASH = {
            'prd': 'bw_customer_analytics2.prd_ctp_pos_detail_ctfs_hash_tokens',
            'qat': 'bw_customer_analytics2.qat_ctp_pos_detail_ctfs_hash_tokens',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_ctp_pos_detail_ctfs_hash_tokens'
        }

        # step 4 precursor
        self.NOT_EARN_LMS_TXN = {
            'prd': 'bw_customer_analytics2.prd_not_earn_lms_txn',
            'qat': 'bw_customer_analytics2.qat_not_earn_lms_txn',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_not_earn_lms_txn'
        }

        # Step_4a
        self.TRANSACTION_DETAIL = {
            'prd': 'bw_customer_analytics_preprod.prd_cia_transaction_detail',
            'qat': 'bw_customer_analytics_preprod.qat_cia_transaction_detail',
            'dev': f'bw_customer_analytics2.{self.env}_{self.prefix}_{self.feature_change}_cia_transaction_detail'
        }
        # looks like this was only for testing purpose, commenting out for now
        # self.TRANSACTION_DETAIL_CTR = {'prd': 'bw_customer_analytics_preprod.prd_cia_transaction_detail_ctr',
        #                         'qat': 'bw_customer_analytics_preprod.qat_cia_transaction_detail_ctr'}

        # Step_4bc
        self.BASE_ECTM_ITEM_CHANGE_FCT = 'bw_customer_analytics_preprod.base_ctc_loyalty_ectm_transaction_item_change_fct'


        # Step_4e_fglf_prdt_issuance
        self.FGLF_PRODUCT_ITEM_FCT = 'bw_customer_analytics2.prd_v_fglf_item_current_item_fct_v2'

        # hdfs path
        self.HDFS_PATH = {
            'prd': 'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/',
            'qat': 'hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/',
            'dev': 'hdfs://prd/business_workspace/encrypted/customer_analytics2/database/'
        }


