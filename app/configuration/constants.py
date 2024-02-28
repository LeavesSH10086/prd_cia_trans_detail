import os
## Check from first
## Check join


class CiaTransDetailConfig(object):
    """
    Config temp:
    TABLE_NAME = {
        'prd': 'prd_dataset.prd_table_name',
        'qat': 'qat_dataset.qat_table_name'
    }

    """
    #####################################################################################
    # step_1_fgl_setup.hql output
    TMP_FGL_POS_DETAIL = 'bw_customer_analytics2.prd_d_tmp_fgl_pos_detail'
    V_TMP_POS_DETAIL_FGL = 'bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl'
    PRDUPCEE = 'bw_customer_analytics2.prd_d_prdupcee'
    # CSS staging table
    # Testing
    TEST_CSS_V_TMP_POS_DETAIL = 'bw_customer_analytics2.ay_css_tmp_pos_detail_fgl_v2'
    # Prod
    CSS_V_TMP_POS_DETAIL = 'bw_customer_analytics2.prd_css_tmp_pos_detail_fgl'
    # Backfill
    BK_CSS_V_TMP_POS_DETAIL = 'bw_customer_analytics2.bk_prd_css_tmp_pos_detail_fgl'

    # step_1_fgl_setup.hql loyalty input

    #####################################################################################
    # step_1a_fglf_setup.hql output
    TMP_FGLF_POS_DETAIL = 'bw_customer_analytics2.prd_d_tmp_fglf_pos_detail'
    
    # step_1a_fglf_setup.hql loyalty input

    #####################################################################################
    # step_2_marks_setup.hql output
    TMP_POS_TOTAL_MARKS = 'bw_customer_analytics2.prd_d_tmp_pos_total_marks'
    
    # step_2_marks_setup.hql loyalty input

    #####################################################################################
    # step_3_ctr_product_issuance.py output
    TRANSACTION_DETAIL = 'bw_customer_analytics_preprod.prd_cia_transaction_detail'
    TRANSACTION_DETAIL_CTR = 'bw_customer_analytics_preprod.prd_cia_transaction_detail_ctr'

    # step_3_ctr_product_issuance.py loyalty input
    STORE_LOOKUP = 'bw_customer_analytics2.prd_store_lookup'
    # TMP_CTR_POS_DETAIL = 'bw_customer_analytics2.prd_ctr_pos_detail'
    #####################################################################################
    # step_4_other_banner_product_issuance.py output
    # TRANSACTION_DETAIL = 'bw_customer_analytics_preprod.prd_cia_transaction_detail'

    # step_4_other_banner_product_issuance.py loyalty input
    FGL_PRODUCT_CURRENT_DIM = 'bw_customer_analytics2.prd_fgl_product_current_dim'
    BASE_FGL_PRODUCT_DIM = 'eim_unencrypted.base_fgl_product_dim'
    # PRDUPCEE = 'bw_customer_analytics2.prd_d_prdupcee'
    MARKS_PRODUCT_CURRENT_DIM = 'bw_customer_analytics2.prd_marks_product_current_dim'
    # STORE_LOOKUP = 'bw_customer_analytics2.prd_store_lookup'
    TMP_POS_DETAIL_FGL = 'bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl'

    CSS_MRK_POS_DETAIL = 'eim_encrypted.base_mks_sales_item_fct'

    # Testing
    # CSS_V_TMP_POS_DETAIL = 'bw_customer_analytics2.ay_css_tmp_pos_detail_fgl_v2'
    # Prod
    # CSS_V_TMP_POS_DETAIL = 'bw_customer_analytics2.prd_css_tmp_pos_detail_fgl'
    # Backfill:
    BK_TMP_POS_DETAIL_FGL = 'bw_customer_analytics2.bk_prd_d_v_tmp_pos_detail_fgl'

    # Prepord version:
    # BASE_ECTM_ITEM_CHANGE_FCT = 'edt_encrypted_etl_working.backfill_base_ctc_loyalty_ectm_transaction_item_change_fct'
    BASE_ECTM_ITEM_CHANGE_FCT = 'bw_customer_analytics_preprod.base_ctc_loyalty_ectm_transaction_item_change_fct'

    # Prod
    # BASE_ECTM_ITEM_CHANGE_FCT = 'eim_encrypted.base_ctc_loyalty_ectm_transaction_item_change_fct'

    #####################################################################################
    # step_4a_fglf_product_issuance.py output
    # TRANSACTION_DETAIL = 'bw_customer_analytics_preprod.prd_cia_transaction_detail'

    # step_4a_fglf_product_issuance.py
    FGLF_PRODUCT_ITEM_FCT = 'bw_customer_analytics2.prd_v_fglf_item_current_item_fct_v2'
    # STORE_LOOKUP = 'bw_customer_analytics2.prd_store_lookup'
    TMP_POS_DETAIL_FGLF = 'bw_customer_analytics2.prd_d_tmp_fglf_pos_detail'
    TMP_V_POS_DETAIL_FGLF = 'bw_customer_analytics2.prd_v_fglf_pos_detail'

    #####################################################################################
    # step5_ctp_product_issuance.py output
    # TRANSACTION_DETAIL = 'bw_customer_analytics_preprod.prd_cia_transaction_detail'


    # step5_ctp_product_issuance.py loyalty input
    # STORE_LOOKUP = 'bw_customer_analytics2.prd_store_lookup'

    #####################################################################################
    #####################################################################################
    #####################################################################################
    # step_2a_ctfs_summary.py output
    MARKS_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_marks_detail'
    FGL_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_fgl_detail'
    FGLF_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_fglf_detail'
    CTP_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_ctp_detail'
    CTR_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_ctr_detail'


    MARKS_CTFS_SUMMARY = {
        'prd': 'bw_customer_analytics2.prd_ctfs_total_marks_detail',
        'qat': 'bw_customer_analytics2.qat_ctfs_total_marks_detail'
                          }
    FGL_CTFS_SUMMARY = {'bw_customer_analytics2.prd_ctfs_total_fgl_detail'}
    FGLF_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_fglf_detail'
    CTP_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_ctp_detail'
    CTR_CTFS_SUMMARY = 'bw_customer_analytics2.prd_ctfs_total_ctr_detail'

    ## step_2b_ctfs_stg_md5.hql output

    MARKS_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_marks_detail'
    FGL_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_fgl_detail'
    FGLF_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_fglf_detail'
    CTP_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_ctp_detail'
    CTR_CTFS_STAGING = 'bw_customer_analytics2.prd_ctfs_stg_ctr_detail'

    #####################################################################################
    ## step 3 output
    CTR_POS_STG_HASH = 'bw_customer_analytics2.prd_ctr_pos_detail_ctfs_hash_tokens'
    FGL_AUDITWORKS_POS_STG_HASH = 'bw_customer_analytics2.prd_fgl_auditworks_pos_detail_ctfs_hash_tokens'
    FGL_CSS_POS_STG_HASH = 'bw_customer_analytics2.prd_fgl_css_pos_detail_ctfs_hash_tokens'
    MAKRS_POS_STG_HASH = 'bw_customer_analytics2.prd_marks_pos_detail_ctfs_hash_tokens'
    FGLF_POS_STG_HASH = 'bw_customer_analytics2.prd_fglf_pos_detail_ctfs_hash_tokens'
    CTP_POS_STG_HASH = 'bw_customer_analytics2.prd_ctp_pos_detail_ctfs_hash_tokens'
    
    #####################################################################################
    #####################################################################################
    FGLF_PRODUCT_CURRENT_DIM = 'bw_customer_analytics2.prd_fglf_product_current_dim_v2'
    CARD_MAPPING = ' bw_customer_analytics2.loyalty_card_survivor_mapping'
    v_LOYALTY_ACCOUNT_DIM = ' bw_customer_analytics2.v_loyalty_account_dim'
    #####################################################################################

    # CTR_POS_SUMMARY = ' bw_customer_analytics2.pos_total_ctr'
    #
    # MARKS_POS_SUMMARY = ' bw_customer_analytics2.pos_total_marks'
    #
    # FGL_POS_SUMMARY = ' bw_customer_analytics2.pos_total_fgl'
    # TMP_POS_TOTAL_FGL = ' bw_customer_analytics2.v_tmp_pos_total_fgl'
    # FGL_TMP_BANNER = ' bw_customer_analytics2.tmp_banner_fgl'
    #
    # CTP_POS_SUMMARY = ' bw_customer_analytics2.pos_total_ctp'
    #
    # LMS_SUMMARY = ' bw_customer_analytics.lms_total'
    #
    # LMS_BONUS_REFERENCE = 'bw_customer_analytics2.lms_bonus_reference'
    #
    # CTFS_STORE_MAPPING = ' bw_customer_analytics2.ctfs_store_mapping'

    # TARGET TABLES:
    # MAPPING_SUMMARY = 'bw_customer_analytics_preprod.cia_transaction_summary'
    
    TEST_TRANSACTION_DETAIL = 'bw_customer_analytics_preprod.test_cia_transaction_detail'

