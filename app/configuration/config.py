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

    STORE_LOOKUP = 'bw_customer_analytics_preprod.prd_store_lookup'
    PHL_CTFS_STORE_MAP = 'bw_customer_analytics2.prd_phl_ctfs_store_mapping'

    # Step_1a_ctr_pos_setup
    CTR_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_ctr_pos_detail',
                      'qat': 'bw_customer_analytics2.qat_ctr_pos_detail'}

    # Step_1b_fgl_auditworks_setup
    TMP_FGL_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_d_tmp_fgl_pos_detail',
                          'qat': 'bw_customer_analytics2.qat_d_tmp_fgl_pos_detail'}
    V_TMP_POS_DETAIL_FGL = {'prd': 'bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl',
                            'qat': 'bw_customer_analytics2.qat_d_v_tmp_pos_detail_fgl'}
    PRDUPCEE = {'prd': 'bw_customer_analytics2.prd_d_prdupcee',
                'qat': 'bw_customer_analytics2.qat_d_prdupcee'}

    # Step_1c_fgl_css_setup
    FGL_CSS_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_css_pos_detail_tmp',
                          'qat': 'bw_customer_analytics2.qat_css_pos_detail_tmp'}
    V_FGL_CSS_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_css_tmp_pos_detail_fgl',
                            'qat': 'bw_customer_analytics2.qat_css_tmp_pos_detail_fgl'}

    # Step_1d_mks_setup
    MKS_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_stg_mks_pos_detail',
                      'qat': 'bw_customer_analytics2.qat_stg_mks_pos_detail'}

    # Step_1e_fglf_setup
    FGLF_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_d_tmp_fglf_pos_detail',
                       'qat': 'bw_customer_analytics2.qat_d_tmp_fglf_pos_detail'}
    V_FGLF_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_v_fglf_pos_detail',
                         'qat': 'bw_customer_analytics2.qat_v_fglf_pos_detail'}

    # step_1f_ctp_rebrand_setup
    CTP_RB_POS_DETAIL = {'prd': 'bw_customer_analytics2.prd_ctp_rb_pos_detail',
                         'qat': 'bw_customer_analytics2.qat_ctp_rb_pos_detail'}

    # Step_1a/c/d/e/f gift card redeem
    CTR_GIFT_REDEEM_DETAIL = {'prd': 'bw_customer_analytics2.prd_ctr_gift_redeem_details',
                              'qat': 'bw_customer_analytics2.qat_ctr_gift_redeem_details'}
    MKS_GIFT_REDEEM_DETAIL = {'prd': 'bw_customer_analytics2.prd_mks_gift_redeem_details',
                              'qat': 'bw_customer_analytics2.qat_mks_gift_redeem_details'}
    FGL_GIFT_REDEEM_DETAIL = {'prd': 'bw_customer_analytics2.prd_fgl_gift_redeem_details',
                              'qat': 'bw_customer_analytics2.qat_fgl_gift_redeem_details'}
    FGLF_GIFT_REDEEM_DETAIL = {'prd': 'bw_customer_analytics2.prd_fglf_gift_redeem_details',
                               'qat': 'bw_customer_analytics2.qat_fglf_gift_redeem_details'}

    # Step_1a/c/d/e/f gift card purchase
    CTR_GIFT_PURCHASE_DETAIL = {'prd': 'bw_customer_analytics2.prd_ctr_gift_purchase_details',
                              'qat': 'bw_customer_analytics2.qat_ctr_gift_purchase_details'}
    MKS_GIFT_PURCHASE_DETAIL = {'prd': 'bw_customer_analytics2.prd_mks_gift_purchase_details',
                                'qat': 'bw_customer_analytics2.qat_mks_gift_purchase_details'}
    FGL_GIFT_PURCHASE_DETAIL = {'prd': 'bw_customer_analytics2.prd_fgl_gift_purchase_details',
                                'qat': 'bw_customer_analytics2.qat_fgl_gift_purchase_details'}
    FGLF_GIFT_PURCHASE_DETAIL = {'prd': 'bw_customer_analytics2.prd_fglf_gift_purchase_details',
                                 'qat': 'bw_customer_analytics2.qat_fglf_gift_purchase_details'}

    # Step_1a/c/d/e/f coupon redeem
    CTR_COUPON_DETAIL = {'prd': 'bw_customer_analytics2.prd_ctr_coupon_details',
                         'qat': 'bw_customer_analytics2.qat_ctr_coupon_details'}
    MKS_COUPON_DETAIL = {'prd': 'bw_customer_analytics2.prd_mks_coupon_details',
                         'qat': 'bw_customer_analytics2.qat_mks_coupon_details'}
    FGL_COUPON_DETAIL = {'prd': 'bw_customer_analytics2.prd_fgl_coupon_details',
                         'qat': 'bw_customer_analytics2.qat_fgl_coupon_details'}
    FGLF_COUPON_DETAIL = {'prd': 'bw_customer_analytics2.prd_fglf_coupon_details',
                          'qat': 'bw_customer_analytics2.qat_fglf_coupon_details'}

    # Step_2a_ctfs_summary
    MARKS_CTFS_SUMMARY = {'prd': 'bw_customer_analytics2.prd_ctfs_total_marks_detail',
                          'qat': 'bw_customer_analytics2.qat_ctfs_total_marks_detail'}
    FGL_CTFS_SUMMARY = {'prd': 'bw_customer_analytics2.prd_ctfs_total_fgl_detail',
                        'qat': 'bw_customer_analytics2.qat_ctfs_total_fgl_detail'}
    FGLF_CTFS_SUMMARY = {'prd': 'bw_customer_analytics2.prd_ctfs_total_fglf_detail',
                         'qat': 'bw_customer_analytics2.qat_ctfs_total_fglf_detail'}
    CTP_CTFS_SUMMARY = {'prd': 'bw_customer_analytics2.prd_ctfs_total_ctp_detail',
                        'qat': 'bw_customer_analytics2.qat_ctfs_total_ctp_detail'}
    CTR_CTFS_SUMMARY = {'prd': 'bw_customer_analytics2.prd_ctfs_total_ctr_detail',
                        'qat': 'bw_customer_analytics2.qat_ctfs_total_ctr_detail'}


    # Step_2b_ctfs_stg_md5
    MARKS_CTFS_STAGING = {'prd': 'bw_customer_analytics2.prd_ctfs_stg_marks_detail',
                          'qat': 'bw_customer_analytics2.qat_ctfs_stg_marks_detail'}
    FGL_CTFS_STAGING = {'prd': 'bw_customer_analytics2.prd_ctfs_stg_fgl_detail',
                        'qat': 'bw_customer_analytics2.qat_ctfs_stg_fgl_detail'}
    FGLF_CTFS_STAGING = {'prd': 'bw_customer_analytics2.prd_ctfs_stg_fglf_detail',
                         'qat': 'bw_customer_analytics2.qat_ctfs_stg_fglf_detail'}
    CTP_CTFS_STAGING = {'prd': 'bw_customer_analytics2.prd_ctfs_stg_ctp_detail',
                        'qat': 'bw_customer_analytics2.qat_ctfs_stg_ctp_detail'}
    CTR_CTFS_STAGING = {'prd': 'bw_customer_analytics2.prd_ctfs_stg_ctr_detail',
                        'qat': 'bw_customer_analytics2.qat_ctfs_stg_ctr_detail'}

    # Step_3_a/b/c/d/e/f
    CTR_POS_STG_HASH = {'prd': 'bw_customer_analytics2.prd_ctr_pos_detail_ctfs_hash_tokens',
                        'qat': 'bw_customer_analytics2.qat_ctr_pos_detail_ctfs_hash_tokens'}
    FGL_AUDITWORKS_POS_STG_HASH = {'prd': 'bw_customer_analytics2.prd_fgl_auditworks_pos_detail_ctfs_hash_tokens',
                                   'qat': 'bw_customer_analytics2.qat_fgl_auditworks_pos_detail_ctfs_hash_tokens'}
    FGL_CSS_POS_STG_HASH = {'prd': 'bw_customer_analytics2.prd_fgl_css_pos_detail_ctfs_hash_tokens',
                            'qat': 'bw_customer_analytics2.qat_fgl_css_pos_detail_ctfs_hash_tokens'}
    MAKRS_POS_STG_HASH = {'prd': 'bw_customer_analytics2.prd_marks_pos_detail_ctfs_hash_tokens',
                          'qat': 'bw_customer_analytics2.qat_marks_pos_detail_ctfs_hash_tokens'}
    FGLF_POS_STG_HASH = {'prd': 'bw_customer_analytics2.prd_fglf_pos_detail_ctfs_hash_tokens',
                         'qat': 'bw_customer_analytics2.qat_fglf_pos_detail_ctfs_hash_tokens'}
    CTP_POS_STG_HASH = {'prd': 'bw_customer_analytics2.prd_ctp_pos_detail_ctfs_hash_tokens',
                        'qat': 'bw_customer_analytics2.qat_ctp_pos_detail_ctfs_hash_tokens'}

    # step 4 precursor
    NOT_EARN_LMS_TXN = {'prd': 'bw_customer_analytics2.prd_not_earn_lms_txn',
                        'qat': 'bw_customer_analytics2.qat_not_earn_lms_txn'}

    # Step_4a
    TRANSACTION_DETAIL = {'prd': 'bw_customer_analytics_preprod.prd_cia_transaction_detail',
                          'qat': 'bw_customer_analytics_preprod.qat_cia_transaction_detail'}
    TRANSACTION_DETAIL_CTR = {'prd': 'bw_customer_analytics_preprod.prd_cia_transaction_detail_ctr',
                              'qat': 'bw_customer_analytics_preprod.qat_cia_transaction_detail_ctr'}

    # Step_4bc
    BASE_ECTM_ITEM_CHANGE_FCT = {
        'prd': 'bw_customer_analytics_preprod.base_ctc_loyalty_ectm_transaction_item_change_fct',
        'qat': 'bw_customer_analytics_preprod.base_ctc_loyalty_ectm_transaction_item_change_fct'}


    # Step_4e_fglf_prdt_issuance
    FGLF_PRODUCT_ITEM_FCT = 'bw_customer_analytics2.prd_v_fglf_item_current_item_fct_v2'



































