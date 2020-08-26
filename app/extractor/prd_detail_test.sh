#!/usr/bin/bash

#set -euxo pipefail
source /home/yanwy.weiran/anaconda3/etc/profile.d/conda.sh
conda deactivate
kdestroy ; kinit -kt /home/yanwy.weiran/yanwy.weiran.keytab yanwy.weiran@CORP.AD.CTC ;
NEW_BATCH_TS='20200805123026'
LAST_BATCH_TS='20200626000000'

#STEP0_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/extractor/step_0_prep.sh"

# STEP_01
#STEP1_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/services/step_1_fgl_setup.hql"
#
#beeline \
#-u "jdbc:hive2://p9cpwphd4e1.corp.ad.ctc:10000/;principal=hive/_HOST@CORP.AD.CTC" \
#-f ${STEP1_PATH} \
#--hivevar "BW=bw_customer_analytics2" \
#--hivevar BATCH_START_TS=${LAST_BATCH_TS} \
#--hivevar NEW_BATCH_TS=${NEW_BATCH_TS}



###############################################################
# select count(*) from bw_customer_analytics2.prd_d_tmp_fgl_pos_detail
# old --> 4858456
# new --> 4858456
###############################################################
# select count(*) from bw_customer_analytics2.prd_d_v_tmp_pos_detail_fgl
# old --> 4625163
# new --> 4625163
###############################################################
# select count(*) bw_customer_analytics2.prd_d_prdupcee
# old --> 2711299
# new --> 2711299
###############################################################


# step_01a

#STEP1A_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/services/step_1a_fglf_setup.hql"
#beeline \
#-u "jdbc:hive2://p9cpwphd4e1.corp.ad.ctc:10000/;principal=hive/_HOST@CORP.AD.CTC" \
#-f ${STEP1A_PATH} \
#--hivevar "BW=bw_customer_analytics2" \
#--hivevar BATCH_START_TS=${LAST_BATCH_TS} \
#--hivevar NEW_BATCH_TS=${NEW_BATCH_TS}


###############################################################
# select count(*) from bw_customer_analytics2.prd_d_tmp_fglf_pos_detail
# old --> 2047470
# new --> 2047470
###############################################################



# STEP_02

#STEP2_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/services/step_2_marks_setup.hql"
#beeline \
#-u "jdbc:hive2://p9cpwphd4e1.corp.ad.ctc:10000/;principal=hive/_HOST@CORP.AD.CTC" \
#-f ${STEP2_PATH} \
#--hivevar "BW=bw_customer_analytics2" \
#--hivevar BATCH_START_TS=${LAST_BATCH_TS} \
#--hivevar NEW_BATCH_TS=${NEW_BATCH_TS}


###############################################################
# select count(*) from bw_customer_analytics2.prd_d_tmp_pos_total_marks
# old --> 6872119
# new --> 6872119
###############################################################

# STEP_03 (APPEND TO bw_customer_analytics_preprod.prd_cia_transaction_detail)
STEP3_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/extractor/step_3_ctr_product_issuance.py"
STEP3_PARAM="O 20200626000000 20 250"

which python; which hadoop; hadoop version; which pyspark;
spark-submit --master yarn ${STEP3_PATH} ${STEP3_PARAM}

###############################################################
# select count(*) from bw_customer_analytics_preprod.prd_cia_transaction_detail_ctr
# where p_trans_monthid='202008' and p_trans_dateid='20200801'
# old --> 1657316
# new --> 1657316
###############################################################


# STEP_04 (APPEND TO bw_customer_analytics_preprod.prd_cia_transaction_detail)
STEP4_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/extractor/step_4_other_banner_product_issuance.py"
STEP4_PARAM="O 20200626000000 15 120"

spark-submit --master yarn ${STEP4_PATH} ${STEP4_PARAM}




# STEP_04A
STEP4A_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/extractor/step_4a_fglf_product_issuance.py"
STEP4A_PARAM="O 20200626000000 10 50"

spark-submit --master yarn ${STEP4A_PATH} ${STEP4A_PARAM}




# STEP_05

STEP5_PATH="/home/yanwy.weiran/projects/prd_cia_trans_detail/app/extractor/step_5_ctp_product_issuance.py"
STEP5_PARAM="O 20200626000000 15 120"
spark-submit --master yarn ${STEP5_PATH} ${STEP5_PARAM}



###############################################################
# select count(*) from bw_customer_analytics_preprod.prd_cia_transaction_detail
# where p_banner='CTR' and p_trans_monthid='202008' and p_trans_dateid='20200801'
# old --> 1657316
# new --> 1657316
###############################################################




hdfs dfs -ls /business_workspace/encrypted/customer_analytics_preprod/database/cia_transaction_detail

hdfs dfs -ls /business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail