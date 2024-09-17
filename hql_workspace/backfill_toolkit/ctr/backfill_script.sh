spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/backup_2yrs.py

beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20200101000000 --hivevar NEW_BATCH_TS=20230221000000

# delete file in path

nohup spark-submit --master yarn /home/yanwy.weiran//projects/prd_cia_trans_detail/app/extractor/step_3_ctr_product_issuance.py O 20200101000000 20 250 > /home/yanwy.weiran/log/ctr.log 2>&1 &

### 2021

beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20210101000000 --hivevar NEW_BATCH_TS=20230222000000

nohup spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/step_3_ctr_product_issuance.py O 20210101000000 20 250 > /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/ctr.log 2>&1 &

spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/write_to_final.py


########################################################################################################################
# CTR QAT 2019

beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2019-01-01 --hivevar NEW_BATCH_DT=2024-02-13 --hivevar ENV=qat



spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_2a_ctfs_summary.py 20200101000000 False 35 250 qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_2b_ctfs_stg_md5.hql --hivevar "BW=bw_customer_analytics2" --hivevar ENV=qat


beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2019-01-01 --hivevar END_DT=2024-02-13 --hivevar ENV=qat

####### Remove CTR/PTY data
hdfs dfs -ls hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/qat_cia_transaction_detail
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/qat_cia_transaction_detail/p_banner=CTR
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics_preprod/database/qat_cia_transaction_detail/p_banner=PTY

spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20190101000000 50 350 qat
####### CTR ##############
###### Split #############
#beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2019-01-01 --hivevar NEW_BATCH_DT=2019-12-31 --hivevar ENV=qat
#beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2019-01-01 --hivevar END_DT=2019-12-31 --hivevar ENV=qat
#nohup spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20190101000000 50 350 qat > /home/yanwy.weiran/log/qat_ctr.log 2>&1 &

beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2020-01-01 --hivevar NEW_BATCH_DT=2020-12-31 --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2020-01-01 --hivevar END_DT=2020-12-31 --hivevar ENV=qat
nohup spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20200101000000 50 350 qat > /home/yanwy.weiran/log/qat_ctr.log 2>&1 &
-------------------------------------------------------------------------------------------
beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2020-01-01 --hivevar NEW_BATCH_DT=2020-05-31 --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2020-01-01 --hivevar END_DT=2020-05-31 --hivevar ENV=qat
nohup spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20200101000000 50 350 qat > /home/yanwy.weiran/log/qat_ctr.log 2>&1 &

beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2020-06-01 --hivevar NEW_BATCH_DT=2020-12-31 --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2020-06-01 --hivevar END_DT=2020-12-31 --hivevar ENV=qat
nohup spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20200601000000 50 350 qat > /home/yanwy.weiran/log/qat_ctr.log 2>&1 &
------------------------------------------------------------------------------------------
beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2021-01-01 --hivevar NEW_BATCH_DT=2022-12-31 --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2021-01-01 --hivevar END_DT=2022-12-31 --hivevar ENV=qat
spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20210101000000 50 350 qat

beeline -f /home/yanwy.weiran/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2023-01-01 --hivevar NEW_BATCH_DT=2024-03-12 --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2023-01-01 --hivevar END_DT=2024-03-12 --hivevar ENV=qat
spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py O 20230101000000 50 350 qat


###### FGL ##############

beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1b_fgl_auditworks_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar BATCH_START_TS=20200101000000 --hivevar NEW_BATCH_TS=20220325000000 --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1c_fgl_css_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='2022-03-25' --hivevar NEW_BATCH_DT='2024-03-12' --hivevar ENV=qat

beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3c_fgl_css_pos_stg.hql --hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='2022-03-25' --hivevar NEW_BATCH_DT='2024-03-12' --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3b_fgl_auditworks_pos_stg.hql --hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='2020-01-01' --hivevar NEW_BATCH_DT='2022-03-24' --hivevar ENV=qat

spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4bc_fgl_prdt_issuance.py O 20200101000000 50 350 qat

###### MKS ###############

beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1d_mks_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2020-01-01 --hivevar NEW_BATCH_DT=2024-03-12  --hivevar ENV=qat
beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3d_mks_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2020-01-01 --hivevar END_DT=2024-03-12  --hivevar ENV=qat

spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4d_mks_prdt_issuance.py O 20200101000000 50 350 qat


###### FGLF ###############

beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1e_fglf_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20200101000000 --hivevar NEW_BATCH_TS=20240313000000 --hivevar ENV=qat

beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3e_fglf_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2020-01-01 --hivevar END_DT=2024-03-12  --hivevar ENV=qat

spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4e_fglf_prdt_issuance.py O 20200101000000 50 350 qat

######## CTP ############

beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1f_ctp_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20200101000000 --hivevar NEW_BATCH_TS=20240313000000 --hivevar ENV=qat

beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_3f_ctp_pos_stg.hql --hivevar "BW=bw_customer_analytics2" --hivevar START_DT=2020-01-01 --hivevar END_DT=2024-03-12  --hivevar ENV=qat

spark-submit --master yarn /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4f_ctp_prdt_issuance.py O 20200101000000 50 350 qat











