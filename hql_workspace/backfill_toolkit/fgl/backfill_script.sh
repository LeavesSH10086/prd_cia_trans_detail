spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/backup_2yrs.py

beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20200101000000 --hivevar NEW_BATCH_TS=20230221000000

# delete file in path

nohup spark-submit --master yarn /home/yanwy.weiran//projects/prd_cia_trans_detail/app/extractor/step_3_ctr_product_issuance.py O 20200101000000 20 250 > /home/yanwy.weiran/log/ctr.log 2>&1 &

### 2021

beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20210101000000 --hivevar NEW_BATCH_TS=20230222000000

nohup spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/step_3_ctr_product_issuance.py O 20210101000000 20 250 > /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/ctr.log 2>&1 &

spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/ctr/write_to_final.py


## -------------------------------------------------------------------------------------------------------------------------------------------
# FGL


beeline -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1_fgl_css_setup.hql --hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='2023-01-01' --hivevar NEW_BATCH_DT='2023-07-10'

# drop table bw_customer_analytics2.ay_test_product_issuance_fgl_mks
hdfs dfs -rm -r hdfs://prd/business_workspace/encrypted/customer_analytics2/database/ay_test_product_issuance_fgl_mks

spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/fgl/step_4_fgl_prdt_issuance.py O 20230101000000 35 250



spark-submit --master yarn /home/yanwy.weiran/projects/prd_cia_trans_detail/hql_workspace/backfill_toolkit/fgl/write_to_final.py