beeline -u "jdbc:hive2://hadoop-knox.idm.ad.ctc:443/default;ssl=true;transportMode=http;httpPath=gateway/hive-krb/hive;principal=HTTP/_HOST@CORP.AD.CTC" -f /home/yanwy.weiran//projects/prd_cia_trans_detail/app/services/step_1a_fglf_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20220101000000 --hivevar NEW_BATCH_TS=20230213000000  &&

## Need to clean CIA table first

spark-submit --master yarn /home/yanwy.weiran//projects/prd_cia_trans_detail/app/extractor/step_4a_fglf_product_issuance.py O 20220101000000 10 50



MSCK REPAIR TABLE bw_customer_analytics_preprod.prd_cia_transaction_detail