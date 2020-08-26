import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.sensors import ExternalTaskSensor
from airflow.operators.email_operator import EmailOperator



NEW_BATCH_TS = str(datetime.now().strftime("%Y%m%d%H%M%S"))

USER = str.lower(os.environ['USER'])
HOME = os.environ['HOME']
LOAD_TYPE = 'O' # 'I' or 'D' for  initial or delta backfill
_DELTA_DAYS=40

if LOAD_TYPE == 'O':
    LAST_BATCH_TS = int(str(datetime.today() - timedelta(_DELTA_DAYS))[:10].replace('-','') + '000000') # 'dummy' if backfill
elif LOAD_TYPE == 'I':
    LAST_BATCH_TS = 20141028000000
elif LOAD_TYPE == 'D':
    LAST_BATCH_TS = 20171201000000

SCHEDULE_INTERVAL = '30 11 * * *'

if LOAD_TYPE == 'O':
    BACKFILL_FLAG = False
else:
    BACKFILL_FLAG = True


default_args = {
    'owner': USER,
    'depends_on_past': False,
    'start_date': datetime(2020, 8, 3),
    'email': ['{USR}@cantire.com'.format(USR=USER)],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'end_date': datetime(2029, 12, 30)
}

dag = DAG('prd_cia_transaction_detail',
          schedule_interval=SCHEDULE_INTERVAL,
          default_args=default_args,
          catchup=False)


# STEP0_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_0_prep.sh".format(HOME=HOME)
STEP1_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1_fgl_setup.hql".format(HOME=HOME)
STEP1A_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1a_fglf_setup.hql".format(HOME=HOME)
STEP2_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_2_marks_setup.hql".format(HOME=HOME)
STEP3_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_3_ctr_product_issuance.py".format(HOME=HOME)
STEP3_PARAM = "{LOAD_TYPE} {LAST_BATCH_TS} 20 250".format(LAST_BATCH_TS=LAST_BATCH_TS,LOAD_TYPE=LOAD_TYPE)
STEP4_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_4_other_banner_product_issuance.py".format(HOME=HOME)
STEP4_PARAM = "{LOAD_TYPE} {LAST_BATCH_TS} 15 120".format(LAST_BATCH_TS=LAST_BATCH_TS,LOAD_TYPE=LOAD_TYPE)
STEP4A_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_4a_fglf_product_issuance.py".format(HOME=HOME)
STEP4A_PARAM = "{LOAD_TYPE} {LAST_BATCH_TS} 10 50".format(LAST_BATCH_TS=LAST_BATCH_TS,LOAD_TYPE=LOAD_TYPE)
STEP5_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_5_ctp_product_issuance.py".format(HOME=HOME)
STEP5_PARAM = "{LOAD_TYPE} {LAST_BATCH_TS} 15 120".format(LAST_BATCH_TS=LAST_BATCH_TS,LOAD_TYPE=LOAD_TYPE)

sensor1 = ExternalTaskSensor(
    task_id='wait_for_the_cia_transaction_summary_to_be_completed',
    external_dag_id='prd_cia_transaction_summary',
    external_task_id='step6_output_target',
    dag=dag)

#sensor2 = ExternalTaskSensor(
#    task_id='wait_for_daily_dims_to_be_updated',
#    external_dag_id='daily_dims',
#    external_task_id='email_notify',
#    dag=dag)


#step0_exec = BashOperator(task_id='step0_prep',
#                          bash_command="source {STEP0_PATH} ".format(STEP0_PATH=STEP0_PATH),
#                          dag=dag)

step0_prep = BashOperator(task_id='step0_prep',
                        bash_command="""kdestroy ; kinit -kt /home/{USER}/{USER}.keytab {USER}@CORP.AD.CTC""".format(USER=USER),
                        dag=dag)

step1_exec = BashOperator(task_id='step1_fgl_setup',
                          bash_command="""
    if [ -f {STEP1_PATH} ]
    then 
        beeline -u "jdbc:hive2://p9cpwphd4e1.corp.ad.ctc:10000/;principal=hive/_HOST@CORP.AD.CTC" -f {STEP1_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS={LAST_BATCH_TS} --hivevar NEW_BATCH_TS={NEW_BATCH_TS}
        echo "hql exists"
    else
        echo "{STEP1_PATH} not found."
        exit
    fi
    """.format(STEP1_PATH=STEP1_PATH, LAST_BATCH_TS=LAST_BATCH_TS, NEW_BATCH_TS=NEW_BATCH_TS),
                          dag=dag)

step1a_exec = BashOperator(task_id='step1a_fglf_setup',
                          bash_command="""
    if [ -f {STEP1A_PATH} ]
    then 
        beeline -u "jdbc:hive2://p9cpwphd4e1.corp.ad.ctc:10000/;principal=hive/_HOST@CORP.AD.CTC" -f {STEP1A_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS={LAST_BATCH_TS} --hivevar NEW_BATCH_TS={NEW_BATCH_TS}
        echo "hql exists"
    else
        echo "{STEP1A_PATH} not found."
        exit
    fi
    """.format(STEP1A_PATH=STEP1A_PATH, LAST_BATCH_TS=LAST_BATCH_TS, NEW_BATCH_TS=NEW_BATCH_TS),
                          dag=dag)

step2_exec = BashOperator(task_id='step2_marks_setup',
                          bash_command="""
    if [ -f {STEP2_PATH} ]
    then 
        beeline -u "jdbc:hive2://p9cpwphd4e1.corp.ad.ctc:10000/;principal=hive/_HOST@CORP.AD.CTC" -f {STEP2_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS={LAST_BATCH_TS} --hivevar NEW_BATCH_TS={NEW_BATCH_TS}
        echo "hql exists"
    else
        echo "{STEP2_PATH} not found."
        exit
    fi
    """.format(STEP2_PATH=STEP2_PATH, LAST_BATCH_TS=LAST_BATCH_TS, NEW_BATCH_TS=NEW_BATCH_TS),
                          dag=dag)

def rm_last_60_days(**kwargs):
    print(kwargs)
    load_type = kwargs['load_type']

    if load_type == 'O':
        import subprocess
        e_dt = datetime.today()
        s_dt = e_dt - timedelta(_DELTA_DAYS)

        delta = e_dt - s_dt  # as timedelta

        dt_lst = []
        for i in range(delta.days + 1):
            day = str(s_dt + timedelta(days=i))[:10].replace('-','')
            dt_lst += [day]

        try:
            for i in dt_lst:
                tbl_path = '/business_workspace/encrypted/customer_analytics_preprod/database/prd_cia_transaction_detail/p_banner=*/p_trans_monthid=*/p_trans_dateid={i}'.format(i=i)
                subprocess.call(["hdfs", "dfs", "-rm", "-r", tbl_path])
                avro_path = '/business_workspace/encrypted/customer_analytics2/database/prd_cia_transaction_detail/p_banner=*/p_trans_monthid=*/p_trans_dateid={i}'.format(i=i)
                subprocess.call(["hdfs", "dfs", "-rm", "-r", avro_path])
        except None:
            print('see airflow task log')
            raise

    else:
        print('this is the load_type: {load_type}'.format(load_type=load_type))

delete_last_60_days = PythonOperator(
    task_id='delete_last_60_days',
    python_callable=rm_last_60_days,
    op_kwargs={'load_type': LOAD_TYPE},
    dag=dag)

# also use bash operator to execute spark job
step3_exec = BashOperator(task_id='step3_ctr_product_issuance',
                          bash_command="""source /home/yanwy.weiran/anaconda3/etc/profile.d/conda.sh ;
                            conda deactivate ;
                            kdestroy ; kinit -kt /home/yanwy.weiran/yanwy.weiran.keytab yanwy.weiran@CORP.AD.CTC ;
                            export SPARK_MAJOR_VERSION=2;
                            which python; which hadoop; hadoop version; which pyspark;
                          spark-submit --master yarn {STEP3_PATH} {STEP3_PARAM} 
                          """.format(STEP3_PATH=STEP3_PATH, STEP3_PARAM=STEP3_PARAM),
                          dag=dag)

step4_exec = BashOperator(task_id='step4_other_banner_product_issuance',
                          bash_command="""source /home/yanwy.weiran/anaconda3/etc/profile.d/conda.sh ;
                            conda deactivate ;
                            kdestroy ; kinit -kt /home/yanwy.weiran/yanwy.weiran.keytab yanwy.weiran@CORP.AD.CTC ;
                            export SPARK_MAJOR_VERSION=2; 
                          spark-submit --master yarn {STEP4_PATH} {STEP4_PARAM}
                          """.format(STEP4_PATH=STEP4_PATH, STEP4_PARAM=STEP4_PARAM),
                          dag=dag)

step4a_exec = BashOperator(task_id='step4a_fglf_product_issuance',
                          bash_command="""source /home/yanwy.weiran/anaconda3/etc/profile.d/conda.sh ;
                            conda deactivate ;
                            kdestroy ; kinit -kt /home/yanwy.weiran/yanwy.weiran.keytab yanwy.weiran@CORP.AD.CTC ;
                            export SPARK_MAJOR_VERSION=2;
                          spark-submit --master yarn {STEP4A_PATH} {STEP4A_PARAM}
                          """.format(STEP4A_PATH=STEP4A_PATH, STEP4A_PARAM=STEP4A_PARAM),
                          dag=dag)

step5_exec = BashOperator(task_id='step5_ctp_product_issuance',
                          bash_command="""source /home/yanwy.weiran/anaconda3/etc/profile.d/conda.sh ;
                            conda deactivate ;
                            kdestroy ; kinit -kt /home/yanwy.weiran/yanwy.weiran.keytab yanwy.weiran@CORP.AD.CTC ;
                            export SPARK_MAJOR_VERSION=2;
                          spark-submit --master yarn {STEP5_PATH} {STEP5_PARAM}
                          """.format(STEP5_PATH=STEP5_PATH, STEP5_PARAM=STEP5_PARAM),
                          dag=dag)

step6_email = EmailOperator(task_id='step6_detail_email_notify',
                            to=['yanwy.weiran@cantire.com'],
                            subject='airflow_cia_transaction_detail_daily_update',
                            html_content=""" <h3>cia_transaction_detail update completed at UTC: {tm}</h3> """.format(tm=str(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))),
                            dag=dag)



# STEP7_PATH = "{HOME}/pipeline/cia_transaction_detail/pyspark/update_gcp_target.py".format(HOME=HOME)
# STEP7_PARAM = "'ctc-d-6bc32874' 'loyalty_transaction' 'cia_transaction_detail' {LAST_BATCH_TS}".format(LAST_BATCH_TS=str(LAST_BATCH_TS)[:8])
#step7_exec = BashOperator(task_id='step7_update_gcp_target',
#                          bash_command="""source {HOME}/.bashrc_gcp;
#                          conda activate py37;
#                          python3 {STEP7_PATH} {STEP7_PARAM}""".format(HOME=HOME,STEP7_PATH=STEP7_PATH, STEP7_PARAM=STEP7_PARAM),
#                          dag=dag)

# STEP7_PATH = "{HOME}/pipeline/cia_transaction_detail/pyspark/step7_convert_to_avro.py".format(HOME=HOME)
# STEP7_PARAM = "{BACKFILL_FLAG} {LAST_BATCH_TS} 5 50 ".format(LAST_BATCH_TS=LAST_BATCH_TS, BACKFILL_FLAG=BACKFILL_FLAG)

# step7_exec = BashOperator(task_id='step7_convert_ongoing_to_avro',
#                           bash_command="""
#                           spark-submit --repositories https://jitpack.io --packages com.github.databricks:spark-avro:204864b6cf --master yarn {STEP7_PATH} {STEP7_PARAM}
#                           """.format(STEP7_PATH=STEP7_PATH, STEP7_PARAM=STEP7_PARAM),
#                           dag=dag)

# step8_exec = BashOperator(task_id='step8_distcp_to_GCP',
#                           bash_command="""
#                           hadoop distcp -Dfs.gs.auth.service.account.json.keyfile=/etc/gcp_keys/coco.chen-loyalty_input.json -bandwidth 500 -strategy dynamic -update -diff -delete hdfs://hadoopprod/business_workspace/encrypted/customer_analytics2/database/cia_transaction_detail/ gs://input-data-bucket-ctc-d-6bc32874/cia_transaction_detail/
#                           """,
#                           dag=dag)

# step9_exec = BashOperator(task_id='step9_activate_conda_env',
#                           bash_command="""source {HOME}/.bashrc_gcp; conda activate py37;""".format(HOME=HOME),
#                           dag=dag)
#
# step10_exec = BashOperator(task_id='step10_create_bq_tbl_definition',
#                           bash_command="""bq mkdef --autodetect --source_format=AVRO \
#                           "gs://input-data-bucket-ctc-d-6bc32874/cia_transaction_detail/*.avro" > {HOME}/pipeline/cia_transaction_detail/pyspark/bq_tbl_def""".format(HOME=HOME),
#                           dag=dag)
#
# step11_exec = BashOperator(task_id='step11_create_external_bq_tbl',
#                           bash_command="""bq mk --external_table_definition={HOME}/pipeline/cia_transaction_detail/pyspark/bq_tbl_def \
#                           loyalty_transaction.cia_transaction_detail""".format(HOME=HOME),
#                           dag=dag)
#
# step12_exec = BashOperator(task_id='step12_drop_ongoing_bq_tbl',
#                           bash_command="""bq rm -f --project_id=ctc-d-6bc32874 loyalty_transaction.cia_transaction_detail_ongoing""",
#                           dag=dag)
#
# step13_exec = BashOperator(task_id='step13_create_internal_bq_partitioned_tbl',
#                           bash_command="""bq query --destination_table ctc-d-6bc32874:loyalty_transaction.cia_transaction_detail_ongoing --time_partitioning_field trans_date --use_legacy_sql=false 'select *, cast( transaction_date as date ) as trans_date from loyalty_transaction.cia_transaction_detail_delta'
#                           """,
#                           dag=dag)
#
#
# step14_exec = BashOperator(task_id='step14_drop_external_bq_tbl',
#                           bash_command="""bq rm -f --project_id=ctc-d-6bc32874 loyalty_transaction.cia_transaction_detail_delta""",
#                           dag=dag)
#
#
# step15_email = EmailOperator(task_id='step15_gcp_email_notify',
#                            to=['coco.chen@cantire.com'],
#                            subject='airflow_cia_transaction_detail_distcp_daily_update',
#                                        html_content=""" <h3>cia_transaction_detail update to GCP completed at UTC: {tm}</h3> """.format(tm=str(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))),
#                            dag=dag)


sensor1.set_downstream(step0_prep)
#sensor2.set_downstream(step0_prep)
step0_prep.set_downstream(step1_exec)
step0_prep.set_downstream(step1a_exec)
step0_prep.set_downstream(step2_exec)
step0_prep.set_downstream(delete_last_60_days)
delete_last_60_days.set_downstream(step3_exec)
step1_exec.set_downstream(step4_exec)
step2_exec.set_downstream(step4_exec)
step3_exec.set_downstream(step4_exec)
step1a_exec.set_downstream(step4a_exec)
step4_exec.set_downstream(step4a_exec)
step4a_exec.set_downstream(step5_exec)
step6_email.set_upstream(step5_exec)
