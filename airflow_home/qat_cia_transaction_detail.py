import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from airflow.operators.python_operator import PythonOperator
# from airflow.operators.sensors import ExternalTaskSensor
from airflow.operators.email_operator import EmailOperator

os.environ["HADOOP_CONF_DIR"]="/etc/hadoop/conf/"

NEW_BATCH_TS = str(datetime.now().strftime("%Y%m%d%H%M%S"))
NEW_BATCH_DT = str(datetime.now().strftime("%Y-%m-%d")) # End date for css new table transaction date, exp:'2022-03-18'
NEW_BATCH_TS_1 = str((datetime.now() + timedelta(1)).strftime("%Y%m%d000000"))

USER = str.lower(os.environ['USER'])
print('User:', USER)
HOME = os.environ['HOME']
print('Home:', HOME)
LOAD_TYPE = 'O'  # 'I' or 'D' for  initial or delta backfill

# _DELTA_DAYS = 82
# _DELTA_DAYS = 68
ENV = 'qat'        # or 'prd'

if ENV == 'prd':

    SCHEDULE_INTERVAL = '00 11 * * *'
    _DELTA_DAYS = 35

    STEP1A_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql".format(HOME=HOME)
    STEP1B_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1b_fgl_auditworks_setup.hql".format(HOME=HOME)
    STEP1C_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1c_fgl_css_setup.hql".format(HOME=HOME)
    STEP1D_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1d_mks_setup.hql".format(HOME=HOME)
    STEP1E_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1e_fglf_setup.hql".format(HOME=HOME)
    STEP1F_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_1f_ctp_pos_setup.hql".format(HOME=HOME)

    STEP2A_PTH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_2a_ctfs_summary.py".format(HOME=HOME)
    STEP2B_PTH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_2b_ctfs_stg_md5.hql".format(HOME=HOME)

    STEP3A_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql".format(HOME=HOME)
    STEP3B_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_3b_fgl_auditworks_pos_stg.hql".format(
        HOME=HOME)
    STEP3C_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_3c_fgl_css_pos_stg.hql".format(HOME=HOME)
    STEP3D_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_3d_mks_pos_stg.hql".format(HOME=HOME)
    STEP3E_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_3e_fglf_pos_stg.hql".format(HOME=HOME)
    STEP3F_PATH = "{HOME}/projects/prd_cia_trans_detail/app/services/step_3f_ctp_pos_stg.hql".format(HOME=HOME)

    STEP4_PREP_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step4_precursor.py".format(HOME=HOME)
    STEP4A_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py".format(HOME=HOME)
    STEP4BC_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_4bc_fgl_prdt_issuance.py".format(HOME=HOME)
    STEP4D_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_4d_mks_prdt_issuance.py".format(HOME=HOME)
    STEP4E_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_4e_fglf_prdt_issuance.py".format(HOME=HOME)
    STEP4F_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_4f_ctp_prdt_issuance.py".format(HOME=HOME)

    STEP5_PATH = "{HOME}/projects/prd_cia_trans_detail/app/extractor/step_5_create_final_table.py".format(HOME=HOME)

elif ENV == 'qat':

    SCHEDULE_INTERVAL = '00 22 * * *'
    _DELTA_DAYS = 7

    STEP1A_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql".format(
        HOME=HOME)
    STEP1B_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1b_fgl_auditworks_setup.hql".format(
        HOME=HOME)
    STEP1C_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1c_fgl_css_setup.hql".format(
        HOME=HOME)
    STEP1D_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1d_mks_setup.hql".format(HOME=HOME)
    STEP1E_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1e_fglf_setup.hql".format(HOME=HOME)
    STEP1F_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1f_ctp_pos_setup.hql".format(
        HOME=HOME)

    STEP2A_PTH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_2a_ctfs_summary.py".format(HOME=HOME)
    STEP2B_PTH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_2b_ctfs_stg_md5.hql".format(HOME=HOME)

    STEP3A_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_3a_ctr_pos_stg.hql".format(HOME=HOME)
    STEP3B_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_3b_fgl_auditworks_pos_stg.hql".format(
        HOME=HOME)
    STEP3C_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_3c_fgl_css_pos_stg.hql".format(
        HOME=HOME)
    STEP3D_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_3d_mks_pos_stg.hql".format(HOME=HOME)
    STEP3E_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_3e_fglf_pos_stg.hql".format(
        HOME=HOME)
    STEP3F_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/services/step_3f_ctp_pos_stg.hql".format(HOME=HOME)
    STEP4_PREP_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step4_precursor.py".format(HOME=HOME)
    STEP4A_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4a_ctr_prdt_issuance.py".format(
        HOME=HOME)
    STEP4BC_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4bc_fgl_prdt_issuance.py".format(
        HOME=HOME)
    STEP4D_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4d_mks_prdt_issuance.py".format(
        HOME=HOME)
    STEP4E_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4e_fglf_prdt_issuance.py".format(
        HOME=HOME)
    STEP4F_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_4f_ctp_prdt_issuance.py".format(
        HOME=HOME)

    STEP5_PATH = "{HOME}/projects/qat_lctp/prd_cia_trans_detail/app/extractor/step_5_create_final_table.py".format(
        HOME=HOME)




def check_date(last_batch_dt):
    """
    Check start date and end date, if we need add Auditworks
    if start date between 2018-12-25 and 2022-03-24 then use Auduitworks then append with CSS
    if start date after 2022-03-25 then use CSS
    :return:
        beyond 2022-03-24 --> True
        after 2022-03-25 --> False
    """
    # Start date:
    start_date = datetime.strptime(last_batch_dt, '%Y-%m-%d')
    if start_date < datetime(2022, 3, 25):
        return True
    else:
        return False


# Rewrite for CSS:
if LOAD_TYPE == 'O':
    LAST_BATCH_TS = int(str(datetime.today() - timedelta(_DELTA_DAYS))[:10].replace('-', '') + '000000')  # 'dummy' if backfill
    LAST_BATCH_DT = (datetime.today() - timedelta(_DELTA_DAYS)).strftime("%Y-%m-%d")
    # Start date for css new table transaction date, exp: '2022-02-10'

    if check_date(LAST_BATCH_DT):
        print('Auditworks + CSS')
        # String date
        adtwks_end_ts = '20220325000000'
        adtwks_end_dt = '2022-03-24'
        css_start_ts = '20220325000000'
        css_start_dt = '2022-03-25'
        # End date
        NEW_BATCH_TS = str(datetime.now().strftime("%Y%m%d000000"))  # End date: today 20220404160629
        NEW_BATCH_DT = datetime.now().strftime("%Y-%m-%d")  # End date YYYY-DD-MM
        print('Auditworks date range: ' + LAST_BATCH_DT + '-- ' + adtwks_end_dt)
        print('CSS date range: ' + css_start_dt + '-- ' + NEW_BATCH_DT)

        FGL_TS_PARAM = "--hivevar 'BW=bw_customer_analytics2' --hivevar BATCH_START_TS={LAST_BATCH_TS} --hivevar NEW_BATCH_TS={NEW_BATCH_TS}".format(
            LAST_BATCH_TS=LAST_BATCH_TS, NEW_BATCH_TS=adtwks_end_ts)
        FGL_DT_PARAM = "--hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='{LAST_BATCH_DT}' --hivevar NEW_BATCH_DT='{NEW_BATCH_DT}'".format(
            LAST_BATCH_DT=css_start_dt, NEW_BATCH_DT=NEW_BATCH_DT)

        print('FGL_TS_PARAM: ' + FGL_TS_PARAM)
        print('FGL_DT_PARAM: ' + FGL_DT_PARAM)

    else:
        print('CSS Only')
        print('CSS date range:')
        NEW_BATCH_TS = str(datetime.now().strftime("%Y%m%d000000"))  # End date: today 20220404160629
        NEW_BATCH_DT = datetime.now().strftime("%Y-%m-%d")  # End date YYYY-DD-MM

        print('CSS date range: ' + LAST_BATCH_DT + '-- ' + NEW_BATCH_DT)
        FGL_TS_PARAM = "--hivevar 'BW=bw_customer_analytics2' --hivevar BATCH_START_TS={LAST_BATCH_TS} --hivevar NEW_BATCH_TS={NEW_BATCH_TS}".format(
            LAST_BATCH_TS=LAST_BATCH_TS, NEW_BATCH_TS=NEW_BATCH_TS)
        FGL_DT_PARAM = "--hivevar 'BW=bw_customer_analytics2' --hivevar LAST_BATCH_DT='{LAST_BATCH_DT}' --hivevar NEW_BATCH_DT='{NEW_BATCH_DT}'".format(
            LAST_BATCH_DT=LAST_BATCH_DT, NEW_BATCH_DT=NEW_BATCH_DT)

        print('FGL_TS_PARAM: ' + FGL_TS_PARAM)
        print('FGL_DT_PARAM: ' + FGL_DT_PARAM)

elif LOAD_TYPE == 'I':
    LAST_BATCH_TS = 20141028000000
elif LOAD_TYPE == 'D':
    LAST_BATCH_TS = 20171201000000


if LOAD_TYPE == 'O':
    BACKFILL_FLAG = False
else:
    BACKFILL_FLAG = True

default_args = {
    'owner': USER,
    'depends_on_past': False,
    'start_date': datetime(2023, 12, 14),
    'email': ['{USR}@cantire.com'.format(USR=USER)],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 4,
    'retry_delay': timedelta(minutes=5),
    'end_date': datetime(2029, 12, 30)
}

dag = DAG('{ENV}_cia_transaction_detail'.format(ENV=ENV),
          schedule_interval=SCHEDULE_INTERVAL,
          default_args=default_args,
          catchup=False)

STEP2A_PARAM = '{LAST_BATCH_TS} False 35 250 {ENV}'.format(LAST_BATCH_TS=LAST_BATCH_TS, ENV=ENV)
STEP4_PARAM = "{LOAD_TYPE} {LAST_BATCH_TS} 50 350 {ENV}".format(LOAD_TYPE=LOAD_TYPE, LAST_BATCH_TS=LAST_BATCH_TS,
                                                                ENV=ENV)
STEP4_PREP_PARAM = "{LAST_BATCH_TS} {ENV}".format(LAST_BATCH_TS=LAST_BATCH_TS,
                                                                ENV=ENV)

####################################################################################################################################

step0_prep = BashOperator(task_id='step0_prep',
                          bash_command="""kdestroy ; kinit -kt /home/{USER}/{USER}.keytab {USER}@CORP.AD.CTC""".format(
                              USER=USER),
                          dag=dag)

########################################################################################################################
step_1a_exec = BashOperator(
    task_id='step_1a_ctr_pos_setup',
    bash_command="""
        if [ -f {STEP1A_PATH} ]
        then 
            source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
            conda deactivate ;
            kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
            export SPARK_MAJOR_VERSION=2;
            export HADOOP_CONF_DIR=/etc/hadoop/conf;
            set -e
            beeline -f {STEP1A_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT={LAST_BATCH_DT} --hivevar NEW_BATCH_DT={NEW_BATCH_DT} --hivevar ENV={ENV}
            echo "hql exists"
        else
            echo "{STEP1A_PATH} not found."
            exit
        fi
    """.format(STEP1A_PATH=STEP1A_PATH, LAST_BATCH_DT=LAST_BATCH_DT, NEW_BATCH_DT=NEW_BATCH_DT, ENV=ENV),
    dag=dag)


step_1b_exec = BashOperator(
    task_id='step_1b_fgl_auditworks_setup',
    bash_command="""
        if [ -f {STEP1B_PATH} ]
        then 
            source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
            conda deactivate ;
            kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
            export SPARK_MAJOR_VERSION=2;
            export HADOOP_CONF_DIR=/etc/hadoop/conf;
            set -e
            beeline -f {STEP1B_PATH} {FGL_TS_PARAM} --hivevar ENV={ENV}
            echo "hql exists"
        else
            echo "{STEP1B_PATH} not found."
            exit
        fi
    """.format(STEP1B_PATH=STEP1B_PATH, FGL_TS_PARAM=FGL_TS_PARAM, ENV=ENV),
    dag=dag)

step_1c_exec = BashOperator(
    task_id='step_1c_fgl_css_setup',
    bash_command="""
        if [ -f {STEP1C_PATH} ]
        then 
            source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
            conda deactivate ;
            kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
            export SPARK_MAJOR_VERSION=2;
            export HADOOP_CONF_DIR=/etc/hadoop/conf;
            set -e
            beeline -f {STEP1C_PATH} {FGL_DT_PARAM} --hivevar ENV={ENV}
            echo "hql exists"
        else
            echo "{STEP1C_PATH} not found."
            exit
        fi
    """.format(STEP1C_PATH=STEP1C_PATH, FGL_DT_PARAM=FGL_DT_PARAM, ENV=ENV),
    dag=dag)


step_1d_exec = BashOperator(
    task_id='step_1d_mks_setup',
    bash_command="""
    if [ -f {STEP1D_PATH} ]
    then
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        set -e
        beeline -f {STEP1D_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT={LAST_BATCH_DT} --hivevar NEW_BATCH_DT={NEW_BATCH_DT} --hivevar ENV={ENV}
        echo "hql exists"
    else
        echo "{STEP1D_PATH} not found."
        exit
    fi
    """.format(STEP1D_PATH=STEP1D_PATH, LAST_BATCH_DT=LAST_BATCH_DT, NEW_BATCH_DT=NEW_BATCH_DT, ENV=ENV),
    dag=dag)

step_1e_exec = BashOperator(
    task_id='step_1e_fglf_setup',
    bash_command="""
    if [ -f {STEP1E_PATH} ]
    then 
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        set -e
        beeline -f {STEP1E_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS={LAST_BATCH_TS} --hivevar NEW_BATCH_TS={NEW_BATCH_TS} --hivevar ENV={ENV}
        echo "hql exists"
    else
        echo "{STEP1E_PATH} not found."
        exit
    fi
    """.format(STEP1E_PATH=STEP1E_PATH, LAST_BATCH_TS=LAST_BATCH_TS, NEW_BATCH_TS=NEW_BATCH_TS, ENV=ENV),
    dag=dag)

step_1f_exec = BashOperator(
    task_id='step_1f_ctp_pos_setup',
    bash_command="""
    if [ -f {STEP1F_PATH} ]
    then 
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        set -e
        beeline -f {STEP1F_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS={LAST_BATCH_TS} --hivevar NEW_BATCH_TS={NEW_BATCH_TS} --hivevar ENV={ENV}
        echo "hql exists"
    else
        echo "{STEP1F_PATH} not found."
        exit
    fi
    """.format(STEP1F_PATH=STEP1F_PATH, LAST_BATCH_TS=LAST_BATCH_TS, NEW_BATCH_TS=NEW_BATCH_TS, ENV=ENV),
    dag=dag)


########################################################################################################################

step_2a_exec = BashOperator(
    task_id='step_2a_ctfs_summary',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP2A_PTH} {STEP2A_PARAM}
    """.format(STEP2A_PTH=STEP2A_PTH, STEP2A_PARAM=STEP2A_PARAM),
    dag=dag)

step_2b_exec = BashOperator(
    task_id='step_2b_ctfs_stg_md5',
    bash_command="""
    if [ -f {STEP2B_PTH} ]
    then 
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        set -e
        beeline -f {STEP2B_PTH} --hivevar "BW=bw_customer_analytics2" --hivevar ENV={ENV}
        echo "hql exists"
    else
        echo "{STEP2B_PTH} not found."
        exit
    fi
    """.format(STEP2B_PTH=STEP2B_PTH, ENV=ENV),
    dag=dag)

########################################################################################################################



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
            day = str(s_dt + timedelta(days=i))[:10].replace('-', '')
            dt_lst += [day]

        try:
            for i in dt_lst:
                tbl_path = '/business_workspace/encrypted/customer_analytics_preprod/database/{ENV}_cia_transaction_detail/p_banner=*/p_trans_monthid=*/p_trans_dateid={i}'.format(
                    i=i, ENV=ENV)
                subprocess.call(["hdfs", "dfs", "-rm", "-r", tbl_path])
                avro_path = '/business_workspace/encrypted/customer_analytics2/database/{ENV}_cia_transaction_detail/p_banner=*/p_trans_monthid=*/p_trans_dateid={i}'.format(
                    i=i, ENV=ENV)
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

########################################################################################################################
step_3a_exec = BashOperator(
    task_id='step_3a_ctr_pos_stg',
    bash_command="""
        if [ -f {STEP3A_PATH} ]
        then 
            source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
            conda deactivate ;
            kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
            export SPARK_MAJOR_VERSION=2;
            export HADOOP_CONF_DIR=/etc/hadoop/conf;
            set -e
            beeline -f {STEP3A_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar START_DT={LAST_BATCH_DT} --hivevar END_DT={NEW_BATCH_DT} --hivevar ENV={ENV}
            echo "hql exists"
        else
            echo "{STEP3A_PATH} not found."
            exit
        fi
    """.format(STEP3A_PATH=STEP3A_PATH, LAST_BATCH_DT=LAST_BATCH_DT, NEW_BATCH_DT=NEW_BATCH_DT, ENV=ENV),
    dag=dag)


step_3b_exec = BashOperator(
    task_id='step_3b_fgl_auditworks_pos_stg',
    bash_command="""
        if [ -f {STEP3B_PATH} ]
        then 
            source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
            conda deactivate ;
            kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
            export SPARK_MAJOR_VERSION=2;
            export HADOOP_CONF_DIR=/etc/hadoop/conf;
            set -e
            beeline -f {STEP3B_PATH} {FGL_DT_PARAM} --hivevar ENV={ENV}
            echo "hql exists"
        else
            echo "{STEP3B_PATH} not found."
            exit
        fi
    """.format(STEP3B_PATH=STEP3B_PATH, FGL_DT_PARAM=FGL_DT_PARAM, ENV=ENV),
    dag=dag)

step_3c_exec = BashOperator(
    task_id='step_3c_fgl_css_pos_stg',
    bash_command="""
        if [ -f {STEP3C_PATH} ]
        then 
            source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
            conda deactivate ;
            kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
            export SPARK_MAJOR_VERSION=2;
            export HADOOP_CONF_DIR=/etc/hadoop/conf;
            set -e
            beeline -f {STEP3C_PATH} {FGL_DT_PARAM} --hivevar ENV={ENV}
            echo "hql exists"
        else
            echo "{STEP3C_PATH} not found."
            exit
        fi
    """.format(STEP3C_PATH=STEP3C_PATH, FGL_DT_PARAM=FGL_DT_PARAM, ENV=ENV),
    dag=dag)


step_3d_exec = BashOperator(
    task_id='step_3d_mks_pos_stg',
    bash_command="""
    if [ -f {STEP3D_PATH} ]
    then
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        set -e
        beeline -f {STEP3D_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar START_DT={LAST_BATCH_DT} --hivevar END_DT={NEW_BATCH_DT} --hivevar ENV={ENV}
        echo "hql exists"
    else
        echo "{STEP3D_PATH} not found."
        exit
    fi
    """.format(STEP3D_PATH=STEP3D_PATH, LAST_BATCH_DT=LAST_BATCH_DT, NEW_BATCH_DT=NEW_BATCH_DT, ENV=ENV),
    dag=dag)

step_3e_exec = BashOperator(
    task_id='step_3e_fglf_pos_stg',
    bash_command="""
    if [ -f {STEP3E_PATH} ]
    then 
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        set -e
        beeline -f {STEP3E_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar START_DT={LAST_BATCH_DT} --hivevar END_DT={NEW_BATCH_DT} --hivevar ENV={ENV}
        echo "hql exists"
    else
        echo "{STEP3E_PATH} not found."
        exit
    fi
    """.format(STEP3E_PATH=STEP3E_PATH,  LAST_BATCH_DT=LAST_BATCH_DT, NEW_BATCH_DT=NEW_BATCH_DT, ENV=ENV),
    dag=dag)

step_3f_exec = BashOperator(
    task_id='step_3f_ctp_pos_stg',
    bash_command="""
    if [ -f {STEP3F_PATH} ]
    then 
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        set -e
        beeline -f {STEP3F_PATH} --hivevar "BW=bw_customer_analytics2" --hivevar START_DT={LAST_BATCH_DT} --hivevar END_DT={NEW_BATCH_DT} --hivevar ENV={ENV}
        echo "hql exists"
    else
        echo "{STEP3F_PATH} not found."
        exit
    fi
    """.format(STEP3F_PATH=STEP3F_PATH, LAST_BATCH_DT=LAST_BATCH_DT, NEW_BATCH_DT=NEW_BATCH_DT, ENV=ENV),
    dag=dag)

########################################################################################################################
step_4_prep_exec = BashOperator(
    task_id='step_4_precursor',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP4_PREP_PATH} {STEP4_PREP_PARAM} 
    """.format(STEP4_PREP_PATH=STEP4_PREP_PATH, STEP4_PREP_PARAM=STEP4_PREP_PARAM),
    dag=dag)
########################################################################################################################

step_4a_exec = BashOperator(
    task_id='step_4a_ctr_prdt_issuance',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP4A_PATH} {STEP4_PARAM} 
    """.format(STEP4A_PATH=STEP4A_PATH, STEP4_PARAM=STEP4_PARAM),
    dag=dag)

step_4bc_exec = BashOperator(
    task_id='step_4bc_fgl_prdt_issuance',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP4BC_PATH} {STEP4_PARAM} 
    """.format(STEP4BC_PATH=STEP4BC_PATH, STEP4_PARAM=STEP4_PARAM),
    dag=dag)

step_4d_exec = BashOperator(
    task_id='step_4d_mks_prdt_issuance',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP4D_PATH} {STEP4_PARAM} 
    """.format(STEP4D_PATH=STEP4D_PATH, STEP4_PARAM=STEP4_PARAM),
    dag=dag)

step_4e_exec = BashOperator(
    task_id='step_4e_fglf_prdt_issuance',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP4E_PATH} {STEP4_PARAM} 
    """.format(STEP4E_PATH=STEP4E_PATH, STEP4_PARAM=STEP4_PARAM),
    dag=dag)

step_4f_exec = BashOperator(
    task_id='step_4f_ctp_prdt_issuance',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP4F_PATH} {STEP4_PARAM} 
    """.format(STEP4F_PATH=STEP4F_PATH, STEP4_PARAM=STEP4_PARAM),
    dag=dag)

########################################################################################################################

step_5_exec = BashOperator(
    task_id='step_5_create_final_table',
    bash_command="""
        source /home/ye.lu/anaconda3/etc/profile.d/conda.sh ;
        conda deactivate ;
        kdestroy ; kinit -kt /home/ye.lu/ye.lu.keytab ye.lu@CORP.AD.CTC ;
        export SPARK_MAJOR_VERSION=2;
        export HADOOP_CONF_DIR=/etc/hadoop/conf;
        which python; which hadoop; hadoop version; which pyspark;
        set -e 
        spark-submit --master yarn {STEP5_PATH} {STEP4_PARAM} 
    """.format(STEP5_PATH=STEP5_PATH, STEP4_PARAM=STEP4_PARAM),
    dag=dag)

########################################################################################################################

step6_email = EmailOperator(task_id='step6_detail_email_notify',
                            to=['yanwy.weiran@cantire.com',
                                'fartash.haghani@cantire.com',
                                'kelly.kok@cantire.com',
                                'jessica.liu@cantire.com',
                                'hossein.dehghan@cantire.com',
                                'kanika.deepakparikh@cantire.com',
                                'ye.lu@cantire.com',
                                'ziyi.zhang@cantire.com'
                                ],
                            subject='prd_airflow_cia_transaction_detail_daily_update',
                            html_content=""" <h3>prd_cia_transaction_detail update completed at UTC: {tm}</h3> """.format(
                                tm=str(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))),
                            dag=dag)

# wait for summary to complete
sensor1.set_downstream(step0_prep)
# step 0
step0_prep.set_downstream(step_1a_exec)
step0_prep.set_downstream(step_1b_exec)
step0_prep.set_downstream(step_1c_exec)
step0_prep.set_downstream(step_1d_exec)
step0_prep.set_downstream(step_1e_exec)
step0_prep.set_downstream(step_1f_exec)

step0_prep.set_downstream(step_2a_exec)
step0_prep.set_downstream(step_4_prep_exec)
step_2a_exec.set_downstream(step_2b_exec)

step0_prep.set_downstream(delete_last_60_days)

# step 3 wait for pos
step_3a_exec.set_upstream(step_1a_exec)
step_3b_exec.set_upstream(step_1b_exec)
step_3c_exec.set_upstream(step_1c_exec)
step_3d_exec.set_upstream(step_1d_exec)
step_3e_exec.set_upstream(step_1e_exec)
step_3f_exec.set_upstream(step_1f_exec)
# step 3 wait for ctfs
step_3a_exec.set_upstream(step_2b_exec)
step_3b_exec.set_upstream(step_2b_exec)
step_3c_exec.set_upstream(step_2b_exec)
step_3d_exec.set_upstream(step_2b_exec)
step_3e_exec.set_upstream(step_2b_exec)
step_3f_exec.set_upstream(step_2b_exec)

# step 4
step_4a_exec.set_upstream(step_3a_exec)
step_4bc_exec.set_upstream(step_3b_exec)
step_4bc_exec.set_upstream(step_3c_exec)
step_4d_exec.set_upstream(step_3d_exec)
step_4e_exec.set_upstream(step_3e_exec)
step_4f_exec.set_upstream(step_3f_exec)

step_4a_exec.set_upstream(delete_last_60_days)
step_4bc_exec.set_upstream(delete_last_60_days)
step_4bc_exec.set_upstream(delete_last_60_days)
step_4d_exec.set_upstream(delete_last_60_days)
step_4e_exec.set_upstream(delete_last_60_days)
step_4f_exec.set_upstream(delete_last_60_days)

step_4a_exec.set_upstream(step_4_prep_exec)
step_4bc_exec.set_upstream(step_4_prep_exec)
step_4bc_exec.set_upstream(step_4_prep_exec)
step_4d_exec.set_upstream(step_4_prep_exec)
step_4e_exec.set_upstream(step_4_prep_exec)
step_4f_exec.set_upstream(step_4_prep_exec)

# step 5
step_5_exec.set_upstream(step_4a_exec)
step_5_exec.set_upstream(step_4bc_exec)
step_5_exec.set_upstream(step_4d_exec)
step_5_exec.set_upstream(step_4e_exec)
step_5_exec.set_upstream(step_4f_exec)

step6_email.set_upstream(step_5_exec)

