LOG_DIR=${HOME}/logs
mkdir -p ${LOG_DIR}
script_name=`basename ${0}`

# Get log file name
DTS=`date +'%Y%m%d_%H%M%S'`
LOG_FILE=${LOG_DIR}/${script_name}_${DTS}.log

##########################################################################################
#                                      Functions                                         #
##########################################################################################

#--------------------------
# Log function
#--------------------------

Log()
(
    # Get current timestamp
    dt=`date +'%Y-%m-%d %H:%M:%S'`
    msg=$1

    # Print the message based on input argument to the function
    echo -e "${dt} - ${msg}" | tee -a ${LOG_FILE}
)

Log "Info: Log file name = ${LOG_FILE}"


# Check environment
host=$(hostname -f)
host_prefix=${host:0:1}
if [[ $host_prefix = "d" ]]; then
    env="dev"
elif [[ $host_prefix = "q" ]]; then
        env="qat"
     elif [[ $host_prefix = "p" ]]; then
             env="prod"
          else
             echo "Could not determine the system environment!"
             exit 1
fi


# Validate Kerberos Keytab File

kerberos_keytab_file=${USER}.keytab
if [ "${env}" == "dev" ];then
        kerberos_keytab_principal=${USER}@LABCORP.AD.CTC
else
        kerberos_keytab_principal=${USER}@CORP.AD.CTC
fi

if [ -f $HOME/$kerberos_keytab_file ]; then
                 Log "Info: Found kerberos_keytab_file = ${HOME}/${kerberos_keytab_file}"
else
                 Log "Error: Keytab ${HOME}/${kerberos_keytab_file} doesn't exist. Instructions on Hadoop Confluence page."
        exit 1
fi


# Get Kerberos ticket before starting any HDFS operation

Log "Info: Init Kerberos keytab"
KERBEROS_KEY_INIT_CMD="kinit -kt ${HOME}/${kerberos_keytab_file} ${kerberos_keytab_principal}"

# Retry logic added to workaround issues in ESP
# Will exit the script if KERBEROS_KEY_INIT_CMD command is not successful after 5th try
source ${HOME}/kerberos_auth.sh
retry_kerberos_auth 5 "${KERBEROS_KEY_INIT_CMD}"




# Source framework_global.param file to read global parameters

framework_global_param_file=${HOME}/framework_global.param
if [[ ! -f ${framework_global_param_file} ]]; then
    echo "Error: Could not find ${framework_global_param_file}"
    exit 1
else
    echo "Info: Sourcing global config file ${framework_global_param_file}"
    source ${framework_global_param_file}
fi
# HIVE_CMD, BEELINE_CMD

export SPARK_MAJOR_VERSION=2
source /home/yanwy.weiran/.bashrc
export BEELINE_CMD=$BEELINE_CMD
#export python=/usr/bin/python3
