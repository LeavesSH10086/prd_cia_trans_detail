"""
Module Name: cleanup_dev_tables.py
Description:
    Command-line utility to safely delete unused development tables and their HDFS data.
    
Main Features:
    - Lists all dev tables based on the current dev.yaml configuration.
    - Supports selective deletion via --delete argument or exclusion via --exclude.
    - Validates table existence in Hive and HDFS before deletion.
    - Prompts for user confirmation with configurable wait time before deletion.
    - Drops Hive tables and removes associated HDFS data independently.
    
Usage:
    spark-submit --master yarn cleanup_dev_tables.py [--exclude table1 table2 ... | --delete table3 table4 ...]
    
Arguments:
    --exclude   : Optional. List of table names to exclude from deletion.
    --delete    : Optional. List of table names to delete. If not provided, all dev tables will be considered for deletion (except those in --exclude).
Example:
    spark-submit --master yarn cleanup_dev_tables.py --exclude bw_customer_analytics2.dev_hz_myfeature_tmp_table
    spark-submit --master yarn cleanup_dev_tables.py --delete bw_customer_analytics2.dev_hz_myfeature_tmp_table
    
Notes:
    - Intended for 'dev' environment only. Script hardcodes env='dev' to prevent accidental deletions.
    - Requires valid dev.yaml configuration in the development directory.
    - Performs pre-deletion confirmation with configurable wait time from dev.yaml.
    
Author:
    Haoyi Zhang
Created On:
    2026-01-19
"""

import sys
import os
import time
import yaml
import subprocess
import argparse
from pyspark import SparkConf, SparkContext
from pyspark.sql import HiveContext
sys.path.append(os.getcwd())

from pathlib import Path

project_root = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(project_root))
from app.configuration.config import CiaTransDetailConfig
sys.path.remove(str(project_root))

DEVELOPMENT_DIR = Path(__file__).parent

def setup_spark():
    # """
    # Set up and return a Spark HiveContext for table operations.
    # """

    conf = SparkConf()
    conf.setAppName("Delete unused tables")
    minExecutors = 25
    maxExecutors = 200
    conf.set("spark.shuffle.service.enabled", True)
    conf.set("spark.dynamicAllocation.enabled", True)
    conf.set("spark.dynamicAllocation.minExecutors", minExecutors)
    conf.set("spark.dynamicAllocation.maxExecutors", maxExecutors)
    conf.set("spark.dynamicAllocation.enabled", True)

    conf.set("spark.executor.memory", "20g")
    conf.set("spark.driver.memory", "30g")
    conf.set("spark.driver.cores", 4)
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    hc = HiveContext(sc)
    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    hc.sql("SET hive.mapred.supports.subdirectories=true")
    hc.sql("SET mapreduce.input.fileinputformat.input.dir.recursive=true")
    
    return hc

def load_yaml(path):
    with open(path, 'r') as f:
        return yaml.safe_load(f)

def get_dev_tables(config):
    """
    Returns a list of all dev table names from a CiaTransDetailConfig instance.
    Only includes attributes that are dicts with a 'dev' key.
    """ 
    
    exclude_lst = ['env', 'prefix', 'feature_change', 'STORE_LOOKUP', 'PHL_CTFS_STORE_MAP', 'BASE_ECTM_ITEM_CHANGE_FCT', 'FGLF_PRODUCT_ITEM_FCT', 'HDFS_PATH']
    dev_tables = []
    for attr in dir(config):
        if attr.startswith("__") or attr in exclude_lst:
            continue
        value = getattr(config, attr)
        if isinstance(value, dict) and 'dev' in value:
            dev_tables.append(value['dev'])
    return dev_tables

def confirm_and_get_tables_to_delete(config, dev_tables, excluded_tables):
    """
    Print exclusion info, confirm with user, and return list of tables to delete.
    """
    dev_tobe_deleted = [tbl for tbl in dev_tables if tbl not in excluded_tables]
    print("\n" + "="*100)
    if excluded_tables:
        print("Excluding the following tables from deletion:")
        print("-"*100)
        for tbl in excluded_tables:
            if tbl in dev_tables:
                print(tbl)
            else:
                print(f"Error: Excluded table +++ {tbl} +++ not found in dev tables. Please review your table name or the dev.yaml configuration.")
                sys.exit(1)
    else:
        print("No tables are excluded from deletion.")

    print("\n" + "="*100)
    print("Here is the list of dev tables to be deleted: ")
    print("-"*100)
    for tbl in dev_tobe_deleted:
        print(tbl)
    print("\n" + "="*100)

    wait_time = config["env"]["dev"]["delete_wait_time"]
    warnings = 4
    interval = wait_time / warnings

    print(f"The program will sleep {wait_time} seconds before deleting tables. If error found, Ctrl+C to exit.")
    for i in range(warnings):
        print(f"{interval * (warnings - i)} seconds before deleting tables.")
        time.sleep(interval)

    print("Proceeding with deletion...")
    return dev_tobe_deleted

def table_exists(hc, db, table):
    """
    Check if a table exists in the given database using HiveContext.
    """
    df = hc.sql(f"SHOW TABLES IN {db}")
    return df.filter(df.tableName == table).count() > 0

def hdfs_exists(path, tblname):
    """
    Check if HDFS path for a table exists.
    """
    cmd = ["hdfs", "dfs", "-ls", f"{path}{tblname}"]
    cmd = "source ~/.bashrc;\n" + " ".join(cmd)
    result = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    print(result.stdout)
    return result.returncode == 0

def delete_table(hc, db, table, hdfs_path):
    """
    Drop table from Hive and delete its HDFS data if present.
    """
    skipped = 0
    print('-'*100)
    if table_exists(hc, db, table):
        print(f"Dropping table {db}.{table}...")
        hc.sql(f"DROP TABLE IF EXISTS {db}.{table}")
    else:
        skipped += 1
        print(f"Table {db}.{table} metadata does not exist. Skipping DROP TABLE.")

    if hdfs_exists(hdfs_path, table):
        print(f"Deleting HDFS data at {hdfs_path}{table}...")
        cmd = ["hdfs", "dfs", "-rm", "-r", f"{hdfs_path}{table}"]
        cmd = "source ~/.bashrc;\n" + " ".join(cmd)
        result = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        print(result.stdout)
    else:
        skipped += 1
        print(f"HDFS data at {hdfs_path}{table} does not exist. Skipping HDFS deletion.")

    if skipped == 2:
        print(f"Both metadata and HDFS data for table {db}.{table} do not exist. Nothing to delete.")
    else:
        print(f"Table {db}.{table} metadata and its HDFS data have been deleted.")

def print_config(config, mode):
    print("="*100)
    print("PLEASE REVIEW THE CONFIGURATION BELOW CAREFULLY")
    print("Current configuration:")
    print(f"Developer prefix: {config['env'][mode]['prefix']}")
    print(f"Feature name: {config['env'][mode]['feature_change']}")
    print("="*100)
    print(f"Script will wait for {config['env'][mode]['run_wait_time']} seconds before execution.")
    time.sleep(config['env'][mode]['run_wait_time'])

def get_args():
    parser = argparse.ArgumentParser(description="Delete unused dev tables")
    parser.add_argument("--exclude", nargs="*", help="List of tables to exclude from deletion")
    parser.add_argument("--delete", nargs="*", help="List of tables to delete")
    args, _ = parser.parse_known_args()

    if args.delete == []:
        parser.error("At least one table must be specified for deletion using --delete")

    return args

def main():
    args = get_args()
    excluded_tables = args.exclude if args.exclude else []
    hc = setup_spark()

    config_path = DEVELOPMENT_DIR / "dev.yaml"
    config = load_yaml(config_path)
    print_config(config, mode="dev")

    # env is hardcoded to 'dev' for this script. Not intended to delete any tables from prd or qat.
    constants = CiaTransDetailConfig(env='dev')
    dev_tables = get_dev_tables(constants)
    hdfs_path = constants.HDFS_PATH['dev']

    # if given list of tables to delete. Check the table names
    if args.delete:
        for full_table_name in args.delete:
            if full_table_name not in dev_tables:
                print(f"Error: Table +++ {full_table_name} +++ not found in dev tables. Please review your table name or the dev.yaml configuration.")
                sys.exit(1)
        dev_tables = args.delete

    dev_tobe_deleted = confirm_and_get_tables_to_delete(config, dev_tables, excluded_tables)
    for full_table_name in dev_tobe_deleted:
        dbname, tblname = full_table_name.split('.')
        delete_table(hc, dbname, tblname, hdfs_path)


if __name__ == '__main__':
    main()