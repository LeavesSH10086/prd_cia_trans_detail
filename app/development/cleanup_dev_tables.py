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


def get_all_table_types(hc, full_table_names):
    """
    Efficiently get types for only the necessary tables via Spark catalog.
    Filters to only databases that contain tables to be deleted.
    Returns a dict mapping full_table_name -> 'table' or 'view'.
    If metadata is unavailable for a table, caller defaults it to 'table'.
    """
    object_types = {}

    if not full_table_names:
        return object_types

    # Extract unique databases and target tables from the delete list.
    databases = set()
    table_map = {}  # Map of db -> set of target table names

    for full_table_name in full_table_names:
        db, table = full_table_name.split('.')
        databases.add(db)
        if db not in table_map:
            table_map[db] = set()
        table_map[db].add(table)

    # Query Spark catalog only for required databases.
    spark = hc.sparkSession
    for db in databases:
        target_tables = table_map.get(db, set())
        try:
            for tbl in spark.catalog.listTables(db):
                if tbl.name not in target_tables:
                    continue

                full_name = f"{db}.{tbl.name}".lower()
                table_type = (tbl.tableType or "").upper()
                if "VIEW" in table_type:
                    object_types[full_name] = 'view'
                else:
                    object_types[full_name] = 'table'
        except Exception as e:
            # If a database cannot be listed, keep going. Missing entries default to 'table'.
            print(f"Warning: Could not list tables for database {db}: {str(e)[:100]}")

    if object_types:
        table_count = sum(1 for obj_type in object_types.values() if obj_type == 'table')
        view_count = len(object_types) - table_count
        print("\n" + "-"*100)
        print(
            f"Successfully fetched types for {len(object_types)} objects from Spark catalog "
            f"({table_count} tables, {view_count} views)."
        )

    return object_types

def hdfs_exists(path, tblname):
    """
    Check if HDFS path for a table exists.
    """
    cmd = ["hdfs", "dfs", "-ls", f"{path}{tblname}"]
    cmd = "source ~/.bashrc;\n" + " ".join(cmd)
    result = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    print(result.stdout)
    return result.returncode == 0

def delete_table(hc, db, table, hdfs_path, object_types, dry_run=False):
    """
    Drop table or view from Hive and delete its HDFS data if present.
    """
    print('-'*100)
    full_table_name = f"{db}.{table}".lower()

    # Default to table when metadata is missing.
    obj_type = object_types.get(full_table_name, 'table')

    if obj_type == 'view':
        print(f"Detected VIEW: {db}.{table}")
        if dry_run:
            print(f"[DRY RUN] Would drop view {db}.{table}.")
        else:
            print(f"Dropping view {db}.{table}...")
            hc.sql(f"DROP VIEW IF EXISTS {db}.{table}")
        print(f"Skipping HDFS deletion for view {db}.{table}.")
        return

    print(f"Detected TABLE: {db}.{table}")
    if dry_run:
        print(f"[DRY RUN] Would drop table {db}.{table}.")
    else:
        print(f"Dropping table {db}.{table}...")
        hc.sql(f"DROP TABLE IF EXISTS {db}.{table}")

    if hdfs_exists(hdfs_path, table):
        if dry_run:
            print(f"[DRY RUN] Would delete HDFS data at {hdfs_path}{table}.")
        else:
            print(f"Deleting HDFS data at {hdfs_path}{table}...")
            cmd = ["hdfs", "dfs", "-rm", "-r", f"{hdfs_path}{table}"]
            cmd = "source ~/.bashrc;\n" + " ".join(cmd)
            result = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            print(result.stdout)
    else:
        print(f"HDFS data at {hdfs_path}{table} does not exist. Skipping HDFS deletion.")

    print(f"Finished processing {db}.{table}.")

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
    parser.add_argument("--dry-run", action="store_true", help="Preview actions without dropping metadata or deleting HDFS data")
    args, _ = parser.parse_known_args()

    if args.delete == []:
        parser.error("At least one table must be specified for deletion using --delete")

    return args

def main():
    args = get_args()
    excluded_tables = args.exclude if args.exclude else []
    dry_run = args.dry_run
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

    if dry_run:
        print("\n" + "="*100)
        print("DRY RUN mode enabled: no DROP or HDFS delete commands will be executed.")
        print("="*100)
    
    # Fetch all table types at once (much more efficient than per-table queries)
    print("\n" + "="*100)
    print("Fetching object types for all tables (batch query)...")
    print("="*100)
    object_types = get_all_table_types(hc, dev_tobe_deleted)

    # Separate views and tables for ordered deletion (drop views first to avoid resolution errors)
    # Only confirmed views go to views_to_delete; everything else (including tables with no metadata) goes to tables_to_delete
    views_to_delete = [
        full_table_name for full_table_name in dev_tobe_deleted
        if object_types.get(full_table_name.lower(), 'table') == 'view'
    ]
    tables_to_delete = [
        full_table_name for full_table_name in dev_tobe_deleted
        if full_table_name not in views_to_delete
    ]

    # Drop views first, then tables
    print("\n" + "="*100)
    print("Dropping views...")
    print("="*100)
    for full_table_name in views_to_delete:
        dbname, tblname = full_table_name.split('.')
        delete_table(hc, dbname, tblname, hdfs_path, object_types, dry_run=dry_run)

    print("\n" + "="*100)
    print("Dropping tables...")
    print("="*100)
    for full_table_name in tables_to_delete:
        dbname, tblname = full_table_name.split('.')
        delete_table(hc, dbname, tblname, hdfs_path, object_types, dry_run=dry_run)


if __name__ == '__main__':
    main()