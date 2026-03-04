"""
Module Name: deployment.py
Description:
    Deployment utility to remove partitions from a production transaction detail table by banner
    and date/month range, then append backfilled data from a source table.
    Remember to ALWAYS use --dry-run to preview SQL without execution once
Usage:
    spark-submit --master yarn deployment.py \
        --banner CTR FGL \
        --start-date 20250401 \
        --end-date 20260303 \
        --source-table bw_customer_analytics2.dev_xxx_backfill \
        --backup-table bw_customer_analytics2.dev_xxx_backup \
        [--target-table bw_customer_analytics_preprod.prd_cia_transaction_detail] \
        [--dry-run]
Notes:
    - Logical banners (CTR, FGL, etc.) are expanded to physical p_banners via BANNER_MAPPING.
    - If start date ends in "01", partitioning uses p_trans_monthid; otherwise uses p_trans_dateid.
    - Backup stores target table data before deletion for disaster recovery.
    - Delete uses HDFS operations to remove partition directories.
    - Append inserts source data into target table.
    - Schema between source and target tables must match.
    - ALWAYS Use --dry-run to preview SQL without execution once before the actual deployment.
sample cmd:
spark-submit --master yarn development/deployment.py --banner FGL --start-date 20260227 --end-date 20260227 --source-table bw_customer_analytics_preprod.prd_cia_transaction_detail --target-table bw_customer_analytics2.dev_hz_test_deployment_lctp_detail --backup-table bw_customer_analytics2.dev_hz_test_deployment_detail_backup --dry-run
Author:
    Haoyi Zhang
Created On:
	2026-03-02
"""

import argparse
import logging
import sys
import time
import traceback
import yaml
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Tuple
import re
import subprocess
from pyspark import SparkConf, SparkContext
from pyspark.sql import HiveContext

project_root = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(project_root))
from app.configuration.config import CiaTransDetailConfig
from datetime import datetime, timedelta
sys.path.remove(str(project_root))

# Mapping of logical banners to physical p_banners
BANNER_MAPPING = {
	"CTR": ["CTR", "PTY"],
	"FGL": ["SPC", "ATM", "PHL"],
	"MRK": ["MRK"],
	"CTP": ["CTP"],
	"FGLF": ["ATF", "SEF", "SRF", "HOC"],
}


def setup_spark() -> HiveContext:
	conf = SparkConf()
	conf.setAppName("Deployment - backfill to prod")
	conf.set("spark.shuffle.service.enabled", True)
	conf.set("spark.dynamicAllocation.enabled", True)
	conf.set("spark.dynamicAllocation.minExecutors", 25)
	conf.set("spark.dynamicAllocation.maxExecutors", 200)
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


def setup_logging(log_path: Path) -> logging.Logger:
	log_path.parent.mkdir(parents=True, exist_ok=True)
	logger = logging.getLogger("deployment")
	logger.setLevel(logging.INFO)

	formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
	file_handler = logging.FileHandler(log_path)
	file_handler.setFormatter(formatter)
	logger.addHandler(file_handler)
	logger.addHandler(logging.StreamHandler(sys.stdout))
	return logger


def validate_dates(start_date: str, end_date: str) -> None:
	if not (start_date.isdigit() and end_date.isdigit()):
		raise ValueError("Start and end dates must be numeric YYYYMMDD.")
	if len(start_date) != 8 or len(end_date) != 8:
		raise ValueError("Start and end dates must be in YYYYMMDD format.")
	if int(start_date) > int(end_date):
		raise ValueError("Start date must be less than or equal to end date.")


def expand_banners(logical_banners: List[str]) -> List[str]:
	"""Expand logical banners (CTR, FGL, etc.) to physical p_banners."""
	p_banners = []
	for banner in logical_banners:
		if banner not in BANNER_MAPPING:
			raise ValueError(f"Unknown banner: {banner}. Supported banners: {list(BANNER_MAPPING.keys())}")
		p_banners.extend(BANNER_MAPPING[banner])
	return sorted(list(set(p_banners)))  # remove duplicates and sort


def build_filter_clause(logical_banners: List[str], start_date: str, end_date: str) -> str:
	p_banners = expand_banners(logical_banners)
	banner_list = ", ".join([f"'{b}'" for b in p_banners])
    
	# Check if start_date is the first day of a month (YYYYMMDD format)
	if start_date.endswith("01"):
		# Extract year and month: YYYYMMDD -> YYYYMM
		start_month = start_date[:6]
		end_month = end_date[:6]
		return f"p_banner IN ({banner_list}) AND p_trans_monthid BETWEEN '{start_month}' AND '{end_month}'"
	else:
		return f"p_banner IN ({banner_list}) AND p_trans_dateid BETWEEN {start_date} AND {end_date}"


def run_sql(hc: HiveContext, sql: str, dry_run: bool, logger: logging.Logger = None) -> float:
	logger = logger or logging.getLogger("deployment")
	logger.info("Executing SQL: %s", sql.replace("\n", " ").strip())

	if dry_run:
		logger.info("DRY RUN: SQL not executed")
		return 0.0

	start_time = time.time()
	try:
		hc.sql(sql)
		elapsed = time.time() - start_time
		logger.info("SQL execution completed in %.2f seconds", elapsed)
		return elapsed
	except Exception as e:
		elapsed = time.time() - start_time
		logger.error("SQL execution failed after %.2f seconds: %s", elapsed, str(e))
		raise


def split_table_name(table_name: str) -> Tuple[str, str]:
	if "." not in table_name:
		raise ValueError(f"Table name must be qualified as db.table: {table_name}")
	db, table = table_name.split(".", 1)
	return db, table


def table_exists(hc: HiveContext, table_name: str) -> bool:
	db, table = split_table_name(table_name)
	df = hc.sql(f"SHOW TABLES IN {db}")
	return df.filter(df.tableName == table).count() > 0


def get_table_columns(hc: HiveContext, table_name: str) -> List[str]:
	df = hc.sql(f"DESCRIBE {table_name}")
	cols = [row.col_name.strip() for row in df.collect() if row.col_name and not row.col_name.startswith("#")]
	return list(dict.fromkeys([c for c in cols if c and " " not in c]))


def get_partition_counts(hc: HiveContext, table_name: str, where_clause: str, logger: logging.Logger = None) -> Dict[Tuple[str, str], int]:
	logger = logger or logging.getLogger("deployment")
	# p_trans_monthid is used because this is for LCTP detail table
	sql = f"SELECT p_banner, p_trans_monthid, COUNT(1) AS cnt FROM {table_name} WHERE {where_clause} GROUP BY p_banner, p_trans_monthid"
	logger.info("Fetching partition counts for %s", table_name)
	start_time = time.time()
	try:
		df = hc.sql(sql)
		result = {(row.p_banner, str(row.p_trans_monthid)): int(row.cnt) for row in df.collect()}
		elapsed = time.time() - start_time
		logger.info("Partition counts fetched in %.2f seconds: %d partitions", elapsed, len(result))
		return result
	except Exception as e:
		elapsed = time.time() - start_time
		logger.error("Failed to fetch partition counts after %.2f seconds: %s", elapsed, str(e))
		raise


def diff_partition_counts(before: Dict[Tuple[str, int], int], after: Dict[Tuple[str, int], int]) -> Dict[Tuple[str, int], int]:
	keys = set(before.keys()) | set(after.keys())
	delta = {k: after.get(k, 0) - before.get(k, 0) for k in keys}
	return {k: v for k, v in delta.items() if v != 0}


def log_partition_summary(logger: logging.Logger, label: str, counts: Dict[Tuple[str, str], int]) -> None:
	if counts:
		logger.info("%s partition details:", label)
		logger.info("%-10s %-10s %-10s", "Banner", "Month", "Record Count")
		logger.info("-" * 32)
		for (banner, month_id), row_count in sorted(counts.items()):
			logger.info("%-10s %-10s %-10d", banner, month_id, row_count)
	else:
		logger.info("%s has no partitions matching the filter.", label)


def backup_existing(hc: HiveContext, target_table: str, backup_table: str, where_clause: str, dry_run: bool, logger: logging.Logger = None) -> None:
	logger = logger or logging.getLogger("deployment")
	logger.info("Starting backup of %s to %s", target_table, backup_table)
	sql_create = f"CREATE TABLE IF NOT EXISTS {backup_table} LIKE {target_table}"
	run_sql(hc, sql_create, dry_run, logger)

	sql_backup = f"""
		INSERT INTO {backup_table}
		SELECT * FROM {target_table}
		WHERE {where_clause}
	"""
	run_sql(hc, sql_backup, dry_run, logger)
	logger.info("Backup completed")


def generate_month_range(start_month: str, end_month: str) -> List[str]:
	start = datetime.strptime(start_month, "%Y%m")
	end = datetime.strptime(end_month, "%Y%m")

	months = []
	current = start
	while current <= end:
		months.append(current.strftime("%Y%m"))
		# Move to next month
		if current.month == 12:
			current = current.replace(year=current.year + 1, month=1)
		else:
			current = current.replace(month=current.month + 1)

	return months


def generate_date_range(start_date: str, end_date: str) -> List[str]:
	start = datetime.strptime(start_date, "%Y%m%d")
	end = datetime.strptime(end_date, "%Y%m%d")

	dates = []
	current = start
	while current <= end:
		dates.append(current.strftime("%Y%m%d"))
		current += timedelta(days=1)

	return dates


def run_hdfs_delete(path: str, dry_run: bool, logger: logging.Logger = None) -> None:
	logger = logger or logging.getLogger("deployment")
	logger.info("Deleting HDFS path: %s", path)

	if dry_run:
		cmd_path_check = ["hdfs", "dfs", "-ls", "-d", f"{path}"]
		cmd_path_check = "source ~/.bashrc;\n" + " ".join(cmd_path_check)
		result_path_check = subprocess.run(cmd_path_check, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)

		if result_path_check.returncode == 0:
			path_output = result_path_check.stdout.strip()
			hdfs_path = [line for line in path_output.split('\n') for line in line.split(" ") if line.startswith('hdfs://')]
			if hdfs_path:
				logger.info("Path exists: %s", hdfs_path)
		elif "No such file or directory" in result_path_check.stderr or "does not exist" in result_path_check.stderr:
			logger.warning("Path does not exist, will skip: %s", path)
		else:
			logger.error("HDFS path check failed with exit code %d for path %s. Error: %s", result_path_check.returncode, path, result_path_check.stderr)
			raise RuntimeError(f"HDFS path check failed for {path}: {result_path_check.stderr}")

		logger.info("DRY RUN: HDFS delete not executed")
		return

	try:
		cmd = ["hdfs", "dfs", "-rm", "-r", f"{path}"]
		cmd = "source ~/.bashrc;\n" + " ".join(cmd)
		result = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)

		if result.returncode == 0:
			logger.info("Successfully deleted: %s", path)
		elif "No such file or directory" in result.stderr or "does not exist" in result.stderr:
			logger.warning("Path does not exist, skipping: %s", path)
		else:
			logger.error("HDFS delete failed with exit code %d for path %s. Error: %s", result.returncode, path,
							result.stderr)
			raise RuntimeError(f"HDFS delete failed for {path}: {result.stderr}")
	except Exception as e:
		logger.error("Failed to delete HDFS path %s: %s", path, str(e))
		raise


def update_metastore(hc: HiveContext, db: str, table: str, dry_run: bool) -> None:
	logger = logging.getLogger("deployment")
	logger.info("Updating Hive metastore for table: %s.%s", db, table)

	if dry_run:
		logger.info("DRY RUN: Metastore update not executed")
		return

	try:
		hc.sql(f"MSCK REPAIR TABLE {db}.{table}")
		logger.info("Hive metastore updated successfully for %s.%s", db, table)
	except Exception as e:
		logger.error("Failed to update Hive metastore for %s.%s: %s", db, table, str(e))
		raise


def delete_existing(target_table: str, target_table_hdfs_path: str, args: argparse.Namespace, config: dict, logger: logging.Logger = None) -> None:
	logger = logger or logging.getLogger("deployment")
	logger.info("Starting delete from %s", target_table)
    
	logical_banners = config["banner"]
	p_banners = expand_banners(logical_banners)
	logger.info("Expanded banners: %s -> %s", logical_banners, p_banners)
	start_date, end_date = str(config["window"]["start_date"]), str(config["window"]["end_date"])
	
	# Determine partition structure from where_clause
	if start_date.endswith("01"):
		# Extract month range: "p_trans_monthid BETWEEN 'YYYYMM' AND 'YYYYMM'"
		start_month, end_month = start_date[:6], end_date[:6]
		for p_banner in p_banners:
			for month_id in generate_month_range(start_month, end_month):
				path = f"{target_table_hdfs_path}/p_banner={p_banner}/p_trans_monthid={month_id}"
				run_hdfs_delete(path, args.dry_run, logger)
	else:
		# Extract date range: "p_trans_dateid BETWEEN YYYYMMDD AND YYYYMMDD"
		for p_banner in p_banners:
			for date_id in generate_date_range(start_date, end_date):
				path = f"{target_table_hdfs_path}/p_banner={p_banner}/p_trans_monthid=*/p_trans_dateid={date_id}"
				run_hdfs_delete(path, args.dry_run, logger)
	
	logger.info("Delete completed")

def append_backfill(hc: HiveContext, source_table: str, target_table: str, where_clause: str, dry_run: bool, logger: logging.Logger = None) -> None:
	logger = logger or logging.getLogger("deployment")
	logger.info("Starting backfill from %s to %s", source_table, target_table)
	sql = f"""
		INSERT INTO {target_table}
		SELECT * FROM {source_table}
		WHERE {where_clause}
	"""
	run_sql(hc, sql, dry_run, logger)
	logger.info("Backfill completed")


def load_yaml(path):
    with open(path, 'r') as f:
        return yaml.safe_load(f)


def parse_args():
	parser = argparse.ArgumentParser(description="Remove partitions and append backfilled data to prod table")
	# parser.add_argument("--banner", nargs="+", required=True, help="Banner(s) to refresh, e.g., CTR FGL")
	# parser.add_argument("--start-date", required=True, help="Start date (YYYYMMDD)")
	# parser.add_argument("--end-date", required=True, help="End date (YYYYMMDD)")
	# parser.add_argument("--source-table", required=True, help="Backfill source table")
	# parser.add_argument("--backup-table", required=True, help="Backup table to store existing data")
	# parser.add_argument("--target-table", required=False, help="Target prod table")
	parser.add_argument("--release-folder", required=True, help="This release's folder name under the deployment directory")
	parser.add_argument("--skip-backup", action="store_true", help="Skip backup step")
	parser.add_argument("--dry-run", action="store_true", help="Print SQL only, do not execute")
	return parser.parse_args()


def main():
	logger = None
	start_time = datetime.now()
	try:
		args = parse_args()

		config_path = Path(__file__).parent / args.release_folder / "deploy_config.yaml"
		if not config_path.exists():
			raise FileNotFoundError(f"Config file not found at: {config_path}")
		config = load_yaml(config_path)

		start_date = str(config["window"]["start_date"])
		end_date = str(config["window"]["end_date"])
		validate_dates(start_date, end_date)

		hc = setup_spark()
		lctp_config = CiaTransDetailConfig(env="prd")
		target_table = config["tables"]["target_table"] or lctp_config.TRANSACTION_DETAIL["prd"]
		if target_table.split(".")[0] == "bw_customer_analytics_preprod":
			target_table_hdfs_path = lctp_config.HDFS_PATH["prd"] + target_table.split(".")[1]
		elif target_table.split(".")[0] == "bw_customer_analytics2":
			target_table_hdfs_path = lctp_config.HDFS_PATH["dev"] + target_table.split(".")[1]
		else:
			raise ValueError("Unsupported database in target table. " \
			"Only support tables in analytics2 or analytics_preprod. Job aborting...")

		if args.dry_run:
			default_log_dir = Path(__file__).parent / "log"
			default_log_file = default_log_dir / f"deployment_{datetime.now().strftime('%Y%m%d')}.log"
			logger = setup_logging(default_log_file)
		else:
			default_log_dir = Path(__file__).parent / args.release_folder
			default_log_file = default_log_dir / f"{config['release']}_deployment.log"
			logger = setup_logging(default_log_file)
		logger.info("="*100)
		logger.info("Deployment started at %s", start_time.isoformat())

		where_clause = build_filter_clause(config["banner"], start_date, end_date)
		logger.info("Target table HDFS path: %s", target_table_hdfs_path)
		logger.info("Target table: %s", target_table)
		logger.info("Source table: %s", config["tables"]["source_table"])
		logger.info("Backup table: %s", config["tables"]["backup_table"])
		logger.info("Filter: %s", where_clause)
		logger.info("Dry run: %s", args.dry_run)

		if not args.dry_run:
			print("="*100)
			print("PLEASE REVIEW THE CONFIGURATION ABOVE CAREFULLY")
			if not args.skip_backup:
				print("!!!! DO YOU NEED TO BACKUP THE TARGET TABLE !!!!")
			print("="*100)
			print(f"Script will wait for 60 seconds before execution.")
			time.sleep(60)

		for tbl in [target_table, config["tables"]["source_table"]]:
			if not table_exists(hc, tbl):
				raise ValueError(f"Table does not exist: {tbl}")
		logger.info("Table existence checks passed")

		source_cols = get_table_columns(hc, config["tables"]["source_table"])
		target_cols = get_table_columns(hc, target_table)
		if source_cols != target_cols:
			logger.warning("Source columns difference: %s", set(source_cols) - set(target_cols))
			logger.warning("Target columns difference: %s", set(target_cols) - set(source_cols))
			raise ValueError("Source and target schema do not match. Use explicit column mapping.")
		logger.info("Schema validation passed")

		source_counts = get_partition_counts(hc, config["tables"]["source_table"], where_clause, logger)
		log_partition_summary(logger, "Source", source_counts)
		if not source_counts:
			raise ValueError("Source table has no data for the given range.")

		# target table's count before delete and append backfilled data
		target_counts_before = get_partition_counts(hc, target_table, where_clause, logger)
		log_partition_summary(logger, "Target before delete", target_counts_before)

		# The backup table should be initially empty/non-existent
		if table_exists(hc, config["tables"]["backup_table"]):
			# if not empty, check record count to see if backup table already has PRD data backuped
			backup_counts_before = get_partition_counts(hc, config["tables"]["backup_table"], where_clause, logger)
		else:
			# if empty, initialize counts to 0 for all partitions in the filter to compare backup table's data before and after
			backup_counts_before = {k: 0 for k in (set(target_counts_before.keys()) | set(source_counts.keys()))}
		log_partition_summary(logger, "Backup before append", backup_counts_before)

		if not args.skip_backup:
			backup_existing(hc, target_table, config["tables"]["backup_table"], where_clause, args.dry_run, logger)
		if not args.dry_run and not args.skip_backup:
			backup_counts_after = get_partition_counts(hc, config["tables"]["backup_table"], where_clause, logger)
			backup_delta = diff_partition_counts(backup_counts_before, backup_counts_after)
			log_partition_summary(logger, "Backup after append", backup_counts_after)
			log_partition_summary(logger, "Backup rows appended", backup_delta)
			if backup_delta != target_counts_before:
				raise ValueError("Backup per-partition counts do not match target rows for the range.")

		delete_existing(target_table, target_table_hdfs_path, args, config, logger)
		update_metastore(hc, target_table.split(".")[0], target_table.split(".")[1], args.dry_run)
		if not args.dry_run:
			target_after_delete = get_partition_counts(hc, target_table, where_clause, logger)
			log_partition_summary(logger, "Target after delete", target_after_delete)
			if target_after_delete:
				raise ValueError("Delete did not remove all rows in target range.")

		append_backfill(hc, config["tables"]["source_table"], target_table, where_clause, args.dry_run, logger)
		if not args.dry_run:
			target_after_insert = get_partition_counts(hc, target_table, where_clause, logger)
			log_partition_summary(logger, "Target after backfill", target_after_insert)
			if target_after_insert != source_counts:
				raise ValueError("Target per-partition counts do not match source after backfill.")

		elapsed = (datetime.now() - start_time).total_seconds()
		logger.info("="*100)
		logger.info("Deployment completed successfully at %s (duration: %.2f seconds)", datetime.utcnow().isoformat(), elapsed)
	except Exception as e:
		elapsed = (datetime.now() - start_time).total_seconds()
		if logger:
			logger.error("="*100)
			logger.error("Deployment failed at %s (duration: %.2f seconds)", datetime.utcnow().isoformat(), elapsed)
			logger.error("Error: %s", str(e))
			logger.error("Traceback: %s", traceback.format_exc())
		else:
			print(f"Deployment failed before logger initialization: {e}", file=sys.stderr)
			traceback.print_exc()
		raise


if __name__ == "__main__":
	main()
