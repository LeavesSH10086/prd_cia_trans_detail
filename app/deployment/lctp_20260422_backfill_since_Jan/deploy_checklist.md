# Deployment Instructions and Checklist

This instruction file is for any production deployment that requires a ***backfill***.

The backfill could be:
1. A ***complete backfill*** to recover or correct all data in selected banners and time range.
2. A ***partial backfill*** to correct specific transactions (e.g. transactions under a specific store).

This deployment has <span style="color:red">an extra step in red</span>

Please follow the instructions below and check completed tasks/steps:

## Prerequisites

### Testing and Validation
- [x] Feature changes must be tested, validated, and code-reviewed within team
- [x] Backfill table must be prepared
- [x] Key metrics check completed and validated
- [x] Thorough regression test has been conducted
- [x] Reviewed by Manager
- [x] Reviewed by AVP (if needed)

## Deployment Preparation

### Pre-Deployment Steps
1. [x] Deployment folder `lctp_yyyymmdd` must be created with:
    - [x] `deploy_checklist.md`
    - [x] `deploy_config.yaml`
    - [x] deployment bash script
2. [x] Run `deployment.py` with the `--dry-run` flag
3. [x] Review dry-run results with Ye (see [Dry-Run Checklist](#dry-run-checklist))
4. [x] Address any issues before proceeding
5. [x] Push all changes to the feature branch
6. [x] Create a pull request to merge into master

### Dry-Run Checklist

Before production deployment, verify the following in the dry-run log:
- [x] Table names are correct
- [x] Filters include correct banners and time ranges
- [x] Record counts are accurate
- [x] **HDFS paths scheduled for deletion are correct**
- [x] **SQL queries are correct** (search for `Executing SQL:` in logs)

## Production Deployment

1. Navigate to the production `prd_cia_trans_detail` folder
2. Run `git fetch` and `git pull master`
3. <span style="color:red">**Update airflow dag to use prd script for step4_precursor instead of qat script**</span>
4. Manually trigger the Airflow DAG for the ongoing run
5. Validate the data in the ongoing run
6. Review validation results with Ye
7. Navigate to `app/deployment/lctp_yyyymmdd`
8. Run `bash lctp_yyyymmdd.sh`
9. Check result of this backfill by reviewing the log file
10. Confirm `lctp_yyyymmdd_deployment.log` is created, then manually upload this log file to ADO


## Commands

**Dry run** (from the deployment folder):
```
spark-submit --master yarn deployment.py --dry-run --release-folder lctp_yyyymmdd
```

**Production run** (prepared in `lctp_yyyymmdd.sh`):
```
spark-submit --master yarn deployment.py --release-folder lctp_yyyymmdd
```

⚠️ Execute the production command only during supervised deployment.
