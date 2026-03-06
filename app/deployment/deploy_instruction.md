# Deployment Instructions

This instruction file is for any production deployment that requires a ***backfill***.

Please follow instruction below:

## Prerequisites

### Pre-Production Validation
- Feature changes must be tested, validated, and code-reviewed with a peer
- Backfill dataset must be prepared and vetted
- Deployment folder `lctp_yyyymmdd` must be created with:
  - Configuration and bash scripts
  - Completed dry-run with logs reviewed

### Pre-Deployment Steps
1. Create the deployment folder (`lctp_yyyymmdd`) and files under the deployment directory
2. Run `deployment.py` with the `--dry-run` flag
3. Review dry-run results with Ye (see [Dry-Run Checklist](#dry-run-checklist))
4. Address any issues before proceeding
5. Push all changes to the feature branch
6. Create a pull request to merge into master

## Production Deployment

1. Navigate to the production `prd_cia_trans_detail` folder
2. Run `git fetch` and `git pull master`
3. Manually trigger the Airflow DAG for the ongoing run
4. Validate the data in the ongoing run
5. Review validation results with Ye
6. Navigate to `app/deployment/lctp_yyyymmdd`
7. Run `bash lctp_yyyymmdd.sh`
8. Check result of this backfill by reviewing the log file
9. `lctp_yyyymmdd_deployment.log` log should be created. Please manually upload this log file to ADO

## Dry-Run Checklist

Before production deployment, verify the following in the dry-run log:
- Table names are correct
- Filters include correct banners and time ranges
- Record counts are accurate
- **HDFS paths scheduled for deletion are correct**
- **SQL queries are correct** (search for `Executing SQL:` in logs)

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
