"""
Module Name: run.py
Description:
    This module provides a command-line interface to orchestrate the execution of HQL and PySpark scripts 
    for the LCTP detail pipeline. It supports running individual scripts, chains of scripts, or all scripts 
    in a predefined order, with parameter overrides and environment-specific configurations.
Main Features:
    - Loads configuration from YAML file.
    - Supports running scripts individually, in chains, or all at once.
    - Handles parameter parsing and overrides for scripts (single script only).
    - Provides detailed logging of script execution and configuration.
Usage:
    python run.py --mode <qat|prd|dev> [--script <script_name> [--param KEY=VALUE ...] | --chain <script1 script2 ...> | --run-all [--banner <CTR|MRK|FGL|FGLF|CTP|CTP_REBRAND>] [--skip-CTFS]]
    --mode      : Required. Specifies the environment mode (qat, prd, or dev).
    --script    : Optional. Run a single script by filename.
    --chain     : Optional. Run a chain of scripts by filenames (in order).
    --run-all   : Optional. Run all scripts in the predefined execution order.
    --param     : Optional. Override script parameters (either all KEY=VALUE or all positional). 
                  Only support overriding single script parameters unless the chain of scripts uses the same parameters.
    --banner    : Optional. Specify which banner's scripts to run when using --run-all. Required if --run-all is specified.
    --skip-CTFS : Optional. Whether to skip running CTFS & precursor scripts when using --run-all. Default is false (i.e., run CTFS & precursor).
Example:
    python run.py --mode dev --script step_1a_ctr_pos_setup.hql
    python run.py --mode dev --chain step_1a_ctr_pos_setup.hql step_3a_ctr_pos_stg.hql
    python run.py --mode dev --run-all --banner CTR MRK
Notes:
    - Ensure that the required directories (services, extractor, configuration) and configuration files exist.
    - The script expects a configuration YAML file (e.g., dev.yaml) with environment and parameter mappings.
    - If you are running step 3 scripts that depend on CTFS tables, please ensure that CTFS 2a and 2b have been executed at least once.
    - If you are running step 4 scripts that depend on precursor, please ensure that precursor step4 has been executed at least once.
Author:
    Haoyi Zhang
Created On:
    2026-01-16
"""

import os
import sys
import subprocess
from pathlib import Path
import argparse
import yaml
import time

# ================== Constants ==================
SERVICES_DIR = Path(__file__).parent.parent / "services"
EXTRACTOR_DIR = Path(__file__).parent.parent / "extractor"
CONFIG_DIR = Path(__file__).parent.parent / "configuration"
DEVELOPMENT_DIR = Path(__file__).parent
EXCLUDE_SCRIPTS = ["__init__.py"]
BEELINE_CMD = ["/usr/bin/beeline", "-u", "'jdbc:hive2://hadoop-knox.idm.ad.ctc:443/default;ssl=true;transportMode=http;httpPath=gateway/hive-krb/hive;principal=HTTP/_HOST@CORP.AD.CTC'"]

# ================== Execution Order ==================
# Define the execution order of scripts
# 1. CTFS & precursor scripts
# 2. CTR, MRK, FGL, FGLF, CTP, CTP_REBRAND scripts
# 3. Final script
exe_order = {
    "CTR": [
        "step_1a_ctr_pos_setup.hql",
        "step_3a_ctr_pos_stg.hql",
        "step_4a_ctr_prdt_issuance.py"
    ],
    "FGL": [
        "step_1c_fgl_css_setup.hql",
        "step_3c_fgl_css_pos_stg.hql",
        "step_4bc_fgl_prdt_issuance.py"
    ],
    "MRK": [
        "step_1d_mks_setup.hql",
        "step_3d_mks_pos_stg.hql",
        "step_4d_mks_prdt_issuance.py"
    ],
    "FGLF":[
        "step_1e_fglf_setup.hql",
        "step_3e_fglf_pos_stg.hql",
        "step_4e_fglf_prdt_issuance.py"
    ],
    "CTP": [
        "step_1f_ctp_pos_setup.hql",
        "step_3f_ctp_pos_stg.hql",
        "step_4f_ctp_prdt_issuance.py"
    ],
    "CTP_REBRAND": [
        "step_1g_ctp_rebrand_pos_setup.hql",
        "step_4g_ctp_rb_prdt_issuance.py"
    ],
    "CTFS": [
        "step_2a_ctfs_summary.py",
        "step_2b_ctfs_stg_md5.hql"
    ],
    "PRECURSOR": [
        "step4_precursor.py"
    ],
    "FINAL": [
        "step_5_create_final_table.py"
    ]
}

# ================== Helper Functions ==================
def load_yaml(path):
    with open(path, 'r') as f:
        return yaml.safe_load(f)

def parse_params(param_list):
    """
    Parse user input parameters into a dictionary.
    """
    if not param_list:
        return {}
    has_eq = ["=" in p for p in param_list]
    if all(has_eq):
        # All key=value
        params = {}
        for p in param_list:
            k, v = p.split("=", 1)
            params[k] = v
        return params
    elif not any(has_eq):
        # All positional
        return {str(i): v for i, v in enumerate(param_list)}
    else:
        print("All --param values must be either all KEY=VALUE or all positional (no =). Mixed usage is not allowed.")
        sys.exit(1)

def find_script_path(script_name, scripts):
    if script_name not in scripts:
        raise FileNotFoundError(f"Script {script_name} not found in available scripts.")
    return scripts[script_name]

# ================== Core Pipeline Functions ==================
def get_all_scripts():
    if not SERVICES_DIR.exists():
        raise FileNotFoundError(f"Services directory not found: {SERVICES_DIR}")
    if not EXTRACTOR_DIR.exists():
        raise FileNotFoundError(f"Extractor directory not found: {EXTRACTOR_DIR}")

    scripts = {}
    for f in SERVICES_DIR.glob("*.hql"):
        if f.name not in EXCLUDE_SCRIPTS:
            scripts[f.name] = f.resolve()
    for f in EXTRACTOR_DIR.glob("*.py"):
        if f.name not in EXCLUDE_SCRIPTS:
            scripts[f.name] = f.resolve()
    return scripts

def get_script_params(script_name, script_param_mapping, user_params):
    """
    Get script parameters. Default parameter taken from dev.yaml unless overridden by user.
    """
    if user_params:
        print(f"Using user's parameters for {script_name}: {user_params}")
        return user_params
    
    # Get default params from configuration, empty if none
    defaults = script_param_mapping.get(script_name, {})
    print(f"Default parameters for {script_name} ==> {defaults}")

    if isinstance(defaults, list):
        return {str(i): v for i, v in enumerate(defaults)}
    return defaults.copy()

def run_script(script_path, params, mode, prefix, feature_change):
    if script_path.suffix == ".hql":
        cmd = ["beeline", "-f", str(script_path)]
        for k, v in params.items():
            cmd += ["--hivevar", f"{k}={v}"]
        tbl_prefix = mode
        if mode == "dev":
            tbl_prefix += f"_{prefix}_{feature_change}"
        cmd += ["--hivevar", f"ENV={tbl_prefix}"]
    elif script_path.suffix == ".py":
        cmd = ["spark-submit", "--master", "yarn", str(script_path)]
        for v in params.values():
            cmd += [str(v)]
        cmd += [mode]
    else:
        print(f"Unknown script type: {script_path}")
        sys.exit(1)

    cmd = "source ~/.bashrc;\n" + " ".join(cmd)
    print(f"Running: {cmd}")
    result = subprocess.Popen(cmd, shell=True)

    result.wait()
    if result.returncode != 0:
        print(f"Script failed: {script_path}")
        sys.exit(result.returncode)

def run_all_helper(group, scripts, script_param_mapping, mode, user_prefix, user_feature_change):
    print(f"Running {group}...")
    for script in exe_order[group]:
        script_path = find_script_path(script, scripts)
        params = get_script_params(script, script_param_mapping, None)
        run_script(script_path, params, mode, user_prefix, user_feature_change)
    print(f"Finished with {group}")

def print_config(config, mode):
    print("="*100)
    print("PLEASE REVIEW THE CONFIGURATION BELOW CAREFULLY")
    print("Current configuration:")
    print(f"Developer prefix: {config['env'][mode]['prefix']}")
    print(f"Feature name: {config['env'][mode]['feature_change']}")
    print(f"Refresh window:")
    print(f"\t{config['window']['start_date']['dashed']} ~ {config['window']['end_date']['dashed']}")
    print(f"\t{config['window']['start_date']['timestamp']} ~ {config['window']['end_date']['timestamp']}")
    print("="*100)
    print(f"Script will wait for {config['env'][mode]['run_wait_time']} seconds before execution.")
    time.sleep(config['env'][mode]['run_wait_time'])

def get_args():
    parser = argparse.ArgumentParser(description="Run HQL/PySpark scripts for LCTP detail pipeline.")
    # parser.add_argument("--mode", required=True, choices=["qat", "prd", "dev"], help="Mode to run in: qat, prd, or dev. This field is required.")
    parser.add_argument("--mode", required=True, choices=["dev"], help="Mode to run in: qat, prd, or dev. This field is required.")
    parser.add_argument("--param", required=False, nargs="+", help="Parameter to override as KEY=VALUE or positional. This can only be used with --script. Cannot be mixed. Can be used multiple times. Please do not include prd/qat/dev in it.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--script", help="Run a single script by filename")
    group.add_argument("--chain", nargs="+", help="Run a chain of scripts by filenames (in order)")
    group.add_argument("--run-all", action="store_true", help="Run all scripts in predefined order")
    parser.add_argument("--banner", nargs="+", choices=["CTR", "MRK", "FGL", "FGLF", "CTP", "CTP_REBRAND"], required=False, help="Extra parameter only for --run-all mode.")
    parser.add_argument("--skip-CTFS", default=False, action="store_true", help="Whether to run CTFS & precursor scripts. This is only for --run-all mode. Default to true.")
    
    args = parser.parse_args()

    if args.skip_CTFS and not args.run_all:
        parser.error("--skip-CTFS can only be used with --run-all.")
    if args.banner and not args.run_all:
        parser.error("--banner can only be used with --run-all.")
    if args.run_all and not args.banner:
        parser.error("--banner is required when --run-all is specified.")
    return args

def main():
    args = get_args()
    mode = args.mode.lower()
    scripts = get_all_scripts()

    # Default script params stored in dev.yaml
    config_path = DEVELOPMENT_DIR / "dev.yaml"
    config = load_yaml(config_path)
    script_param_mapping = config["params"]
    user_params = parse_params(args.param)
    user_prefix = config['env'][mode]['prefix']
    user_feature_change = config['env'][mode]['feature_change']

    print_config(config, mode)

    if args.script:
        script_path = find_script_path(args.script, scripts)
        print(f"Script: {args.script}\nScript path: {script_path}")
        params = get_script_params(args.script, script_param_mapping, user_params)
        run_script(script_path, params, mode, user_prefix, user_feature_change)
    elif args.chain:
        print(f"Running chain: {args.chain}")
        script_path = {}
        # Get all script's path and validate the script name before executing them one by one
        for script in args.chain:
            script_path[script] = find_script_path(script, scripts)
        print("All scripts are valid")

        for key, value in script_path.items():
            print("================================"*10)
            print(f"Script: {key}\nScript path: {value}")
            params = get_script_params(key, script_param_mapping, user_params)
            run_script(value, params, mode, user_prefix, user_feature_change)
    elif args.run_all:
        print("Start running all scripts in predefined order...")
        print(f"If skipping CTFS & precursor: {args.skip_CTFS}")
        if not args.skip_CTFS:
            for group in ["CTFS", "PRECURSOR"]:
                run_all_helper(group, scripts, script_param_mapping, mode, user_prefix, user_feature_change)

        if args.mode == "dev":
            # run final table creation script before we run step 4 so that step 4 scripts can depend on it
            print("Running step 5 to create final table before step 4 scripts.")
            run_all_helper("FINAL", scripts, script_param_mapping, mode, user_prefix, user_feature_change)

        banner_list = args.banner
        print(f"Banner parameters for --run-all: {banner_list}")
        for group in banner_list:
            run_all_helper(group, scripts, script_param_mapping, mode, user_prefix, user_feature_change)

        run_all_helper("FINAL", scripts, script_param_mapping, mode, user_prefix, user_feature_change)
    else:
        print("No script specified. Use --script, --chain, --run-all, or --from-script.")
        sys.exit(1)


if __name__ == "__main__":
    main()