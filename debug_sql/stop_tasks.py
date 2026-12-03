# Databricks notebook source
# Python source notebook. Run from the cloned Databricks Git folder (DBR 14.3+ / serverless).
from pathlib import Path
import json
import sys

# COMMAND ----------
# No __file__ dependency: notebook CWD is its containing Git folder.
_candidates = [Path.cwd(), *Path.cwd().parents]
_repo = next((p for p in _candidates if (p / "config.json").is_file() and (p / "src/configuration.py").is_file()), None)
if _repo is None:
    raise RuntimeError("Run this notebook from the project Git folder so config.json can be located.")
sys.path.insert(0, str(_repo))
sys.path.insert(0, str(_repo / "src"))
from configuration import load_config
config = load_config(_repo)

# COMMAND ----------
from databricks.sdk import WorkspaceClient
dbutils.widgets.text('run_id','','Run ID to cancel')
run_id = dbutils.widgets.get('run_id').strip()
if not run_id.isdigit():
    raise ValueError('Enter the run ID you want to cancel.')
client = WorkspaceClient()
client.jobs.cancel_run(run_id=int(run_id)).result()
print('Cancellation completed. Inspect the run result before restarting the pipeline.')
