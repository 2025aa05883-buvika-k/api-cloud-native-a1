"""
Deploys the flow to Prefect Cloud with a 2-minute schedule (assignment item 1.5, DataOps).

Prereq (once):  prefect cloud login
Then:           python deploy.py     <- leave this running; it executes the scheduled runs

Runs and logs appear live on the Prefect Cloud dashboard.
"""
import config
from pipeline import ds_pipeline

if __name__ == "__main__":
    ds_pipeline.serve(
        name=config.DEPLOYMENT_NAME,
        interval=config.SCHEDULE_SECONDS,  # every 120 seconds
        tags=["assignment-1", "data-pipeline"],
    )
