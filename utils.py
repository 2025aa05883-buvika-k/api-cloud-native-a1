"""Small helpers shared by all stages."""
import logging


def get_logger():
    """Return Prefect's run logger when inside a flow/task run (so logs show up
    on the Prefect Cloud dashboard), else a plain logger (so stages can be
    run and tested locally without Prefect)."""
    try:
        from prefect import get_run_logger
        return get_run_logger()
    except Exception:
        logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(message)s")
        return logging.getLogger("pipeline")
