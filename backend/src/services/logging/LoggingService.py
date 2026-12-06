from utils.duckdb_util import DuckdbUtil
from utils.logging.log_storage import DuckDBLogStore

class LoggingService:
    """
    Centralized service for managing all logging operations.
    Handles log storage, retrieval, and pipeline-specific logging.
    """
    
    def __init__(self):
        ...

    @staticmethod
    async def get_execution_ids(namespace):
        return await DuckDBLogStore.get_execution_ids(namespace)


    @staticmethod
    async def get_logs_by_namespace(namespace, filters = {}):
        return await DuckDBLogStore.get_logs_by_namespace(namespace, filters)

    
    @staticmethod
    async def get_logs_summary(namespace, filters = {}):
        return await DuckDBLogStore.get_logs_summary(namespace, filters)


    @staticmethod
    async def get_run_status_summary(namespace: str):
        return await DuckDBLogStore.get_run_status_summary(namespace)
    



import logging
from utils.logging.pipeline_logger_config import handle_pipeline_log


import logging

class PipelineLogForwarder(logging.Handler):
    def __init__(self, target_logger):
        super().__init__()
        self.target_logger = target_logger
        self.warning_count = 0
        self.error_count = 0

    def emit(self, record):
        if record.name == self.target_logger.name:
            return

        msg = self.format(record)
        if record.levelno >= logging.ERROR:
            self.error_count += 1
            handle_pipeline_log(msg, self.target_logger, error=True, display=True)
        elif record.levelno >= logging.WARNING:
            self.warning_count += 1
            handle_pipeline_log(msg, self.target_logger, warning=True, display=True)
        else:
            handle_pipeline_log(msg, self.target_logger, display=True)
