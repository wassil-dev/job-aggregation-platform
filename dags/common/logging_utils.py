"""
Logging utilities for Airflow DAGs
"""
import logging


def get_logger(name: str) -> logging.Logger:
    """
    Get a configured logger for DAG tasks.

    Args:
        name: Logger name (usually __name__)

    Returns:
        Configured logger instance

    Usage:
        logger = get_logger(__name__)
        logger.info("Task started")
    """
    logger = logging.getLogger(name)

    # Set level if not already configured
    if not logger.handlers:
        logger.setLevel(logging.INFO)

        # Format: [2025-10-05 10:30:45] INFO - message
        formatter = logging.Formatter(
            '[%(asctime)s] %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )

        # Console handler
        handler = logging.StreamHandler()
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger
