"""
Pipeline logger — structured logging with Rich formatting.
"""
import logging
import sys
from pathlib import Path


def get_logger(name: str, config: dict = None) -> logging.Logger:
    """Create a configured logger instance."""
    logger = logging.getLogger(name)

    if logger.handlers:
        return logger

    log_config = (config or {}).get("logging", {})
    level = getattr(logging, log_config.get("level", "INFO"))
    fmt = log_config.get("format", "%(asctime)s | %(name)s | %(levelname)s | %(message)s")

    logger.setLevel(level)
    formatter = logging.Formatter(fmt)

    # Console handler
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(level)
    console.setFormatter(formatter)
    logger.addHandler(console)

    # File handler (optional)
    log_file = log_config.get("file")
    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger
