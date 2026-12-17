import logging


LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s - %(message)s"


def _setup_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(level=level, format=LOG_FORMAT)


def create_logger(name: str) -> logging.Logger:
    _setup_logging()
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    return logger
