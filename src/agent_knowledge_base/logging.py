"""Safe structured events for the passage service."""

import json
import logging
from datetime import UTC, datetime

from litestar.logging import LoggingConfig


class EventFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                **getattr(record, "fields", {}),
                "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
                "service_name": "knowledge-chunks",
                "level": record.levelname.lower(),
                "event": record.getMessage(),
            },
            ensure_ascii=False,
        )


def configuration() -> LoggingConfig:
    return LoggingConfig(
        logging_module="logging",
        configure_root_logger=False,
        log_exceptions="never",
        formatters={"standard": {"()": EventFormatter}},
        handlers={
            "console": {
                "class": "logging.StreamHandler",
                "stream": "ext://sys.stdout",
                "formatter": "standard",
            }
        },
        loggers={
            "agent_knowledge.chunks": {
                "handlers": ["queue_listener"],
                "level": "INFO",
                "propagate": False,
            }
        },
    )
