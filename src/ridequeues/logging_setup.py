"""One logging configuration for every RideQueues entry point."""

from __future__ import annotations

import logging

FORMAT = "%(asctime)s %(levelname)s %(message)s"
# httpx logs every request at INFO; status and duration are already durable in
# raw/collection_log, so these lines only duplicate evidence in the service log.
QUIET_LIBRARIES = ("httpx",)


def configure_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(level=level, format=FORMAT)
    for name in QUIET_LIBRARIES:
        logging.getLogger(name).setLevel(logging.WARNING)
