from __future__ import annotations

import logging
import os


def configure_logging() -> None:
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    # keep third-party chatter out of pipeline logs
    for noisy in ("httpx", "httpcore", "py4j", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
