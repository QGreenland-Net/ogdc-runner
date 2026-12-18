# .txt? To make sure it's clear the file can't be executed directly
from __future__ import annotations

import datetime as dt
import os

# .yaml and .yml?
RECIPE_CONFIG_FILENAME = "meta.yml"

# Workflow Execution Limits
# Maximum number of tasks that can execute simultaneously in parallel workflows.
# This prevents resource exhaustion while allowing the workflow orchestrator to
# automatically schedule queued tasks as active tasks complete.
MAX_PARALLEL_LIMIT = int(os.environ.get("OGDC_MAX_PARALLEL_LIMIT", "5"))

# Temporary outputs have this TTL
TEMPORARY_OUTPUT_TTL: dt.timedelta = dt.timedelta(days=7)
# Don't report data as published if it's about to expire.
PUBLISHED_EXPIRY_MARGIN: dt.timedelta = dt.timedelta(days=1)
assert PUBLISHED_EXPIRY_MARGIN < TEMPORARY_OUTPUT_TTL
