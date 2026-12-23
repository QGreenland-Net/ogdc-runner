# .txt? To make sure it's clear the file can't be executed directly
from __future__ import annotations

import os

# .yaml and .yml?
RECIPE_CONFIG_FILENAME = "meta.yml"

# Workflow Execution Limits
# Maximum number of tasks that can execute simultaneously in parallel workflows.
# This prevents resource exhaustion while allowing the workflow orchestrator to
# automatically schedule queued tasks as active tasks complete.
MAX_PARALLEL_LIMIT = int(os.environ.get("OGDC_MAX_PARALLEL_LIMIT", "5"))

# DataONE publishing
# Kubernetes secret (in the workflow namespace) holding the DataONE auth token
# used to publish recipe outputs, under the key `token`.
DATAONE_TOKEN_SECRET_NAME = os.environ.get(
    "DATAONE_TOKEN_SECRET_NAME", "dataone-auth-token"
)
DATAONE_TOKEN_SECRET_KEY = "token"
# Where outputs are published. Defaults to the *test* Arctic Data Center, so
# nothing reaches production unless a deployment sets these explicitly.
DATAONE_MN_BASE_URL = os.environ.get(
    "DATAONE_MN_BASE_URL", "https://test.arcticdata.io/metacat/d1/mn"
)
DATAONE_CN_BASE_URL = os.environ.get(
    "DATAONE_CN_BASE_URL", "https://cn-stage.test.dataone.org/cn"
)
# Where source datasets (a recipe's DataONE inputs) are read from.
DATAONE_SOURCE_MN_BASE_URL = os.environ.get(
    "DATAONE_SOURCE_MN_BASE_URL", "https://arcticdata.io/metacat/d1/mn"
)
DATAONE_SOURCE_VIEW_URL = os.environ.get(
    "DATAONE_SOURCE_VIEW_URL", "https://arcticdata.io/view"
)
