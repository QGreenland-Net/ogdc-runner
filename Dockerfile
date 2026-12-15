# Docker image for:
#  * Running gdal/ogr and fetch (wget) commands for ogdc recipes.
#  * Provides the OGDC service interface (default CMD).
# WARNING: this image *MUST NOT* be based on busybox/alpine linux due to a known
# networking issue in non-local environments.  For context, see:
# https://github.com/QGreenland-Net/ogdc-helm/issues/31
FROM ghcr.io/osgeo/gdal:ubuntu-full-3.13.1

ENV API_ROOT_PATH="/"

# We use and wget to fetch data from remote sources.
# libpq-dev is required for connecting to postgresql db
RUN apt update && apt install -y wget rsync pip python3-venv libpq-dev zip netcdf-bin libnetcdf-dev git

# set uid to 1001 (generic k8s pod user)
# set guid to 1004 (datateam)
ARG APP_UID=1001
ARG APP_GID=1004
RUN groupadd --gid ${APP_GID} ogdc \
    && useradd --uid ${APP_UID} --gid ${APP_GID} --create-home --shell /bin/bash ogdc

WORKDIR /ogdc_runner/
COPY --chown=${APP_UID}:${APP_GID} . /ogdc_runner
RUN chown ${APP_UID}:${APP_GID} /ogdc_runner

# Workflow steps write to /input_dir and /output_dir at the filesystem root;
# a non-root user can't create them at runtime, so pre-create them here.
RUN mkdir -p /input_dir /output_dir && chown ${APP_UID}:${APP_GID} /input_dir /output_dir

USER ${APP_UID}:${APP_GID}
RUN python -m venv .venv && . ./.venv/bin/activate && pip install --editable .

EXPOSE 8000

# Default to running the production fastapi server
CMD . ./.venv/bin/activate && fastapi run --root-path "$API_ROOT_PATH" --port 8000 --host 0.0.0.0 --forwarded-allow-ips="*" src/ogdc_runner/service/main.py
