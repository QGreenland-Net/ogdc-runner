## NEXT_VERSION

## v0.6.0 (2026-12-17)

- Add order_id label to each argo workflow submitted for a recipe.
- Add `order` table to postgres database that tracks user-submitted recipe
  executions as orders. `order` table contains information like `username`,
  `recipe_id`, `publication_type`, `status`, and `status_message`. The order
  status is updated throughout the OGDC recipe execution lifecycle (`Submitted`
  -> `Running` -> `Succeeded` (or `Failed`).
- Rename Workflows API endpoints from `/workflows/` -> `/orders/` to reflect new
  order-based design.
- Docker image now runs as a non-root user (UID 1001, GID 1004) instead of root.
  Deployments must make mounted files (e.g. the OIDC client secret) readable by
  that user, e.g. via the pod's `fsGroup`.

## v0.5.0

- Configure the S3 client with generic `S3_ENDPOINT_URL`, `S3_BUCKET`,
  `S3_REGION`, and `S3_ADDRESSING_STYLE` envvars.
- Serve temporary output links from the service under `/storage/...` using
  HMAC-signed, expiring links (`OGDC_STORAGE_LINK_SIGNING_KEY`) instead of
  host-rewritten S3 presigned URLs, which real S3 backends reject.
- Harden `/storage`: reject oversized `expires` values with `403`, refuse
  signing keys shorter than 32 characters or equal to `your-value-here` (`503`),
  and answer `503`/`502` for unconfigured/unreachable S3.

## v0.4.2 (2026-08-19)

- Fix PyPi publishing issues with github workflow.

## v0.4.1 (2026-07-20)

- Load OIDC client configuration from a mounted file instead of the image.

## v0.4.0 (2026-07-14)

- Add parallel execution for `viz-workflow` recipes.
- Add Keycloak authentication for the OGDC service.
- Add `pvc_mount` input type for referencing pre-staged data on
  PersistentVolumeClaims (PVCs). Supports both sequential and parallel
  workflows.
- Add recursive glob discovery for inputs staged on PVCs.
- Persist partition manifests for parallel runs on workflow PVCs.
- Add the `set-token` CLI command and token refresh support for service
  authentication.

# v0.3.0

- Create service interface for ogdc-runner.
- Refactor URL validation to use Pydantic model validators.
- Add recipe ID truncation to avoid Kubernetes name length limits.
- Add `temporary` output type and support retrieval of those outputs from s3
  storage via the `ogdc-runner get-output` CLI.
- Add DataONE input type for fetching datasets directly from DataONE
  repositories.
- Add `parallel-shell` recipe type and related support for executing shell
  recipes in parallel.

# v0.2.0

- Add support for both `local` (via rancher-desktop) and `dev` environments
  (remote cluster) via the `ENVIRONMENT` envvar. `ENVIRONMENT=local` will cause
  a locally-built `ogdc-runner` image to be used for executing argo workflows.
  `ENVIRONMENT=dev` will tell argo to use the most recent `latest`-tagged
  `ghcr.io/qgreenland-net/ogdc-runner` image.
- Bugfix: allow viz workflow recipes to use an `id` other than `viz-workflow`.
- `meta.yaml`: Add `workflow` config that defines workflow-specifc configuration
  options (e.g., `shell` workflows have the `sh_file` config option).
- Resolve bug that prevented viz-workflow `config.json` file from being used if
  the `ogdc-runner` was passed a remote (GitHub) recipe directory (#101).
- Move validation of all recipe configuration (including sidecar files like
  `sh_file` for `ShellWorkflow` and `config_file` for `VizWorkflow` to Pydantic
  models. This requires that some models (`Shell` and `Viz`-`Workflow`) be
  provided the `recipe_directory` context on instantiation.

# v0.1.0

- This initial release provides a basic API/CLI for submitting `shell` and
  `viz_workflow` OGDC recipes. This release is intended for internal
  QGreenland-Net team use only.
