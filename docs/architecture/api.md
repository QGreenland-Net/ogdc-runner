# OGDC API v1 Design Guide

This document is to outline the API design for version 1.0.0 of the OGDC's order
and workflow system. The goal of the design is to follow RESTful best practices,
including the use of resource-based URIs where endpoints are nouns, and standard
HTTP methods (GET, POST, PUT, PATCH, DELETE) represent actions to perform on
those nouns.

This API is a work in progress.

## Key Definitions

- **order**: an order made by an authenticated user requesting that a data
  transformation recipe be executed as argo workflow(s) orchestrated by the
  `ogdc-runner` service.
- **workflow**: a schedulable argo job that is orchestrated by the `ogdc-runner`
  service based on a specific recipe
- **recipe**: a specific configuration and parameterization of one or more
  executable templates, designed to be executed as a workflow. See
  [OGDC Recipes](../recipes.md).
- **template**: a reusable, standalone definition of a task, including
  configuration, executable, inputs, and outputs
  - **template-type**: one of shell, visualization, or future templates we might
    add and support with `ogdc-runner` as needed

## API Endpoints

### 1. Orders (`/orders`)

#### Implemented:

- **`POST /orders`**
  - **Description:** Submits a new order for execution.
  - **Request Body:** `recipe_path` (str), `overwrite` (bool)
  - **Response:** `message` (str), `order_id` (str)
- **`GET /orders/{order_id}`**
  - **Description:** Retrieves the current status and high-level details of a
    specific order.
  - **Response:** `order_id` (str), `status` (str), `timestamp`,
- **`GET /orders/{order_id}/output`**
  - **Description:** Retrieves access to the order's output.
  - **Response:** `data_url` (str)

#### Planned:

These API endpoints require that we
[Track recipe executions in db](https://github.com/QGreenland-Net/ogdc-runner/issues/148).

- **`GET /orders`**
  - **Description:** Retrieves a list of orders submitted by the user.
  - **Request Body:** limit, offset
- **`GET /orders/{order_id}/recipe`**
  - **Description:** Retrieves the exact recipe used to execute the order (e.g.,
    `meta.yaml` + `recipe.sh`).

- **`DELETE /orders/{order_id}`**
  - **Description:** Cleanly cancels a pending or running order.

### 2. Recipes (`/recipes`)

#### Planned:

We expect recipes to be maintained in the
[ogdc-recipes](https://github.com/QGreenland-Net/ogdc-recipes/) repository, and
a user can always look there for the latest information about available recipes.

Aspirationally, we would like to register recipes with the system for easy
queries and history retrieval. Requires
[Track recipe executions in db](https://github.com/QGreenland-Net/ogdc-runner/issues/148).

- **`GET /recipes`**
  - **Description:** Retrieves a list of all available geospatial processing
    recipes.
  - **Request Body:** limit, offset
- **`GET /recipes/{recipe_name}`**
  - **Description:** Retrieves the metadata, schema, and requirements for a
    specific recipe.
- **`GET /recipes/{recipe_name}/orders`**
  - **Description:** Retrieves a history of orders that have been executed using
    this specific recipe.
  - **Request Body:** limit, offset

### 3. System

#### Implemented:

- **`GET /version`**
  - **Description:** Retrieves the current OGDC runner version.

#### Planned:

Requires
[Make recipe submissions fully async](https://github.com/QGreenland-Net/ogdc-runner/issues/171)

- **`GET /queue`**
  - **Description:** Retrieves a list of pending workflows currently waiting in
    the Argo queue.

### 4. Authentication (`/auth` or root)

#### Implemented:

- **`GET /login`**
  - **Description** Initiate the OIDC login flow.
- **`GET /authorize`**
  - **Description** OIDC authorization callback endpoint.
- **`POST /refresh`**
  - **Description** Re-validate the user session and return a new access token
    using the refresh token.

## Potential Recipe Configuration

With the above service API in mind, it would be beneficial to also be consistent
within the recipe schema. See
[Issue #172](https://github.com/QGreenland-Net/ogdc-runner/issues/172) for ideas
on how we could update the recipe configuration to match the service API
definitions.

The current recipe configuration is documented in [OGDC Recipes](../recipes.md).
