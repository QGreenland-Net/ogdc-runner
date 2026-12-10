from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import cast
from urllib.parse import urlparse

import click
import requests
import urllib3
from dataone.auth import (
    ACCESS_MODE_AUTHENTICATED,
    ACCESS_MODE_OPEN,
    is_token_valid,
    parse_tokens_dict,
    refresh_tokens,
)
from loguru import logger
from pydantic import ValidationError

from ogdc_runner.exceptions import (
    OgdcServiceApiError,
    OgdcWorkflowExecutionError,
)
from ogdc_runner.recipe import (
    get_recipe_config,
    stage_ogdc_recipe,
    validate_all_recipes_in_repo,
)


class Config:
    def __init__(self) -> None:
        # Default the OGDC API URL based on the environment, falling back to the prod
        # URL.
        self.env = os.environ.get("ENVIRONMENT")
        self.verify_ssl = True

        # Require authentication by default. Only local development will be "open".
        self.access_mode = ACCESS_MODE_AUTHENTICATED

        if self.env == "local":
            self.default_url = "https://localhost:7443/api"
            self.verify_ssl = False
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
            # Open access mode in local development.
            self.access_mode = ACCESS_MODE_OPEN
        elif self.env == "dev":
            self.default_url = "https://ogdc.test.dataone.org/api"
        else:
            self.default_url = "https://ogdc.dataone.org/api"

        # Allow override via `ACCESS_MODE` envvar, which is typically used in
        # the service definition to set auth workflow.
        user_access_mode = os.environ.get("ACCESS_MODE")
        if user_access_mode and user_access_mode != self.access_mode:
            logger.warning(
                f"User set ACCESS_MODE={user_access_mode} but default for {self.env} is '{self.access_mode}'."
            )
            self.access_mode = user_access_mode

        self.api_url = os.environ.get("OGDC_API_URL", self.default_url)

        self.session = requests.Session()
        self.session.verify = self.verify_ssl
        env_path = os.environ.get("TOKEN_CACHE_FILE")
        self.token_cache_file = (
            Path(env_path) if env_path else Path.home() / ".config/ogdc/tokens.json"
        )


@click.group()
@click.pass_context
def cli(ctx: click.Context) -> None:
    """A tool for submitting data transformation recipes to OGDC for execution."""
    ctx.obj = Config()


def _get_api_token(config: Config) -> str:
    if not config.token_cache_file.exists():
        msg = "Run 'ogdc-runner set-token' first."
        raise RuntimeError(msg)

    with config.token_cache_file.open("r") as f:
        data = json.load(f)

    if is_token_valid(data.get("access_token")):
        access_token: str = data["access_token"]
        return access_token

    if is_token_valid(data.get("refresh_token")):
        try:
            new_tokens = parse_tokens_dict(
                refresh_tokens(
                    refresh_url=f"{config.api_url}/refresh",
                    refresh_token=data["refresh_token"],
                )
            )

            with config.token_cache_file.open("w") as f:
                json.dump(new_tokens, f, indent=2)

            new_access_token: str = new_tokens["access_token"]
            return new_access_token

        except Exception as e:
            msg = f"Session refresh failed: {e}"
            raise RuntimeError(msg) from e

    msg = "Session expired. Please log back in and set new tokens."
    raise RuntimeError(msg)


def _check_ogdc_api_error(response: requests.Response) -> None:
    """Raise an `OgdcServiceApiError` if the response is not OK."""
    if not response.ok:
        try:
            detail = response.json()["detail"]
        except (ValueError, KeyError, TypeError):
            detail = "No error details."
        err_msg = (
            f"API Error with status code {response.status_code}: {response.reason}."
            f"\nAPI Error details: {detail}"
        )
        raise OgdcServiceApiError(err_msg)


def _get_order_details(config: Config, order_id: str) -> dict[str, str]:
    """Get the given order's details."""
    headers = {}
    if config.access_mode != ACCESS_MODE_OPEN:
        headers["Authorization"] = f"Bearer {_get_api_token(config)}"

    response = config.session.get(
        url=f"{config.api_url}/orders/{order_id}",
        headers=headers,
    )

    _check_ogdc_api_error(response)  # And here!

    response_data = response.json()

    response_data = cast(dict[str, str], response_data)

    return response_data


def _order_status_message(order_details: dict[str, str]) -> str:
    status_message = order_details["status"]
    if order_details["status_message"]:
        status_message += f" - {order_details['status_message']}"

    return status_message


def _wait_for_order_completion(
    config: Config,
    order_id: str,
    timeout_seconds: int = 1800,  # 30 minute default
    error_threshold: int = 5,  # max consecutive API errors
) -> None:
    """Wait for the given workflow to complete with safety timeouts."""
    start_time = time.time()
    consecutive_errors = 0

    print(f"Monitoring order: {order_id}")

    while True:
        # global timeout
        if time.time() - start_time > timeout_seconds:
            raise TimeoutError(
                f"Monitor for {order_id} timed out after {timeout_seconds}s."
            )

        try:
            details = _get_order_details(config, order_id)
            consecutive_errors = 0  # reset on success
        except Exception as e:
            consecutive_errors += 1
            if consecutive_errors >= error_threshold:
                raise OgdcServiceApiError(
                    f"API failed {error_threshold} times: {e}"
                ) from e
            time.sleep(5)
            continue

        status = details["status"]

        timestamp = f"{dt.datetime.now():%Y-%m-%d@%H:%M:%S}"
        display_status = status if status else "Initializing..."
        print(f"[{timestamp}] Order ID: {order_id} | Status: {display_status}")

        if status == "Succeeded":
            print("Order completed successfully.")
            return

        if status in ("Failed", "Error", "Unknown"):
            err_msg = f"Order {order_id} terminated with status: {_order_status_message(details)}"
            raise OgdcWorkflowExecutionError(err_msg)
        time.sleep(5)


@cli.command()
@click.option("--access", help="The OIDC Access Token string")
@click.option("--refresh", help="The OIDC Refresh Token string")
@click.option("--json-str", help="A raw JSON token string containing both keys")
@click.pass_context
def set_token(
    ctx: click.Context, access: str | None, refresh: str | None, json_str: str | None
) -> None:
    """Save OIDC tokens to the local user configuration folder."""
    # initialize
    config = ctx.obj

    new_access = access
    new_refresh = refresh

    if json_str:
        parsed = parse_tokens_dict(json_str)
        # pick CLI over parsed if both are provided
        new_access = new_access or parsed.get("access_token")
        new_refresh = new_refresh or parsed.get("refresh_token")

    # load existing state
    existing_data = {}
    if config.token_cache_file.exists():
        try:
            with config.token_cache_file.open("r") as f:
                existing_data = json.load(f)
        except json.JSONDecodeError:
            # if the file is mangled, ignore it. overwrite below
            pass

    # merge states. prefer new tokens. keep old if they exist and are not expired
    final_access = new_access
    if (
        not final_access
        and "access_token" in existing_data
        and is_token_valid(existing_data["access_token"])
    ):
        final_access = existing_data["access_token"]

    final_refresh = new_refresh
    if (
        not final_refresh
        and "refresh_token" in existing_data
        and is_token_valid(existing_data["refresh_token"])
    ):
        final_refresh = existing_data["refresh_token"]

    # make sure we wind up with something to save
    if not final_access and not final_refresh:
        msg = (
            "At least one of 'access', 'refresh', or "
            "'json-str' must be provided to set a token."
        )
        raise click.UsageError(msg)

    config.token_cache_file.parent.mkdir(parents=True, exist_ok=True)

    data = {}
    if final_access:
        data["access_token"] = final_access
    if final_refresh:
        data["refresh_token"] = final_refresh

    with config.token_cache_file.open("w") as f:
        json.dump(data, f, indent=2)

    click.echo("OGDC tokens updated successfully.")


@cli.command
@click.argument(
    "recipe_path",
    required=True,
    metavar="RECIPE-PATH",
    type=str,
)
@click.option(
    "--wait",
    is_flag=True,
    default=False,
    help="Wait for recipe execution to complete.",
)
@click.option(
    "--overwrite",
    is_flag=True,
    default=False,
    help="Overwrite existing outputs of the given recipe if it has already run before.",
)
@click.pass_context
def submit(ctx: click.Context, recipe_path: str, wait: bool, overwrite: bool) -> None:
    """
    Submit a recipe to OGDC for execution.

    RECIPE-PATH: Path to the recipe directory. Use an fsspec-compatible string
    representing a remote and publicly accessible recipe directory (e.g., for
    GitHub, 'github://qgreenland-net:ogdc-recipes@main/recipes/seal-tags').
    """
    config = ctx.obj

    headers = {}
    if config.access_mode != ACCESS_MODE_OPEN:
        headers["Authorization"] = f"Bearer {_get_api_token(config)}"

    response = config.session.post(
        url=f"{config.api_url}/orders",
        json={
            "recipe_path": recipe_path,
            "overwrite": overwrite,
        },
        headers=headers,
    )

    _check_ogdc_api_error(response)
    print(response.json()["message"])

    if wait:
        identifier = response.json()["order_id"]
        print("Waiting for completion...")
        _wait_for_order_completion(config, identifier)


@cli.command
@click.argument(
    "order_id",
    required=True,
    type=str,
)
@click.pass_context
def check_order_status(ctx: click.Context, order_id: str) -> None:
    """Check an order's status."""
    config = ctx.obj
    details = _get_order_details(config, order_id)
    print(f"Order {order_id} has status {_order_status_message(details)}.")


@cli.command
@click.argument(
    "recipe_path",
    required=True,
    metavar="RECIPE-PATH",
    type=str,
)
def validate_recipe(recipe_path: str) -> None:
    """Validate an OGDC recipe directory."""
    with stage_ogdc_recipe(recipe_path) as recipe_dir:
        try:
            get_recipe_config(recipe_dir)
            print(f"Recipe {recipe_path} is valid.")
        except ValidationError as err:
            print(f"Recipe {recipe_path} is invalid.")
            print(err)
            sys.exit(1)


@cli.command
@click.argument(
    "recipes_location",
    required=False,
    default="https://github.com/qgreenland-net/ogdc-recipes.git",
    metavar="RECIPES-LOCATION",
    type=str,
)
@click.option(
    "--ref",
    default="main",
    help="Git reference branch or tag to validate",
    type=str,
)
def validate_all_recipes(recipes_location: str, ref: str) -> None:
    """Validate all OGDC recipes in a git repository.

    RECIPES-LOCATION: Git repository URL (default: https://github.com/qgreenland-net/ogdc-recipes.git)

    Examples:
      ogdc-runner validate-all-recipes
      ogdc-runner validate-all-recipes --ref develop
      ogdc-runner validate-all-recipes https://github.com/myorg/ogdc-recipes.git --ref feature-branch
    """
    try:
        validate_all_recipes_in_repo(recipes_location, ref)
    except subprocess.CalledProcessError as e:
        print(f"Failed to clone repository: {e}\n{e.stderr}")
        sys.exit(1)


def _download_output_for_order(
    config: Config,
    order_id: str,
    output_dir: Path,
) -> None:
    headers = {}
    if config.access_mode != ACCESS_MODE_OPEN:
        headers["Authorization"] = f"Bearer {_get_api_token(config)}"

    response = config.session.get(
        url=f"{config.api_url}/orders/{order_id}/output",
        headers=headers,
    )

    _check_ogdc_api_error(response)
    data_url = response.json()["data_url"]

    data_filename = Path(urlparse(data_url).path).name
    assert data_filename.endswith(".zip")

    # Download the data for the user to the given directory.
    output_filepath = output_dir / data_filename
    with config.session.get(data_url, stream=True) as response:
        response.raise_for_status()
        with output_filepath.open("wb") as f:
            for chunk in response.iter_content():
                f.write(chunk)

    print(f"Wrote {output_filepath}")


@cli.command
@click.argument(
    "order_id",
    required=True,
    type=str,
)
@click.option(
    "--output-dir",
    default=Path("./"),
    help="Output directory to place the order output.",
    type=click.Path(
        writable=True, file_okay=False, dir_okay=True, resolve_path=True, path_type=Path
    ),
)
@click.pass_context
def get_output(ctx: click.Context, order_id: str, output_dir: Path) -> None:
    """Get the temporary output for the given order."""
    config = ctx.obj
    _download_output_for_order(config, order_id, output_dir)
