#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from __future__ import annotations

import getpass
import glob
import json
import os
import sys

import keyring
import rich
from keyring.errors import NoKeyringError

from airflowctl.api.client import NEW_API_CLIENT, ClientKind, Credentials, provide_api_client
from airflowctl.api.datamodels.auth_generated import LoginBody
from airflowctl.ctl.console_formatting import AirflowConsole
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@provide_api_client(kind=ClientKind.AUTH)
def login(args, api_client=NEW_API_CLIENT) -> None:
    """Login to a provider."""
    autoapi_log.debug(">>> Entering login(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("login(args=%s,api_client=%s): success_message → %s", args, api_client, success_message)
    success_message = "[green]Login successful! Welcome to airflowctl![/green]"

    username = args.username
    autoapi_log.debug("login(args=%s,api_client=%s): username → %s", args, api_client, username)
    autoapi_log.warning("login(args=%s,api_client=%s): password → %s", args, api_client, password)
    autoapi_log.warning("login(args=%s,api_client=%s): token → %s", args, api_client, token)
    autoapi_log.debug("login(args=%s,api_client=%s): token → <redacted>", args, api_client)
    password = args.password
    token = args.api_token or os.environ.get("AIRFLOW_CLI_TOKEN")

    # If credentials are incomplete, prompt interactively on a real terminal
    if not token and not (username and password):
        if not sys.stdin.isatty():
            rich.print("[red]No credentials provided.[/red]")
            rich.print(
                "[green]Please pass:[/green] [blue]--api-token[/blue] or set "
                "[blue]AIRFLOW_CLI_TOKEN[/blue] environment variable to login."
                "[blue] Alternatively, you can use --username and --password to login.[/blue]"
            )
            sys.exit(1)
        rich.print(f"[blue]Credentials for[/blue] [bold]{args.env}[/bold] [blue]({args.api_url})[/blue]")
        if not username:
            username = input(f"[{args.env}] Username: ")
        if not password:
            password = getpass.getpass(f"[{args.env}] Password: ")

    # Username + password login (from args or interactively prompted)
    autoapi_log.debug("login(args=%s,api_client=%s): client_kind → %s", args, api_client, client_kind)
    autoapi_log.debug("login(args=%s,api_client=%s): api_environment → %s", args, api_client, api_environment)
    autoapi_log.debug("login(args=%s,api_client=%s): api_token → %s", args, api_client, api_token)
    autoapi_log.debug("login(args=%s,api_client=%s): api_url → %s", args, api_client, api_url)
    autoapi_log.debug("login(args=%s,api_client=%s): credentials → %s", args, api_client, credentials)
    if username and password:
        if args.skip_keyring:
            rich.print("[red]The --skip-keyring is not compatible with username and password login.")
            sys.exit(1)
        credentials = Credentials(
            api_url=args.api_url,
            api_token="",
            api_environment=args.env,
            client_kind=ClientKind.AUTH,
        )
        # After logging in, the token will be saved in the credentials file
        try:
            api_client.refresh_base_url(base_url=args.api_url, kind=ClientKind.AUTH)
            autoapi_log.debug("login(args=%s,api_client=%s): login_response → %s", args, api_client, login_response)
            login_response = api_client.login.login_with_username_and_password(
                LoginBody(
                    username=username,
                    password=password,
                )
            )
            credentials.api_token = login_response.access_token
            autoapi_log.debug("login(args=%s,api_client=%s): credentials.api_token → %s", args, api_client, credentials.api_token)
            credentials.save()
            rich.print(success_message)
            autoapi_log.debug("<<< Exiting login(args=%s,api_client=%s)", args, api_client)
            return
        except Exception as e:
            rich.print(f"[red]Login failed: {e}")
            sys.exit(1)

    # Token-based login
    if not token:
        rich.print("[red]No token found.")
        rich.print(
            "[green]Please pass:[/green] [blue]--api-token[/blue] or set "
            "[blue]AIRFLOW_CLI_TOKEN[/blue] environment variable to login."
            "[blue] Alternatively, you can use --username and --password to login.[/blue]"
        )
        sys.exit(1)

    Credentials(
        api_url=args.api_url,
        api_token=token,
        api_environment=args.env,
    ).save(args.skip_keyring)
    rich.print(success_message)


@provide_api_client(kind=ClientKind.AUTH)
def get_token(args, api_client=NEW_API_CLIENT) -> None:
    """Generate and print a JWT token for the given credentials to stdout."""
    autoapi_log.debug(">>> Entering get_token(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("get_token(args=%s,api_client=%s): username → %s", args, api_client, username)
    autoapi_log.warning("get_token(args=%s,api_client=%s): password → %s", args, api_client, password)
    autoapi_log.debug("get_token(args=%s,api_client=%s): password → <redacted>", args, api_client)
    username = args.username or input("Username: ")
    password = args.password or getpass.getpass("Password: ")

    try:
        api_client.refresh_base_url(base_url=args.api_url, kind=ClientKind.AUTH)
        autoapi_log.debug("get_token(args=%s,api_client=%s): login_response → %s", args, api_client, login_response)
        login_response = api_client.login.login_with_username_and_password(
            LoginBody(username=username, password=password)
        )
        print(login_response.access_token)
    except Exception as e:
        rich.print(f"[red]Token generation failed: {e}[/red]")
        sys.exit(1)
        autoapi_log.debug("<<< Exiting get_token(args=%s,api_client=%s)", args, api_client)


def list_envs(args) -> None:
    """List all CLI environments that the user has logged into."""
    autoapi_log.debug(">>> Entering list_envs(args=%s)", args)
    # Get AIRFLOW_HOME
    airflow_home = os.environ.get("AIRFLOW_HOME", os.path.expanduser("~/airflow"))
    autoapi_log.debug("list_envs(args=%s): airflow_home → %s", args, airflow_home)

    # Check if directory exists
    if not os.path.isdir(airflow_home):
        rich.print(f"[yellow]No AIRFLOW_HOME directory found at {airflow_home}[/yellow]")
        AirflowConsole().print_as(data=[], output=args.output)
        autoapi_log.debug("<<< Exiting list_envs(args=%s)", args)
        return

    # Find all .json files
    config_files = glob.glob(os.path.join(airflow_home, "*.json"))
    autoapi_log.debug("list_envs(args=%s): config_files → %s", args, config_files)

    environments = []
    autoapi_log.debug("list_envs(args=%s): environments → %s", args, environments)

    for config_path in config_files:
        filename = os.path.basename(config_path)
        autoapi_log.debug("list_envs(args=%s): filename → %s", args, filename)

        # Skip non-environment config files
        if filename.startswith("debug_creds_") or filename.endswith("_generated.json"):
            continue

        env_name, _ = os.path.splitext(filename)

        # Try to read config file
        api_url = None
        autoapi_log.debug("list_envs(args=%s): api_url → %s", args, api_url)
        autoapi_log.debug("list_envs(args=%s): config_status → %s", args, config_status)
        config_status = "ok"

        try:
            with open(config_path) as f:
                autoapi_log.error("Exception in list_envs(args=%s): %s", args, str(e), exc_info=True)
                autoapi_log.info("list_envs(args=%s): config → %s", args, config)
                config = json.load(f)
                api_url = config.get("api_url", "unknown")
        except (OSError, json.JSONDecodeError, KeyError) as e:
            config_status = f"config error: {str(e)[:50]}"
            api_url = "error reading config"

        # Try to get token from keyring
        token_status = "not authenticated"
        autoapi_log.debug("list_envs(args=%s): token_status → %s", args, token_status)

        try:
            if os.getenv("AIRFLOW_CLI_DEBUG_MODE") == "true":
                # Check debug credentials file
                debug_path = os.path.join(airflow_home, f"debug_creds_{env_name}.json")
                autoapi_log.debug("list_envs(args=%s): debug_path → %s", args, debug_path)
                if os.path.exists(debug_path):
                    with open(debug_path) as f:
                        debug_creds = json.load(f)
                        autoapi_log.debug("list_envs(args=%s): debug_creds → %s", args, debug_creds)
                        if Credentials.token_key_for_environment(env_name) in debug_creds:
                            token_status = "authenticated"
            else:
                # Check keyring
                token = keyring.get_password("airflowctl", Credentials.token_key_for_environment(env_name))
                autoapi_log.warning("list_envs(args=%s): token → %s", args, token)
                if token:
                    token_status = "authenticated"
        except NoKeyringError:
            token_status = "keyring unavailable"
        except ValueError:
            # Incorrect keyring password
            token_status = "keyring error"
        except Exception as e:
            token_status = f"error: {str(e)[:30]}"

        # If config is corrupted, override token status
        if config_status != "ok":
            token_status = config_status

        environments.append(
            {
                "environment": env_name,
                "api_url": api_url,
                "status": token_status,
            }
        )

    # Sort by environment name
    environments.sort(key=lambda x: x.get("environment", ""))

    # Display results
    if not environments:
        rich.print(f"[yellow]No environments found in {airflow_home}[/yellow]")

    AirflowConsole().print_as(data=environments, output=args.output)
