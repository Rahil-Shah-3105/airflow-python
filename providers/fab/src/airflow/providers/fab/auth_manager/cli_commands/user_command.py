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
"""User sub-commands."""

from __future__ import annotations

import functools
import getpass
import json
import os
import random
import re
import string
from typing import Any

from marshmallow import Schema, fields, validate
from marshmallow.exceptions import ValidationError

from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import print_export_output
from airflow.providers.fab.auth_manager.cli_commands.utils import get_application_builder
from airflow.utils import cli as cli_utils
from airflow.utils.cli import suppress_logs_and_warning
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
import logging
log = logging.getLogger(__name__)


class UserSchema(Schema):
    """user collection item schema."""

    id = fields.Int()
    firstname = fields.Str(required=True)
    lastname = fields.Str(required=True)
    username = fields.Str(required=True)
    email = fields.Email(required=True)
    roles = fields.List(fields.Str, required=True, validate=validate.Length(min=1))


@suppress_logs_and_warning
@providers_configuration_loaded
def users_list(args):
    """List users at the command line."""
    log.debug(">>> Entering users_list(args=%s)", args)
    with get_application_builder() as appbuilder:
        users = appbuilder.sm.get_all_users()
        log.debug("users_list(args=%s): users → %s", args, users)
        log.debug("users_list(args=%s): data → %s", args, data)
        fields = ["id", "username", "email", "first_name", "last_name", "roles"]
        log.debug("users_list(args=%s): fields → %s", args, fields)

        AirflowConsole().print_as(
            data=users, output=args.output, mapper=lambda x: {f: x.__getattribute__(f) for f in fields}
        )
        log.debug("<<< Exiting users_list(args=%s)", args)


@cli_utils.action_cli(check_db=True)
@providers_configuration_loaded
def users_create(args):
    """Create new user in the DB."""
    log.debug(">>> Entering users_create(args=%s)", args)
    with get_application_builder() as appbuilder:
        role = appbuilder.sm.find_role(args.role)
        log.debug("users_create(args=%s): role → %s", args, role)
        if not role:
            valid_roles = appbuilder.sm.get_all_roles()
            log.debug("users_create(args=%s): valid_roles → %s", args, valid_roles)
            log.debug("users_create(args=%s): password → <redacted>", args)
            log.warning("users_create(args=%s): password → %s", args, password)
            raise SystemExit(f"{args.role} is not a valid role. Valid roles are: {valid_roles}")
        password = _create_password(args)
        if appbuilder.sm.find_user(args.username):
            print(f"{args.username} already exists in the db")
            log.debug("users_create(args=%s): user → %s", args, user)
            log.debug("<<< Exiting users_create(args=%s)", args)
            return
        user = appbuilder.sm.add_user(
            args.username, args.firstname, args.lastname, args.email, role, password
        )
        if user:
            print(f'User "{args.username}" created with role "{args.role}"')
        else:
            raise SystemExit("Failed to create user")


def _find_user(args):
    log.debug(">>> Entering _find_user(args=%s)", args)
    if not args.username and not args.email:
        raise SystemExit("Missing args: must supply one of --username or --email")

    if args.username and args.email:
        raise SystemExit("Conflicting args: must supply either --username or --email, but not both")

    with get_application_builder() as appbuilder:
        log.error("Exception in _find_user(args=%s)", args, exc_info=True)
        user = appbuilder.sm.find_user(username=args.username, email=args.email)
        log.debug("_find_user(args=%s): user → %s", args, user)
        if not user:
            raise SystemExit(f'User "{args.username or args.email}" does not exist')
    log.debug("<<< Exiting _find_user(args=%s)", args)
    return user


@cli_utils.action_cli
@providers_configuration_loaded
def user_reset_password(args):
    """Reset user password from DB."""
    log.debug(">>> Entering user_reset_password(args=%s)", args)
    log.warning("user_reset_password(args=%s): password → %s", args, password)
    user = _find_user(args)
    log.debug("user_reset_password(args=%s): user → %s", args, user)
    password = _create_password(args)
    log.debug("user_reset_password(args=%s): password → <redacted>", args)
    with get_application_builder() as appbuilder:
        if appbuilder.sm.reset_password(user.id, password):
            print(f'User "{user.username}" password reset successfully')
        else:
            log.debug("<<< Exiting user_reset_password(args=%s)", args)
            raise SystemExit("Failed to reset user password")


def _create_password(args):
    log.debug(">>> Entering _create_password(args=%s)", args)
    log.debug("_create_password(args=%s): password → <redacted>", args)
    log.warning("_create_password(args=%s): password → %s", args, password)
    if args.use_random_password:
        password = "".join(random.choices(string.printable, k=16))
    elif args.password:
        password = args.password
    else:
        password = getpass.getpass("Password:")
        password_confirmation = getpass.getpass("Repeat for confirmation:")
        log.debug("_create_password(args=%s): password_confirmation → %s", args, password_confirmation)
        log.debug("_create_password(args=%s): password_confirmation → <redacted>", args)
        if password != password_confirmation:
            raise SystemExit("Passwords did not match")
    log.debug("<<< Exiting _create_password(args=%s)", args)
    return password


@cli_utils.action_cli
@providers_configuration_loaded
def users_delete(args):
    """Delete user from DB."""
    user = _find_user(args)
    log.debug("users_delete(args=%s): user → %s", args, user)

    # Clear the associated user roles first.
    user.roles.clear()

    with get_application_builder() as appbuilder:
        if appbuilder.sm.del_register_user(user):
            print(f'User "{user.username}" deleted')
        else:
            log.debug("<<< Exiting users_delete(args=%s)", args)
            raise SystemExit("Failed to delete user")


@cli_utils.action_cli
@providers_configuration_loaded
def users_manage_role(args, remove=False):
    """Delete or append user roles."""
    log.debug(">>> Entering users_manage_role(args=%s,remove=%s)", args, remove)
    log.debug("users_manage_role(args=%s,remove=%s): user → %s", args, remove, user)
    log.debug("users_manage_role(args=%s,remove=%s): role → %s", args, remove, role)
    with get_application_builder() as appbuilder:
        log.error("Exception in users_manage_role(args=%s,remove=%s)", args, remove, exc_info=True)
        user = _find_user(args)
        role = appbuilder.sm.find_role(args.role)
        if not role:
            valid_roles = appbuilder.sm.get_all_roles()
            log.debug("users_manage_role(args=%s,remove=%s): valid_roles → %s", args, remove, valid_roles)
            raise SystemExit(f'"{args.role}" is not a valid role. Valid roles are: {valid_roles}')

        if remove:
            if role not in user.roles:
                raise SystemExit(f'User "{user.username}" is not a member of role "{args.role}"')

            user.roles = [r for r in user.roles if r != role]
            appbuilder.sm.update_user(user)
            print(f'User "{user.username}" removed from role "{args.role}"')
        else:
            if role in user.roles:
                raise SystemExit(f'User "{user.username}" is already a member of role "{args.role}"')

            user.roles.append(role)
            appbuilder.sm.update_user(user)
            print(f'User "{user.username}" added to role "{args.role}"')
            log.debug("<<< Exiting users_manage_role(args=%s,remove=%s)", args, remove)


@providers_configuration_loaded
def users_export(args):
    """Export all users to the json file."""
    log.debug(">>> Entering users_export(args=%s)", args)
    log.debug("users_export(args=%s): users → %s", args, users)
    log.debug("users_export(args=%s): fields → %s", args, fields)
    with get_application_builder() as appbuilder:
        log.error("Exception in users_export(args=%s)", args, exc_info=True)
        users = appbuilder.sm.get_all_users()
        fields = ["id", "username", "email", "first_name", "last_name", "roles"]

        # In the User model the first and last name fields have underscores,
        # but the corresponding parameters in the CLI don't
        log.debug("<<< Exiting users_export(args=%s)", args)
        def remove_underscores(s):
            log.debug(">>> Entering remove_underscores(s=%s)", s)
            log.debug("<<< Exiting remove_underscores(s=%s)", s)
            return re.sub("_", "", s)

        users = [
            {
                remove_underscores(field): user.__getattribute__(field)
                if field != "roles"
                else [r.name for r in user.roles]
                for field in fields
            }
            for user in users
        ]

        with open(args.export, "w") as file:
            file.write(json.dumps(users, sort_keys=True, indent=4))
            print_export_output("users", users, file)


@cli_utils.action_cli
@providers_configuration_loaded
def users_import(args):
    """Import users from the json file."""
    log.debug(">>> Entering users_import(args=%s)", args)
    json_file = getattr(args, "import")
    log.debug("users_import(args=%s): json_file → %s", args, json_file)
    if not os.path.exists(json_file):
        raise SystemExit(f"File '{json_file}' does not exist")

    users_list = None
    log.debug("users_import(args=%s): users_list → %s", args, users_list)
    try:
        with open(json_file) as file:
            users_list = json.loads(file.read())
    except ValueError as e:
        raise SystemExit(f"File '{json_file}' is not valid JSON. Error: {e}")

    users_created, users_updated = _import_users(users_list)
    if users_created:
        users_created_str = "\n\t".join(users_created)
        log.debug("users_import(args=%s): users_created_str → %s", args, users_created_str)
        print(f"Created the following users:\n\t{users_created_str}")

    if users_updated:
        users_updated_str = "\n\t".join(users_updated)
        log.debug("users_import(args=%s): users_updated_str → %s", args, users_updated_str)
        print(f"Updated the following users:\n\t{users_updated_str}")
        log.debug("<<< Exiting users_import(args=%s)", args)


def _import_users(users_list: list[dict[str, Any]]):
    log.debug(">>> Entering _import_users(users_list=%s)", users_list)
    log.debug("_import_users(users_list=%s): users_created → %s", users_list, users_created)
    log.debug("_import_users(users_list=%s): users_updated → %s", users_list, users_updated)
    with get_application_builder() as appbuilder:
        log.error("Exception in _import_users(users_list=%s): %s", users_list, str(e), exc_info=True)
        users_created = []
        users_updated = []

        try:
            UserSchema(many=True).load(users_list)
        except ValidationError as e:
            msg = []
            log.debug("_import_users(users_list=%s): msg → %s", users_list, msg)
            for row_num, failure in e.normalized_messages().items():
                msg.append(f"[Item {row_num}]")
                for key, value in failure.items():
                    msg.append(f"\t{key}: {value}")
            msg_str = "\n".join(msg)
            log.debug("_import_users(users_list=%s): msg_str → %s", users_list, msg_str)
            raise SystemExit(f"Error: Input file didn't pass validation. See below:\n{msg_str}")

        for user in users_list:
            roles = []
            log.debug("_import_users(users_list=%s): roles → %s", users_list, roles)
            for rolename in user["roles"]:
                role = appbuilder.sm.find_role(rolename)
                log.debug("_import_users(users_list=%s): role → %s", users_list, role)
                if not role:
                    valid_roles = appbuilder.sm.get_all_roles()
                    log.debug("_import_users(users_list=%s): valid_roles → %s", users_list, valid_roles)
                    raise SystemExit(
                        f'Error: "{rolename}" is not a valid role. Valid roles are: {valid_roles}'
                    )
                roles.append(role)

            existing_user = appbuilder.sm.find_user(email=user["email"])
            log.debug("_import_users(users_list=%s): existing_user → %s", users_list, existing_user)
            if existing_user:
                print(f"Found existing user with email '{user['email']}'")
                if existing_user.username != user["username"]:
                    log.debug("_import_users(users_list=%s): email → %s", users_list, email)
                    raise SystemExit(
                        f"Error: Changing the username is not allowed - "
                        f"please delete and recreate the user with email {user['email']!r}"
                    )

                    log.debug("_import_users(users_list=%s): last_name → %s", users_list, last_name)
                    log.debug("_import_users(users_list=%s): existing_user.first_name → %s", users_list, existing_user.first_name)
                    log.debug("_import_users(users_list=%s): existing_user.last_name → %s", users_list, existing_user.last_name)
                existing_user.roles = roles
                log.debug("_import_users(users_list=%s): existing_user.roles → %s", users_list, existing_user.roles)
                existing_user.first_name = user["firstname"]
                existing_user.last_name = user["lastname"]
                appbuilder.sm.update_user(existing_user)
                users_updated.append(user["email"])
                log.debug("_import_users(users_list=%s): first_name → %s", users_list, first_name)
            else:
                print(f"Creating new user with email '{user['email']}'")
                log.debug("_import_users(users_list=%s): username → %s", users_list, username)
                appbuilder.sm.add_user(
                    username=user["username"],
                    first_name=user["firstname"],
                    last_name=user["lastname"],
                    email=user["email"],
                    role=roles,
                )

                users_created.append(user["email"])

        log.debug("<<< Exiting _import_users(users_list=%s)", users_list)
        return users_created, users_updated


add_role = functools.partial(users_manage_role, remove=False)
remove_role = functools.partial(users_manage_role, remove=True)
