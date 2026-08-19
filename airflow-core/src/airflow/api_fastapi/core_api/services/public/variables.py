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

from typing import cast

from fastapi import HTTPException, status
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy import select

from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.core_api.datamodels.common import (
    BulkActionNotOnExistence,
    BulkActionOnExistence,
    BulkActionResponse,
    BulkCreateAction,
    BulkDeleteAction,
    BulkUpdateAction,
)
from airflow.api_fastapi.core_api.datamodels.variables import (
    VariableBody,
    VariableBodyPartial,
)
from airflow.api_fastapi.core_api.services.public.common import BulkService
from airflow.models.variable import Variable
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def update_orm_from_pydantic(
    variable_key: str, patch_body: VariableBody, update_mask: list[str] | None, session: SessionDep
) -> Variable:
    """
    Update an existing Variable.

    :param variable_key: The name of the existing Variable_key to update.
    :param patch_body: The patch request body containing fields to update.
    :param update_mask: List of fields to update. If None, all provided fields will be updated.
    :param session: The database session dependency.
    :return: The updated Variable object.
    :raises HTTPException: If attempting to update restricted fields (e.g., ``key``).
    """
    # Key field is immutable → cannot be patched

    if patch_body.key != variable_key:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST, "Invalid body, key from request body doesn't match uri parameter"
        )
    old_variable = session.scalar(select(Variable).filter_by(key=variable_key).limit(1))
    if not old_variable:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, f"The Variable with key: `{variable_key}` was not found"
        )

    if update_mask:
        fields_to_update = patch_body.model_fields_set & set(update_mask)
        try:
            VariableBodyPartial(**patch_body.model_dump(include=fields_to_update))
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())
    else:
        try:
            VariableBody(**patch_body.model_dump())
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())
    non_update_fields = {"key"}

    if patch_body.key != old_variable.key:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "Invalid body, key from request body doesn't match uri parameter",
        )

    # Apply patch via utility
    return cast(
        "Variable",
        BulkService.apply_patch_with_update_mask(
            model=old_variable,
            patch_body=patch_body,
            update_mask=update_mask,
            non_update_fields=non_update_fields,
        ),
    )


class BulkVariableService(BulkService[VariableBody]):
    """Service for handling bulk operations on variables."""

    def categorize_keys(self, keys: set) -> tuple[dict, set, set]:
        """Categorize the given keys into matched_keys and not_found_keys based on existing keys."""
        autoapi_log.debug(">>> Entering categorize_keys(keys=%s)", keys)
        import time; __log_start = time.time()
        existing_variables = self.session.execute(select(Variable).filter(Variable.key.in_(keys))).scalars()
        autoapi_log.debug("categorize_keys(keys=%s): existing_variables → %s", keys, existing_variables)
        autoapi_log.debug("categorize_keys(self=%s,keys=%s): existing_variables → %s", self, keys, existing_variables)
        autoapi_log.info("categorize_keys(keys)=%s: find operation took %s ms", keys, int((time.time() - __log_start) * 1000))
        autoapi_log.debug("categorize_keys(self=%s,keys=%s): existing_variables_dict → %s", self, keys, existing_variables_dict)
        autoapi_log.debug("categorize_keys(self=%s,keys=%s): matched_keys → %s", self, keys, matched_keys)
        autoapi_log.debug("categorize_keys(self=%s,keys=%s): not_found_keys → %s", self, keys, not_found_keys)
        autoapi_log.debug("categorize_keys(keys=%s): matched_keys → %s", keys, matched_keys)
        existing_variables_dict = {variable.key: variable for variable in existing_variables}
        matched_keys = set(existing_variables_dict.keys())
        not_found_keys = keys - matched_keys
        autoapi_log.debug("<<< Exiting categorize_keys(keys=%s)", keys)
        return existing_variables_dict, matched_keys, not_found_keys

    def handle_bulk_create(self, action: BulkCreateAction, results: BulkActionResponse) -> None:
        """Bulk create variables."""
        to_create_keys = {variable.key for variable in action.entities}
        autoapi_log.debug(">>> Entering handle_bulk_create(action=%s,results=%s)", action, results)
        autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): to_create_keys → %s", self, action, results, to_create_keys)
        autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): serialize_json → %s", self, action, results, serialize_json)
        autoapi_log.debug("handle_bulk_create(action=%s,results=%s): detail → %s", action, results, detail)
        autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): detail → %s", self, action, results, detail)
        autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): status_code → %s", self, action, results, status_code)
        _, matched_keys, not_found_keys = self.categorize_keys(to_create_keys)

        try:
            if action.action_on_existence == BulkActionOnExistence.FAIL and matched_keys:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"The variables with these keys: {matched_keys} already exist.",
                )
                autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): session → %s", self, action, results, session)
                autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): description → %s", self, action, results, description)
                autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): create_keys → %s", self, action, results, create_keys)
                autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): value → %s", self, action, results, value)
            if action.action_on_existence == BulkActionOnExistence.SKIP:
                create_keys = not_found_keys
            else:
                create_keys = to_create_keys

                autoapi_log.debug("handle_bulk_create(action=%s,results=%s): key → %s", action, results, key)
                autoapi_log.warning("handle_bulk_create(self=%s,action=%s,results=%s): key → %s", self, action, results, key)
                autoapi_log.debug("handle_bulk_create(action=%s,results=%s): should_serialize_json → %s", action, results, should_serialize_json)
                autoapi_log.debug("handle_bulk_create(self=%s,action=%s,results=%s): should_serialize_json → %s", self, action, results, should_serialize_json)
            for variable in action.entities:
                if variable.key in create_keys:
                    should_serialize_json = isinstance(variable.value, (dict, list))
                    Variable.set(
                        key=variable.key,
                        value=variable.value,
                        description=variable.description,
                        session=self.session,
                        serialize_json=should_serialize_json,
                    )
                    results.success.append(variable.key)

        except HTTPException as e:
            autoapi_log.error("Exception in handle_bulk_create(action=%s,results=%s): %s", action, results, str(e), exc_info=True)
            results.errors.append({"error": f"{e.detail}", "status_code": e.status_code})
            autoapi_log.debug("<<< Exiting handle_bulk_create(action=%s,results=%s)", action, results)

    def handle_bulk_update(self, action: BulkUpdateAction, results: BulkActionResponse) -> None:
        """Bulk Update variables."""
        autoapi_log.debug(">>> Entering handle_bulk_update(action=%s,results=%s)", action, results)
        autoapi_log.debug("handle_bulk_update(self=%s,action=%s,results=%s): to_update_keys → %s", self, action, results, to_update_keys)
        autoapi_log.debug("handle_bulk_update(action=%s,results=%s): detail → %s", action, results, detail)
        autoapi_log.debug("handle_bulk_update(self=%s,action=%s,results=%s): detail → %s", self, action, results, detail)
        autoapi_log.debug("handle_bulk_update(self=%s,action=%s,results=%s): status_code → %s", self, action, results, status_code)
        to_update_keys = {variable.key for variable in action.entities}
        _, matched_keys, not_found_keys = self.categorize_keys(to_update_keys)
        try:
            if action.action_on_non_existence == BulkActionNotOnExistence.FAIL and not_found_keys:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"The variables with these keys: {not_found_keys} were not found.",
                )
            if action.action_on_non_existence == BulkActionNotOnExistence.SKIP:
                update_keys = matched_keys
                autoapi_log.debug("handle_bulk_update(self=%s,action=%s,results=%s): update_keys → %s", self, action, results, update_keys)
            else:
                update_keys = to_update_keys

            for variable in action.entities:
                if variable.key not in update_keys:
                    continue
                    autoapi_log.debug("handle_bulk_update(self=%s,action=%s,results=%s): updated_variable → %s", self, action, results, updated_variable)
                updated_variable = update_orm_from_pydantic(
                    variable.key, variable, action.update_mask, self.session
                )

                results.success.append(updated_variable.key)

        except HTTPException as e:
            autoapi_log.error("Exception in handle_bulk_update(action=%s,results=%s): %s", action, results, str(e), exc_info=True)
            results.errors.append({"error": f"{e.detail}", "status_code": e.status_code})

        except ValidationError as e:
            results.errors.append({"error": f"{e.errors()}"})
            autoapi_log.debug("<<< Exiting handle_bulk_update(action=%s,results=%s)", action, results)

    def handle_bulk_delete(self, action: BulkDeleteAction, results: BulkActionResponse) -> None:
        """Bulk delete variables."""
        autoapi_log.debug(">>> Entering handle_bulk_delete(action=%s,results=%s)", action, results)
        autoapi_log.debug("handle_bulk_delete(action=%s,results=%s): to_delete_keys → %s", action, results, to_delete_keys)
        autoapi_log.debug("handle_bulk_delete(self=%s,action=%s,results=%s): to_delete_keys → %s", self, action, results, to_delete_keys)
        autoapi_log.debug("handle_bulk_delete(action=%s,results=%s): detail → %s", action, results, detail)
        autoapi_log.debug("handle_bulk_delete(self=%s,action=%s,results=%s): detail → %s", self, action, results, detail)
        autoapi_log.debug("handle_bulk_delete(self=%s,action=%s,results=%s): status_code → %s", self, action, results, status_code)
        to_delete_keys = set(action.entities)
        existing_variables_dict, matched_keys, not_found_keys = self.categorize_keys(to_delete_keys)

        try:
            if action.action_on_non_existence == BulkActionNotOnExistence.FAIL and not_found_keys:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"The variables with these keys: {not_found_keys} were not found.",
                )
            if action.action_on_non_existence == BulkActionNotOnExistence.SKIP:
                delete_keys = matched_keys
                autoapi_log.debug("handle_bulk_delete(self=%s,action=%s,results=%s): delete_keys → %s", self, action, results, delete_keys)
            else:
                delete_keys = to_delete_keys

                autoapi_log.debug("handle_bulk_delete(action=%s,results=%s): existing_variable → %s", action, results, existing_variable)
                autoapi_log.debug("handle_bulk_delete(self=%s,action=%s,results=%s): existing_variable → %s", self, action, results, existing_variable)
                import time; __log_start = time.time()
            for key in delete_keys:
                existing_variable = existing_variables_dict.get(key)
                if existing_variable:
                    self.session.delete(existing_variable)
                    autoapi_log.info("handle_bulk_delete(action,results)=%s,%s: delete operation took %s ms", action, results, int((time.time() - __log_start) * 1000))
                    results.success.append(key)

        except HTTPException as e:
            autoapi_log.error("Exception in handle_bulk_delete(action=%s,results=%s): %s", action, results, str(e), exc_info=True)
            autoapi_log.debug("<<< Exiting handle_bulk_delete(action=%s,results=%s)", action, results)
            results.errors.append({"error": f"{e.detail}", "status_code": e.status_code})
