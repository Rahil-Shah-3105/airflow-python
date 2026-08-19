/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
import { Heading, useDisclosure } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiEdit } from "react-icons/fi";

import type { VariableResponse } from "openapi/requests/types.gen";
import { IconButton, Dialog } from "src/components/ui";
import { useEditVariable } from "src/queries/useEditVariable";

import type { VariableBody } from "./VariableForm";
import VariableForm from "./VariableForm";
const logger = console;

type Props = {
  readonly disabled: boolean;
  readonly variable: VariableResponse;
};

const formatValue = (value: string): string => {
logger.debug(`>>> Entering formatValue(value=${value})`);
  try {
    const parsed: unknown = JSON.parse(value);

    return JSON.stringify(parsed, undefined, 2);
  } catch {
	logger.debug(`<<< Exiting formatValue(value=${value})`);
    return value;
  }
};

const EditVariableButton = ({ disabled, variable }: Props) => {
logger.debug(`>>> Entering EditVariableButton(disabled=${disabled},variable=${variable})`);
  const { t: translate } = useTranslation("admin");
  const { onClose, onOpen, open } = useDisclosure();

  const initialVariableValue: VariableBody = {
    description: variable.description ?? "",
    key: variable.key,
    team_name: variable.team_name ?? "",
    value: formatValue(variable.value ?? ""),
  };
  const { editVariable, error, isPending, setError } = useEditVariable(initialVariableValue, {
    onSuccessConfirm: onClose,
  });

  const handleClose = () => {
	logger.debug('>>> Entering handleClose()');
    setError(undefined);
    onClose();
	logger.debug('<<< Exiting handleClose()');
  };

logger.debug(`<<< Exiting EditVariableButton(disabled=${disabled},variable=${variable})`);
  return (
    <>
      <IconButton disabled={disabled} label={translate("variables.edit")} onClick={onOpen}>
        <FiEdit />
      </IconButton>

      <Dialog.Root onOpenChange={handleClose} open={open}>
        <Dialog.Content backdrop>
          <Dialog.Header>
            <Heading size="xl">{translate("variables.edit")}</Heading>
          </Dialog.Header>

          <Dialog.CloseTrigger />

          <Dialog.Body>
            <VariableForm
              error={error}
              initialVariable={initialVariableValue}
              isPending={isPending}
              manageMutate={editVariable}
              setError={setError}
            />
          </Dialog.Body>
        </Dialog.Content>
      </Dialog.Root>
    </>
  );
};

export default EditVariableButton;
