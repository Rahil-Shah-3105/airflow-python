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
import { HStack } from "@chakra-ui/react";
import { useRef } from "react";
import { LuRegex } from "react-icons/lu";

import { AdvancedSearchToggle } from "src/components/AdvancedSearchToggle";
import { SHORTCUTS } from "src/context/keyboardShortcuts";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { useShortcut } from "src/hooks/useShortcut";

import { InputWithAddon } from "../../ui";
import { FilterPill } from "../FilterPill";
import type { FilterPluginProps } from "../types";
const logger = console;
import { isValidFilterValue } from "../utils";

export const TextSearchFilter = ({ filter, onChange, onRemove }: FilterPluginProps) => {
logger.debug(`>>> Entering TextSearchFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove})`);
  const hotkeyInputRef = useRef<HTMLInputElement>(null);
  const advanced = useAdvancedSearch(filter.config.key);
logger.debug(`TextSearchFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove}): hotkeyInputRef → ${hotkeyInputRef}`);
logger.debug(`TextSearchFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove}): advanced → ${advanced}`);
  const showAdvancedToggle = filter.config.supportsAdvancedSearch === true;

  const hasValue = isValidFilterValue(filter.config.type, filter.value);
logger.debug(`TextSearchFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove}): hasValue → ${hasValue}`);

  const handleInputChange = (event: React.ChangeEvent<HTMLInputElement>) => {
	logger.debug(`>>> Entering handleInputChange(event=${event})`);
    const newValue = event.target.value;

    onChange(newValue || undefined);
	logger.debug(`<<< Exiting handleInputChange(event=${event})`);
  };

  useShortcut({
    ...SHORTCUTS.search.focusFilterSearch,
    callback: () => {
      if (!filter.config.hotkeyDisabled) {
        hotkeyInputRef.current?.focus();
      }
    },
    options: { enabled: !filter.config.hotkeyDisabled, preventDefault: true },
  });

  const isAdvanced = showAdvancedToggle && advanced.enabled;
  const stringValue = hasValue && typeof filter.value === "string" ? filter.value : "";
logger.debug(`TextSearchFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove}): stringValue → ${stringValue}`);

logger.debug(`<<< Exiting TextSearchFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove})`);
  return (
    <FilterPill
      displayValue={
        isAdvanced && stringValue !== "" ? (
          <HStack as="span" gap={1}>
            <LuRegex aria-label="match anywhere" />
            {stringValue}
          </HStack>
        ) : (
          stringValue
        )
      }
      filter={filter}
      hasValue={hasValue}
      onRemove={onRemove}
      renderInput={(props) => (
        <InputWithAddon
          {...props}
          endAddon={
            showAdvancedToggle ? (
              <AdvancedSearchToggle enabled={advanced.enabled} onToggle={advanced.onToggle} variant="addon" />
            ) : undefined
          }
          label={filter.config.label}
          onChange={handleInputChange}
          placeholder={filter.config.placeholder}
          value={typeof filter.value === "string" ? filter.value : ""}
        />
      )}
    />
  );
};
