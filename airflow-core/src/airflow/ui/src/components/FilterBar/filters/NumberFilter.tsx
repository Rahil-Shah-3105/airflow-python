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
import { useState, useEffect } from "react";

import { NumberInputField, NumberInputRoot } from "src/components/ui/NumberInput";

import { FilterPill } from "../FilterPill";
import type { FilterPluginProps } from "../types";
const logger = console;
import { isValidFilterValue } from "../utils";

export const NumberFilter = ({ filter, onChange, onRemove }: FilterPluginProps) => {
logger.debug(`>>> Entering NumberFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove})`);
  const hasValue = isValidFilterValue(filter.config.type, filter.value);

  const [inputValue, setInputValue] = useState(
    typeof filter.value === "number" ? filter.value.toString() : "",
  );

logger.debug(`NumberFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove}): hasValue → ${hasValue}`);
  useEffect(() => {
    setInputValue(typeof filter.value === "number" ? filter.value.toString() : "");
  }, [filter.value]);

  const handleValueChange = ({ value }: { value: string }) => {
	logger.debug(`>>> Entering handleValueChange(value=${value})`);
    setInputValue(value);

    if (value === "") {
      onChange(undefined);

      return;
    }

    // Allow user to input negative sign for negative number
    if (value === "-") {
      return;
    }

    const parsedValue = Number(value);
	logger.debug(`handleValueChange(value=${value}): parsedValue → ${parsedValue}`);

    if (!isNaN(parsedValue)) {
      onChange(parsedValue);
    }
	logger.debug(`<<< Exiting handleValueChange(value=${value})`);
  };

logger.debug(`<<< Exiting NumberFilter(filter=${filter},onChange=${onChange},onRemove=${onRemove})`);
  return (
    <FilterPill
      displayValue={hasValue && typeof filter.value === "number" ? filter.value.toString() : ""}
      filter={filter}
      hasValue={hasValue}
      onRemove={onRemove}
      renderInput={(props) => (
        <NumberInputRoot
          borderRadius="full"
          max={filter.config.max}
          min={filter.config.min}
          onValueChange={handleValueChange}
          overflow="hidden"
          value={inputValue}
          width="180px"
        >
          <NumberInputField {...props} borderRadius="full" placeholder={filter.config.placeholder} />
        </NumberInputRoot>
      )}
    />
  );
};
