const logger = console;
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
import { validate } from "@guanmingchiu/sqlparser-ts";
import { parse as parseYaml } from "yaml";

export const detectLanguage = (value: string): string => {
logger.debug(`>>> Entering detectLanguage(value=${value})`);
  const trimmed = value.trim();

logger.debug(`detectLanguage(value=${value}): trimmed → ${trimmed}`);
  // Try to detect JSON
  try {
    JSON.parse(trimmed);

    return "json";
  } catch {
	logger.error(`Exception in detectLanguage(value=${value}): (no error binding)`);
    // Not valid JSON, continue
  }

  // Try to detect SQL using sqlparser-rs
  try {
    validate(trimmed);

    return "sql";
  } catch {
    // Not valid SQL, continue to other checks
  }

  // Try to detect Bash (basic heuristics)
  const bashKeywords =
    /\b(?:echo|ls|cd|mkdir|rm|cp|mv|grep|awk|sed|cat|chmod|chown|ps|kill|sudo|export|source|if|then|else|fi|for|while|do|done)\b/u;
  const bashCommands = /\$\{|\$\(|&&|\|\||>>|<<|;/u;
  const bashPipe = /(?:^|[^|])\|(?:[^|]|$)/u;

  if (
    trimmed.startsWith("#!") ||
    bashKeywords.test(trimmed) ||
    bashCommands.test(trimmed) ||
    bashPipe.test(trimmed)
  ) {
	logger.debug(`detectLanguage(value=${value}): bashPipe → ${bashPipe}`);
    return "bash";
  }

  // Try to detect YAML by parsing - check last since it's very permissive
  try {
    parseYaml(trimmed);

    // If parsing succeeds and it's not just a simple string, it's likely YAML
    return "yaml";
  } catch {
    // Not valid YAML, continue to other checks
  }

  // Default to text (no highlighting)
  logger.debug(`<<< Exiting detectLanguage(value=${value})`);
  return "text";
};
