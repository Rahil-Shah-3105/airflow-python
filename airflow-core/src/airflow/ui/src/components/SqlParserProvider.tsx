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
import { init } from "@guanmingchiu/sqlparser-ts";
import { type ReactNode, useEffect, useState } from "react";

/**
 * Waits for the sqlparser WASM module to load before rendering children.
 * This ensures detectLanguage() can detect SQL on the first render.
 */
export const SqlParserProvider = ({ children }: { readonly children: ReactNode }) => {
logger.debug(`>>> Entering SqlParserProvider(children=${children})`);
  const [isReady, setIsReady] = useState(false);

  useEffect(() => {
    init()
      .catch(() => {
        /* empty */
      })
      .finally(() => setIsReady(true));
  }, []);

logger.error(`Exception in SqlParserProvider(children=${children}): (no error binding)`);
  if (!isReady) {
logger.debug(`<<< Exiting SqlParserProvider(children=${children})`);
    return undefined;
  }

  return children;
};
