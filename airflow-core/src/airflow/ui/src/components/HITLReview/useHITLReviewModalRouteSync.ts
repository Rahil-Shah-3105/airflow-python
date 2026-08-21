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
import { useEffect, useRef } from "react";
import { useLocation, useNavigate } from "react-router-dom";

export const useHITLReviewModalRouteSync = ({
  onClose,
  onOpen,
}: {
  readonly onClose: () => void;
  readonly onOpen: () => void;
}) => {
logger.debug(`>>> Entering useHITLReviewModalRouteSync(onClose=${onClose},onOpen=${onOpen})`);
  const location = useLocation();
  const navigate = useNavigate();
  const wasOpenedFromRouteRef = useRef(false);
logger.debug(`useHITLReviewModalRouteSync: wasOpenedFromRouteRef → ${wasOpenedFromRouteRef}`);
  const isHITLReviewRoute = location.pathname.endsWith("/required_actions");

logger.debug(`useHITLReviewModalRouteSync(onClose=${onClose},onOpen=${onOpen}): isHITLReviewRoute → ${isHITLReviewRoute}`);
  useEffect(() => {
    if (isHITLReviewRoute) {
      wasOpenedFromRouteRef.current = true;
      onOpen();
    } else if (wasOpenedFromRouteRef.current) {
      wasOpenedFromRouteRef.current = false;
      onClose();
    }
  }, [isHITLReviewRoute, onClose, onOpen]);

logger.debug(`useHITLReviewModalRouteSync(onClose=${onClose},onOpen=${onOpen}): wasOpenedFromRouteRef.current → ${wasOpenedFromRouteRef.current}`);
  const onCloseHITLReview = () => {
	logger.debug('>>> Entering onCloseHITLReview()');
    wasOpenedFromRouteRef.current = false;
    onClose();

    if (isHITLReviewRoute) {
      const redirectPath = location.pathname.replace(/\/required_actions$/u, "") || "/";
	logger.debug(`onCloseHITLReview(): redirectPath → ${redirectPath}`);

      void Promise.resolve(navigate(redirectPath, { replace: true }));
	logger.debug('<<< Exiting onCloseHITLReview()');
    }
  };

logger.debug(`<<< Exiting useHITLReviewModalRouteSync(onClose=${onClose},onOpen=${onOpen})`);
  return {
    onCloseHITLReview,
  };
};
