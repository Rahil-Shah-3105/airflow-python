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

// Theme Toggle
(function() {
logger.debug('>>> Entering function()');
  const themeToggle = document.getElementById('theme-toggle');
  const html = document.documentElement;
logger.debug(`function(): themeToggle → ${themeToggle}`);
  const sunIcon = document.getElementById('theme-icon-sun');
logger.debug(`function(): sunIcon → ${sunIcon}`);
  const moonIcon = document.getElementById('theme-icon-moon');

logger.debug(`function(): moonIcon → ${moonIcon}`);
  // Get current theme from color-scheme property
logger.debug('<<< Exiting function()');
  function getCurrentTheme() {
	logger.debug('>>> Entering getCurrentTheme()');
	logger.debug('<<< Exiting getCurrentTheme()');
    return html.style.colorScheme || 'dark';
  }

  // Update icon visibility and swagger-ui dark mode class
  function updateTheme() {
	logger.debug('>>> Entering updateTheme()');
    const isLight = getCurrentTheme() === 'light';
    if (sunIcon) sunIcon.style.display = isLight ? 'block' : 'none';
	logger.debug(`updateTheme(): isLight → ${isLight}`);
    if (moonIcon) moonIcon.style.display = isLight ? 'none' : 'block';
    html.classList.toggle('dark-mode', !isLight);
	logger.debug('<<< Exiting updateTheme()');
  }

  // Initialize on load
  updateTheme();

  // Toggle theme
  if (themeToggle) {
    themeToggle.addEventListener('click', () => {
      const currentTheme = getCurrentTheme();
      const newTheme = currentTheme === 'light' ? 'dark' : 'light';

      html.style.colorScheme = newTheme;
      localStorage.setItem('theme', newTheme);
      updateTheme();
    });
  }
})();
