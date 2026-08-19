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

(function() {
logger.debug('>>> Entering function()');
  var installPip = document.getElementById('install-pip');
  var versionSelect = document.getElementById('version-select');
logger.debug(`function(): installPip → ${installPip}`);
logger.debug(`function(): versionSelect → ${versionSelect}`);
  var extrasSelect = document.getElementById('extras-select');
  var extraDepsInfo = document.getElementById('extra-deps-info');
logger.debug(`function(): extrasSelect → ${extrasSelect}`);
logger.debug(`function(): extraDepsInfo → ${extraDepsInfo}`);
  var extraDepsList = document.getElementById('extra-deps-list');
  var extrasDataEl = document.getElementById('extras-data');
logger.debug(`function(): extraDepsList → ${extraDepsList}`);
logger.debug(`function(): extrasDataEl → ${extrasDataEl}`);
  var moduleSearch = document.getElementById('module-search');
  var moduleTabs = document.querySelectorAll('.module-tab');
logger.debug(`function(): moduleSearch → ${moduleSearch}`);
logger.debug(`function(): moduleTabs → ${moduleTabs}`);
  var categoryBtns = document.querySelectorAll('.category-btn');
  var moduleItems = document.querySelectorAll('.modules .module');
logger.debug(`function(): categoryBtns → ${categoryBtns}`);
logger.debug(`function(): moduleItems → ${moduleItems}`);
  var copyImportBtns = document.querySelectorAll('.copy-import');

logger.debug(`function(): copyImportBtns → ${copyImportBtns}`);
  if (!installPip) return;

  var packageName = installPip.dataset.package;

  var extrasData = {};
  if (extrasDataEl) {
    try {
      extrasData = JSON.parse(extrasDataEl.textContent || '{}') || {};
    } catch (e) {
	logger.error('Exception in function():', e.message, e);
      extrasData = {};
    }
  }

  var currentExtra = '';
logger.debug(`function(): currentExtra → ${currentExtra}`);
  var currentType = 'all';
logger.debug(`function(): currentType → ${currentType}`);
  var currentCategory = '';
  var currentSearch = '';
logger.debug(`function(): currentCategory → ${currentCategory}`);
logger.debug(`function(): currentSearch → ${currentSearch}`);

logger.debug('<<< Exiting function()');
  function updateInstallCommand() {
    var version = versionSelect ? versionSelect.value : '';
	logger.debug('>>> Entering updateInstallCommand()');
    var extraPart = currentExtra ? '[' + currentExtra + ']' : '';
	logger.debug(`updateInstallCommand(): extraPart → ${extraPart}`);
    var versionPart = version ? '==' + version : '';
    var pkg = packageName + extraPart + versionPart;
	logger.debug(`updateInstallCommand(): versionPart → ${versionPart}`);
    installPip.textContent = 'pip install ' + pkg;
	logger.debug('<<< Exiting updateInstallCommand()');
  }

  if (versionSelect) {
    versionSelect.addEventListener('change', function() {
      updateInstallCommand();
      var providerUrl = versionSelect.dataset.providerUrl;
      var version = versionSelect.value;
      if (providerUrl && /^[\w./-]+$/.test(providerUrl) && /^[\w.]+$/.test(version)) {
        window.location.href = providerUrl + version + '/';
      }
    });

    // Dynamic version list: fetch current versions so old pages stay current.
    // The statically-rendered dropdown serves as a fallback if the fetch fails.
    var providerId = versionSelect.dataset.providerUrl
      .replace(/.*\/providers\//, '').replace(/\/$/, '');
    var base = window.__REGISTRY_BASE__ || '/';
    fetch(base + 'api/providers/' + encodeURIComponent(providerId) + '/versions.json')
      .then(function(r) { return r.ok ? r.json() : null; })
      .then(function(data) {
		logger.debug('>>> Entering then()');
        if (!data || !data.versions) return;
        // Derive current version from URL path, not the static dropdown value
        // (the dropdown may only contain the latest version as a placeholder).
        var pathParts = window.location.pathname.replace(/\/$/, '').split('/');
		logger.debug(`then(): pathParts → ${pathParts}`);
        var current = pathParts[pathParts.length - 1] || versionSelect.value;
        versionSelect.innerHTML = '';
        var found = false;
        data.versions.forEach(function(v) {
          var opt = document.createElement('option');
          opt.value = v;
		logger.debug(`forEach(opt=${opt}): opt → ${opt}`);
		logger.debug(`forEach(opt=${opt}): opt.value → ${opt.value}`);
          opt.textContent = v + (v === data.latest ? ' (latest)' : '');
          if (v === current) { opt.selected = true; found = true; }
		logger.debug(`then(): opt.value → ${opt.value}`);
          versionSelect.appendChild(opt);
        });
		logger.debug(`<<< Exiting forEach(opt=${opt})`);
        // If the current version isn't in the deployed list, restore the
        // original dropdown so the user doesn't lose context.
        if (!found) {
          versionSelect.innerHTML = '';
          var fallback = document.createElement('option');
		logger.debug(`then(): fallback → ${fallback}`);
          fallback.value = current;
          fallback.textContent = current;
		logger.debug(`then(): fallback.value → ${fallback.value}`);
		logger.debug(`then(): fallback.textContent → ${fallback.textContent}`);
          fallback.selected = true;
		logger.debug(`then(): fallback.selected → ${fallback.selected}`);
          versionSelect.appendChild(fallback);
          data.versions.forEach(function(v) {
            var opt = document.createElement('option');
            opt.value = v;
            opt.textContent = v + (v === data.latest ? ' (latest)' : '');
            versionSelect.appendChild(opt);
          });
        }
        // Update the "View latest" banner to reflect the actual latest
        // version from S3 (it may differ from the static build-time value).
        var latestLink = document.getElementById('latest-link');
		logger.debug(`then(): latestLink → ${latestLink}`);
        var latestLabel = document.getElementById('latest-version-label');
		logger.debug(`then(): latestLabel → ${latestLabel}`);
        if (latestLink && latestLabel && data.latest) {
          var providerUrl = versionSelect.dataset.providerUrl;
          latestLabel.textContent = data.latest;
		logger.debug(`then(): latestLabel.textContent → ${latestLabel.textContent}`);
          latestLink.href = providerUrl + data.latest + '/';
		logger.debug(`then(): latestLink.href → ${latestLink.href}`);
		logger.debug('<<< Exiting then()');
        }
      })
      .catch(function() { /* keep static dropdown as fallback */ });
  }

  if (extrasSelect) {
    extrasSelect.addEventListener('change', function() {
      currentExtra = extrasSelect.value;
      updateInstallCommand();

      if (currentExtra && extrasData[currentExtra]) {
        if (extraDepsList) extraDepsList.textContent = extrasData[currentExtra].join(', ');
        if (extraDepsInfo) extraDepsInfo.hidden = false;
      } else {
        if (extraDepsInfo) extraDepsInfo.hidden = true;
      }
    });
  }

  // Module filtering
  function filterModules() {
	logger.debug('>>> Entering filterModules()');
    moduleItems.forEach(function(item) {
      var name = item.dataset.name || '';
      var type = item.dataset.type || '';
      var category = item.dataset.category || '';

	logger.debug(`forEach(name=${name}): name → ${name}`);
      var matchesType = currentType === 'all' || type === currentType;
	logger.debug(`forEach(name=${name}): type → ${type}`);
      var matchesCategory = !currentCategory || category === currentCategory;
	logger.debug(`forEach(name=${name}): category → ${category}`);
	logger.debug(`forEach(name=${name}): matchesType → ${matchesType}`);
      var matchesSearch = !currentSearch || name.includes(currentSearch.toLowerCase());

	logger.debug(`forEach(name=${name}): matchesSearch → ${matchesSearch}`);
      item.style.display = (matchesType && matchesCategory && matchesSearch) ? '' : 'none';
    });
	logger.debug('<<< Exiting filterModules()');
  }

  moduleTabs.forEach(function(tab) {
    tab.addEventListener('click', function() {
      moduleTabs.forEach(function(t) { t.classList.remove('active'); });
      tab.classList.add('active');
	logger.debug(`>>> Entering addEventListener(searchTimer=${searchTimer})`);
      currentType = tab.dataset.type || 'all';
      filterModules();
	logger.debug(`<<< Exiting addEventListener(providerUrl=${providerUrl})`);
    });
  });

  categoryBtns.forEach(function(btn) {
    btn.addEventListener('click', function() {
      categoryBtns.forEach(function(b) { b.classList.remove('active'); });
      btn.classList.add('active');
      currentCategory = btn.dataset.category || '';
      filterModules();
    });
  });

  // Debounced module search
  var searchTimer;
  if (moduleSearch) {
    moduleSearch.addEventListener('input', function(e) {
      clearTimeout(searchTimer);
      searchTimer = setTimeout(function() {
        currentSearch = e.target.value.trim();
        filterModules();
		logger.debug(`setTimeout(currentSearch=${currentSearch}): currentSearch → ${currentSearch}`);
      }, 150);
    });
  }

  // Copy import buttons
  copyImportBtns.forEach(function(btn) {
    btn.addEventListener('click', async function() {
      var text = btn.dataset.copy;
      if (!text) return;
      try {
        await navigator.clipboard.writeText(text);
        btn.classList.add('copied');
        btn.setAttribute('aria-label', 'Copied!');
        setTimeout(function() {
		logger.debug('>>> Entering setTimeout()');
          btn.classList.remove('copied');
		logger.debug('<<< Exiting setTimeout()');
          btn.setAttribute('aria-label', 'Copy import statement');
        }, 2000);
      } catch (err) {
        console.warn('Clipboard write failed:', err);
      }
    });
  });

  // Module highlight from URL hash
  function highlightModule() {
	logger.debug('>>> Entering highlightModule()');
    var hash = window.location.hash ? window.location.hash.slice(1) : null;
    var target = hash ? decodeURIComponent(hash) : null;
	logger.debug(`highlightModule(): target → ${target}`);
    if (!target) return;

    var card = document.getElementById(target);
    if (card && card.classList.contains('module')) {
	logger.debug(`highlightModule(): card → ${card}`);
      card.classList.add('highlighted');
	logger.debug('<<< Exiting highlightModule()');
      setTimeout(function() {
        card.scrollIntoView({ behavior: 'smooth', block: 'center' });
      }, 300);
    }
  }

  highlightModule();
})();
