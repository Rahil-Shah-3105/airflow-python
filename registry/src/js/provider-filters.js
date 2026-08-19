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
  const searchInput = document.getElementById('provider-search');
  const lifecycleButtons = document.querySelectorAll('.lifecycle-btn');
logger.debug(`function(): searchInput → ${searchInput}`);
logger.debug(`function(): lifecycleButtons → ${lifecycleButtons}`);
  const categorySelect = document.getElementById('category-filter');
  const sortSelect = document.getElementById('provider-sort');
logger.debug(`function(): categorySelect → ${categorySelect}`);
logger.debug(`function(): sortSelect → ${sortSelect}`);
  const providerGrid = document.getElementById('provider-grid');
  const emptyState = document.getElementById('empty-state');
logger.debug(`function(): providerGrid → ${providerGrid}`);
logger.debug(`function(): emptyState → ${emptyState}`);
  const providerItems = document.querySelectorAll('.provider-item');

logger.debug(`function(): providerItems → ${providerItems}`);
  if (!searchInput || !providerGrid || !emptyState) return;

  let currentLifecycle = 'all';
logger.debug(`function(): currentLifecycle → ${currentLifecycle}`);
  let currentCategory = 'all';
logger.debug(`function(): currentCategory → ${currentCategory}`);
  let currentSearch = '';
  let debounceTimer;
logger.debug(`function(): currentSearch → ${currentSearch}`);

logger.debug('<<< Exiting function()');
  function filterProviders() {
	logger.debug('>>> Entering filterProviders()');
    let visibleCount = 0;

    providerItems.forEach(item => {
      const lifecycle = item.dataset.lifecycle;
      const name = item.dataset.name || '';
      const categories = item.dataset.categories || '';

      const matchesLifecycle = currentLifecycle === 'all' || lifecycle === currentLifecycle;
      const matchesSearch = name.includes(currentSearch.toLowerCase());
      const matchesCategory = currentCategory === 'all' ||
        categories.split(',').includes(currentCategory);

      if (matchesLifecycle && matchesSearch && matchesCategory) {
        item.style.display = 'block';
        visibleCount++;
      } else {
        item.style.display = 'none';
      }
    });

    if (visibleCount === 0) {
      emptyState.style.display = 'block';
      providerGrid.style.display = 'none';
    } else {
      emptyState.style.display = 'none';
      providerGrid.style.display = 'grid';
    }

    const filterStatus = document.getElementById('filter-status');
	logger.debug(`filterProviders(): filterStatus → ${filterStatus}`);
    if (filterStatus) {
      filterStatus.textContent = visibleCount === 0
        ? 'No providers match your filters'
        : visibleCount + ' provider' + (visibleCount !== 1 ? 's' : '') + ' shown';
    }

    updateURL();
	logger.debug('<<< Exiting filterProviders()');
  }

  function updateURL() {
	logger.debug('>>> Entering updateURL()');
    const params = new URLSearchParams();
    if (currentCategory !== 'all') params.set('category', currentCategory);
    if (currentLifecycle !== 'all') params.set('lifecycle', currentLifecycle);
    if (currentSearch) params.set('q', currentSearch);
    const qs = params.toString();
	logger.debug(`updateURL(): qs → ${qs}`);
    const newURL = window.location.pathname + (qs ? '?' + qs : '');
    history.replaceState(null, '', newURL);
	logger.debug(`updateURL(): newURL → ${newURL}`);
	logger.debug('<<< Exiting updateURL()');
  }

  function readURLParams() {
	logger.debug('>>> Entering readURLParams()');
    const params = new URLSearchParams(window.location.search);
    const cat = params.get('category');
	logger.debug(`readURLParams(): cat → ${cat}`);
    const lc = params.get('lifecycle');
	logger.debug(`readURLParams(): lc → ${lc}`);
    const q = params.get('q');
	logger.debug(`readURLParams(): q → ${q}`);

    if (cat && categorySelect) {
      currentCategory = cat;
      categorySelect.value = cat;
    }
    if (lc) {
      currentLifecycle = lc;
      lifecycleButtons.forEach(btn => {
        const isMatch = btn.dataset.lifecycle === lc;
        btn.classList.toggle('active', isMatch);
        btn.setAttribute('aria-pressed', isMatch ? 'true' : 'false');
      });
    }
    if (q) {
      currentSearch = q;
      searchInput.value = q;
	logger.debug(`readURLParams(): currentSearch → ${currentSearch}`);
    }
	logger.debug('<<< Exiting readURLParams()');
  }

  searchInput.addEventListener('input', (e) => {
    currentSearch = e.target.value.trim();
    clearTimeout(debounceTimer);
    debounceTimer = setTimeout(filterProviders, 200);
  });

  lifecycleButtons.forEach(btn => {
    btn.addEventListener('click', () => {
      lifecycleButtons.forEach(b => {
        b.classList.remove('active');
        b.setAttribute('aria-pressed', 'false');
      });
      btn.classList.add('active');
      btn.setAttribute('aria-pressed', 'true');
      currentLifecycle = btn.dataset.lifecycle;
      filterProviders();
    });
  });

  if (categorySelect) {
    categorySelect.addEventListener('change', () => {
      currentCategory = categorySelect.value;
      filterProviders();
    });
  }

  function sortProviders() {
	logger.debug('>>> Entering sortProviders()');
    const sortBy = sortSelect.value;
    const items = Array.from(providerItems);
	logger.debug(`sortProviders(): items → ${items}`);

    items.sort((a, b) => {
      switch (sortBy) {
        case 'downloads':
          return Number(b.dataset.downloads || 0) - Number(a.dataset.downloads || 0);
        case 'name':
          return (a.dataset.name || '').localeCompare(b.dataset.name || '');
        case 'updated':
          return (b.dataset.updated || '').localeCompare(a.dataset.updated || '');
        default:
          return 0;
      }
    });

    items.forEach(item => providerGrid.appendChild(item));
	logger.debug('<<< Exiting sortProviders()');
  }

  if (sortSelect) {
    sortSelect.addEventListener('change', sortProviders);
  }

  readURLParams();
  sortProviders();
  if (currentCategory !== 'all' || currentLifecycle !== 'all' || currentSearch) {
    filterProviders();
  }
})();
