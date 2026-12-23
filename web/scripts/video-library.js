import { $, api, bindHistoryPagination, scheduleRender, bytes, reconcileRows, dateTime, label, esc, toast, runAction } from './shared.js';
import { createSnapshotRefresh, createTaskRefresh } from './snapshot-refresh.js';

// The API addresses links by their position in the saved config. Filtering
// the sidebar or removing a draft row must never change that position.
function bindVideoLinks({ apiBase, renderCards, describe, updateLinkButtons, syncListing }) {
  const layout = $('link-layout');
  const list = $('link-list');
  const search = $('link-search');
  const viewport = document.querySelector('.viewport');
  const wide = matchMedia('(min-width: 761px)');
  const back = $('return-to-links');
  const sort = $('popular-sort');
  let links = [];
  let index = 0;
  let editing;
  let needsLoad = false;
  let scroll = 0;
  let page = 1;
  let nextPage;
  let request;

  async function loadPage(number) {
    request?.abort();
    const controller = new AbortController();
    request = controller;
    if (number !== page) viewport.scrollTop = 0;
    page = number;
    nextPage = null;
    $('btn-prev').disabled = $('btn-next').disabled = true;
    $('listing-pagination').hidden = false;
    $('page-num').textContent = page;
    $('popular-note').textContent = 'Loading videos…';
    $('popular-banner').replaceChildren();
    $('popular-grid').replaceChildren();
    const query = new URLSearchParams({ page, link: index });
    if (sort.value !== 'configured') query.set('sort', sort.value);
    try {
      const data = await api(apiBase + '/videos?' + query, { signal: controller.signal });
      if (request !== controller) return;
      page = data.page;
      nextPage = 'next_page' in data ? data.next_page : page + 1;
      $('page-num').textContent = page;
      $('popular-note').textContent = `${data.videos.length} videos${data.title_filter_active ? ' · name filter active' : ''}`;
      $('popular-grid').innerHTML = renderCards(data) || '<div class="empty">No videos found on this page.</div>';
      syncListing();
    } catch (error) {
      if (request !== controller) return;
      $('popular-note').textContent = '';
      $('popular-banner').innerHTML = `<div class="banner err">${esc(error.message)}</div>`;
    } finally {
      if (request === controller) {
        request = null;
        $('btn-prev').disabled = page <= 1;
        $('btn-next').disabled = nextPage === null;
      }
    }
  }
  $('btn-refresh').onclick = () => loadPage(page);
  $('btn-prev').onclick = () => loadPage(page - 1);
  $('btn-next').onclick = () => loadPage(nextPage);
  sort.onchange = () => loadPage(1);

  function filter() {
    const query = search.value.trim().toLowerCase();
    let count = 0;
    for (const row of list.children) {
      row.hidden = !(row.textContent + row.title).toLowerCase().includes(query);
      if (!row.hidden) count++;
    }
    $('link-count').textContent = query ? `${count} / ${links.length}` : links.length;
    $('link-empty').hidden = count > 0;
    $('link-empty').textContent = query ? 'No matching links.' : 'Add a link to browse videos.';
  }
  search.oninput = filter;

  function activate() {
    if ($('tab-popular').hidden) return;
    back.hidden = true;
    editing = null;
    if (!needsLoad || (!wide.matches && layout.dataset.view === 'list')) return;
    needsLoad = false;
    loadPage(1);
  }
  wide.addEventListener('change', activate);

  function select(next, reload = true) {
    index = next;
    for (const button of list.querySelectorAll('button')) {
      if (Number(button.dataset.link) === index) button.setAttribute('aria-current', 'true');
      else button.removeAttribute('aria-current');
    }
    const link = links[index];
    $('link-title').textContent = link.name;
    $('link-title').title = link.url;
    $('link-meta').textContent = link.meta;
    if (!reload) return;
    request?.abort();
    request = null;
    if (link.sort !== undefined) {
      sort.closest('label').hidden = false;
      sort.value = 'configured';
      sort.options[0].textContent = 'Saved: ' + link.sort;
    }
    needsLoad = true;
    activate();
  }

  list.onclick = event => {
    const button = event.target.closest('button');
    if (!button) return;
    if (!wide.matches) scroll = viewport.scrollTop;
    layout.dataset.view = 'detail';
    const next = Number(button.dataset.link);
    if (next !== index) select(next);
    else activate();
    viewport.scrollTop = 0;
    if (!wide.matches) $('link-title').focus({ preventScroll: true });
  };
  $('all-links').onclick = () => {
    if (request) {
      request.abort();
      request = null;
      needsLoad = true;
    }
    layout.dataset.view = 'list';
    viewport.scrollTop = scroll;
    (list.querySelector('li:not([hidden]) [aria-current]') || search).focus({ preventScroll: true });
  };

  function editLink(add) {
    $('settings-tab').click();
    $('ranking-search').value = '';
    updateLinkButtons();
    back.hidden = false;
    if (add) {
      $('btn-add-link').click();
      editing = $('ranking-links').lastElementChild;
      return;
    }
    editing = $('ranking-links').querySelector(`[data-saved-index="${index}"]`);
    if (!editing) {
      toast('This link is marked for removal. Discard changes to restore it.');
      return;
    }
    editing.open = true;
    editing.querySelector('[data-link-url]').focus({ preventScroll: true });
    editing.scrollIntoView({ block: 'center' });
  }
  $('add-listing').onclick = () => editLink(true);
  $('edit-listing').onclick = () => editLink(false);
  back.onclick = () => {
    $('popular-tab').click();
    viewport.scrollTop = 0;
    (layout.dataset.view === 'list' && !wide.matches ? $('add-listing') : $('link-title')).focus({ preventScroll: true });
  };

  function update(saved, reload) {
    const previous = links[index]?.url;
    const rows = [...$('ranking-links').children];
    const edited = rows.indexOf(editing);
    const position = edited >= 0 ? edited : rows.findIndex(row => Number(row.dataset.savedIndex) === index);
    links = saved.map(link => ({ name: link.url, url: link.url, ...describe(link) }));
    search.hidden = links.length < 6;
    search.value = '';
    list.innerHTML = links.map((link, i) => `
      <li title="${esc(link.url)}"><button type="button" data-link="${i}">
        <strong>${esc(link.name)}</strong><span>${esc(link.meta)}</span>
      </button></li>`).join('');
    filter();
    $('add-listing').disabled = false;
    $('edit-listing').disabled = $('btn-refresh').disabled = !links.length;
    if (!links.length) return;
    const next = position >= 0 && position < links.length ? position : Math.min(index, links.length - 1);
    if (edited >= 0 || links.length === 1) layout.dataset.view = 'detail';
    select(next, reload || previous !== links[next].url);
    if (!back.hidden && !$('tab-settings').hidden) back.click();
  }
  return { update, activate };
}

// Each provider supplies its card layout and progress model.
export function createVideoLibrary({ apiBase, progress, detail, loadStatus, renderCards, describe, updateLinkButtons }) {
  let tasks = [];
  const pendingTasks = new Map();
  let clearingFailed = false;
  const pendingHistory = new Set();
  const queueTasks = scheduleRender(renderTasks);
  const taskSnapshots = createTaskRefresh((signal) => api(`${apiBase}/tasks`, { signal }), (data) => {
    tasks = data;
    $('tasks-banner').textContent = '';
    queueTasks();
  }, (error) => { $('tasks-banner').textContent = 'Could not load tasks: ' + error.message; });

  const listing = $('popular-grid');
  const adding = new Set();

  function syncListing() {
    const byId = new Map(tasks.map(task => [task.id, task]));
    for (const button of listing.querySelectorAll('button[data-id]')) {
      const id = button.dataset.id;
      const task = byId.get(id);
      if (adding.has(id) && task?.state !== 'completed') continue;
      if (!task && !button.dataset.state) continue;
      const state = task?.state || (button.dataset.state === 'completed' ? 'completed' : '');
      const percent = task && progress(task);
      const text = state === 'completed' ? 'Downloaded'
        : state === 'failed' ? 'Retry'
        : state === 'paused' ? 'Resume'
        : state === 'queued' ? 'Queued'
        : state === 'running' ? (percent ? Math.round(percent) + '%' : 'Downloading')
        : 'Download';
      if (button.textContent !== text) button.textContent = text;
      if (button.dataset.state !== state) button.dataset.state = state;
      button.disabled = pendingTasks.has(id) || ['completed', 'queued', 'running'].includes(state);
    }
  }

  listing.addEventListener('click', async event => {
    const button = event.target.closest('button[data-id]');
    if (!button || button.disabled) return;
    const { id, url, title, rank, vid, state } = button.dataset;
    if (['paused', 'failed', 'skipped'].includes(state)) return taskAction('resume', id);
    if (adding.has(id)) return;
    adding.add(id);
    button.disabled = true;
    button.textContent = 'Adding…';
    try {
      const result = await mutateTasks(() => api(`${apiBase}/download`, {
        method: 'POST',
        body: JSON.stringify({ id, url, title, rank: rank ? Number(rank) : null, vid: vid || undefined }),
      }));
      if (button.dataset.state !== 'completed') {
        button.dataset.state = result.status === 'already_downloaded' ? 'completed' : 'queued';
        button.textContent = result.status === 'already_downloaded' ? 'Downloaded' : 'Queued';
      }
    } catch (error) {
      if (button.dataset.state !== 'completed') {
        button.disabled = false;
        button.textContent = 'Download';
      }
      toast(error.message, 'err');
    } finally {
      adding.delete(id);
      if (tasks.some(task => task.id === id)) syncListing();
    }
  });

  function renderTasks() {
    syncListing();
    // A completed row leaves the table on its own. A cancelled one stays: the
    // server keeps it until it is dismissed, and the dismiss button below is
    // the only thing that can do that.
    tasks = tasks.filter((t) => t.state !== 'completed');
    $('btn-clear-failed').disabled = clearingFailed || !tasks.some((t) => t.state === 'failed');
    const active = tasks.filter((t) => !['completed', 'failed', 'skipped', 'cancelled'].includes(t.state)).length;
    $('task-count').textContent = active || '';
    $('tasks-empty').style.display = tasks.length ? 'none' : 'block';
    const nextRows = document.createElement('tbody');
    nextRows.innerHTML = tasks.map((t) => {
      const terminal = ['completed', 'failed', 'skipped', 'cancelled'].includes(t.state);
      const pct = progress(t);
      const barClass = t.state === 'completed' ? 'done' : t.state === 'failed' ? 'fail' : '';
      const speed = t.speed_kbps > 0 && t.state === 'running' ? bytes(t.speed_kbps * 1024) + '/s' : '—';
      const description = detail(t);
      const disabled = (action) => pendingTasks.get(t.id)?.has(action) ? 'disabled' : '';
      return `<tr data-row-id="${esc(t.id)}">
        <td><span class="truncate" title="${esc(t.title || t.url)}">${esc(t.title || t.url)}</span></td>
        <td class="muted"><span class="truncate" title="${esc(t.source_url || 'Manual')}">${esc(t.source_url || 'Manual')}</span></td>
        <td><span class="tag ${t.state}">${label(t.state)}</span></td>
        <td><div class="bar ${barClass}" role="progressbar" aria-label="Download progress" aria-valuenow="${Math.round(pct)}" aria-valuemin="0" aria-valuemax="100"><i style="width:${pct.toFixed(1)}%"></i></div><span class="muted">${pct.toFixed(0)}%</span></td>
        <td class="muted">${speed}</td>
        <td class="muted"><span class="truncate" title="${esc(description)}">${esc(description)}</span></td>
        <td style="white-space:nowrap">
          ${t.state === 'running' || t.state === 'queued' ? `<button class="tiny" data-act="pause" data-id="${esc(t.id)}" ${disabled('pause')}>Pause</button>` : ''}
          ${['paused', 'failed', 'skipped'].includes(t.state) ? `<button class="tiny" data-act="resume" data-id="${esc(t.id)}" ${disabled('resume')}>Resume</button>` : ''}
          ${!terminal ? `<button class="tiny danger" data-act="cancel" data-id="${esc(t.id)}" ${disabled('cancel')}>Cancel</button>` : ''}
          ${terminal ? `<button class="tiny" data-act="dismiss" data-id="${esc(t.id)}" aria-label="Dismiss task" ${disabled('dismiss')}>✕</button>` : ''}
        </td>
      </tr>`;
    }).join('');
    reconcileRows($('tasks-body'), [...nextRows.children]);
  }

  // Invalidate on both sides: a GET started during the command is stale too.
  async function mutateTasks(action) {
    taskSnapshots.invalidate();
    try { return await action(); }
    finally { await taskSnapshots.refresh({ fresh: true }); }
  }

  async function taskAction(action, id) {
    let pending = pendingTasks.get(id);
    if (pending?.has(action)) return;
    if (!pending) { pending = new Set(); pendingTasks.set(id, pending); }
    pending.add(action);
    renderTasks();
    const encoded = encodeURIComponent(id);
    try {
      await mutateTasks(async () => {
        await api(action === 'dismiss' ? `${apiBase}/tasks/${encoded}` : `${apiBase}/tasks/${encoded}/${action}`,
          { method: action === 'dismiss' ? 'DELETE' : 'POST' });
        if (action === 'dismiss') {
          tasks = tasks.filter((t) => t.id !== id);
          renderTasks();
        }
      });
    } catch (e) { toast(e.message, 'err'); }
    finally {
      pending.delete(action);
      if (!pending.size) pendingTasks.delete(id);
      renderTasks();
    }
  }
  $('tasks-body').addEventListener('click', (event) => {
    const button = event.target.closest('button[data-act]');
    if (button && !button.disabled) taskAction(button.dataset.act, button.dataset.id);
  });
  $('btn-clear-failed').onclick = async () => {
    if (clearingFailed || $('btn-clear-failed').disabled) return;
    clearingFailed = true;
    renderTasks();
    try {
      await mutateTasks(async () => {
        const result = await api(`${apiBase}/tasks/failed`, { method: 'DELETE' });
        toast(`Cleared ${result.count} failed task(s).`, 'ok');
      });
    } catch (e) { toast(e.message, 'err'); }
    finally { clearingFailed = false; renderTasks(); }
  };

  function receiveTask(task) {
    taskSnapshots.receive(task);
    const index = tasks.findIndex((t) => t.id === task.id);
    if (index >= 0) tasks[index] = task; else tasks.unshift(task);
    queueTasks();
    if (task.state === 'completed') {
      syncListing();
      loadStatus();
      // Invalidate even while hidden so an older history GET cannot win.
      historySnapshots.invalidate();
      if ($('history-tab').getAttribute('aria-selected') === 'true') loadHistory();
    }
  }

  const historyBody = $('history-body');
  const historyPager = bindHistoryPagination(renderHistoryPage);
  const historySnapshots = createSnapshotRefresh((signal) => api(`${apiBase}/history`, { signal }), (data) => {
    $('history-empty').style.display = data.records.length ? 'none' : 'block';
    historyPager.update(data.records);
  }, (error) => toast(error.message, 'err'));
  const loadHistory = (options) => historySnapshots.refresh(options);

  function updateHistoryButtons() {
    historyBody.querySelectorAll('button[data-forget]').forEach((button) => {
      button.disabled = pendingHistory.has(button.dataset.forget);
    });
  }
  function renderHistoryPage(records) {
    const rows = records.map((r) => {
      const row = document.createElement('tr');
      row.dataset.rowId = r.id;
      row.innerHTML = `
        <td><span class="truncate" title="${esc(r.path || r.title)}">${esc(r.title || r.url)}</span></td>
        <td class="muted">${r.rank != null ? '#' + r.rank : '—'}</td>
        <td class="muted">${bytes(r.size)}</td>
        <td class="muted">${dateTime(r.finished_at)}</td>
        <td><span class="tag ${r.status === 'completed' ? 'completed' : 'failed'}">${esc(label(r.status))}</span></td>
        <td><button class="tiny" data-forget="${esc(r.id)}">Forget</button></td>`;
      return row;
    });
    reconcileRows(historyBody, rows);
    updateHistoryButtons();
  }
  async function deleteHistory(path, message, id) {
    historySnapshots.invalidate();
    try {
      await api(path, { method: 'DELETE' });
      for (const button of listing.querySelectorAll('button[data-id]')) {
        if (id && button.dataset.id !== id) continue;
        if (button.textContent !== 'Downloaded') continue;
        button.dataset.state = '';
        button.textContent = 'Download';
        button.disabled = false;
      }
      if (message) toast(message, 'ok');
    } finally {
      // Status is auxiliary; a stalled status read must not lock history actions.
      void loadStatus();
      await historySnapshots.refresh({ fresh: true });
    }
  }
  historyBody.addEventListener('click', async (event) => {
    const button = event.target.closest('button[data-forget]');
    if (!button || button.disabled || pendingHistory.has(button.dataset.forget)) return;
    const id = button.dataset.forget;
    pendingHistory.add(id);
    updateHistoryButtons();
    try {
      await deleteHistory(`${apiBase}/history/${encodeURIComponent(id)}`, 'Removed from history — it can be downloaded again', id);
    } catch (e) { toast(e.message, 'err'); }
    finally { pendingHistory.delete(id); updateHistoryButtons(); }
  });
  $('btn-reload-history').onclick = loadHistory;
  $('btn-clear-history').onclick = () => runAction($('btn-clear-history'), async () => {
    if (!confirm('Clear retained history? Downloaded files are kept, but videos in this history become downloadable again.')) return;
    await deleteHistory(`${apiBase}/history`);
  });

  const linkBrowser = bindVideoLinks({ apiBase, renderCards, describe, updateLinkButtons, syncListing });
  return { loadTasks: taskSnapshots.refresh, loadHistory, receiveTask, mutateTasks, linkBrowser };
}
