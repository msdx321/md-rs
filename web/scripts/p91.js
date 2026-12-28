import { $, api, bindTabs, connectEvents, pollWhenVisible, scheduleRender, bytes, historyPeriod, dateTime, esc, toast, runAction } from "./shared.js";
import { createVideoLibrary } from './video-library.js';
import { bindSettingPresets, presets } from './settings-presets.js';

// ── tabs ──────────────────────────────────────────────────────────────────
bindTabs(document.querySelectorAll('[role="tab"]'), (tab) => {
  if (tab.dataset.tab === 'popular') linkBrowser.activate();
  if (tab.dataset.tab === 'history') loadHistory();
  if (tab.dataset.tab === 'tasks') loadTasks();
});

// ── status ────────────────────────────────────────────────────────────────
let accessCheckPending = false;
let cookieRefreshPending = false;
let latestStatus;
let statusRevision = 0;
function renderStatus(s) {
  latestStatus = s;
  historyPeriod("p91", s.history_retention_days);
  $("history-empty").textContent = `No downloads in the last ${s.history_retention_days} days.`;
  statusRevision += 1;
  const src = s.cookie_source === 'browser' ? 'automatic' : 'manual';
  // A listing that loaded without a challenge needs no clearance cookie.
  const siteReady = s.cookie_configured || s.session_ready;
  $('pill-access').textContent = s.cookie_refreshing ? 'Refreshing access…'
    : s.cookie_error ? 'Access refresh failed'
    : siteReady ? (s.account_configured ? 'Site access ready · Account cookie set' : 'Site access ready · Guest')
    : s.cookie_minting ? 'Site access pending' : 'Clearance cookie missing';
  $('pill-access').className = 'pill ' + (s.cookie_refreshing ? '' : s.cookie_error || !siteReady ? 'err' : 'ok');
  const sched = s.scheduler;
  $('pill-sched').textContent = sched.running ? 'Job running'
    : sched.enabled ? 'Next run: ' + dateTime(sched.next_run_at) : 'Schedule disabled';
  $('pill-sched').className = 'pill ' + (sched.running ? 'ok' : '');
  $('stat-files').textContent = s.downloaded.toLocaleString();
  $('stat-bytes').textContent = bytes(s.downloaded_bytes);
  $('stat-active').textContent = s.active_tasks;

  $('btn-refresh-cookie').disabled = !s.cookie_minting || s.cookie_refreshing || cookieRefreshPending;
  const clearance = $('cookie-detail');
  if (clearance) {
    if (s.cookie_refreshing) {
      clearance.textContent = 'Refreshing site access. Waiting for the browser to finish.';
    } else if (s.cookie_error) {
      clearance.textContent = 'Clearance refresh failed: ' + s.cookie_error;
    } else if (s.cookie_configured) {
      const age = s.cookie_age_secs == null ? '' : `, ${duration(s.cookie_age_secs)} old`;
      clearance.textContent = `Access cookie: ${src}${age}. Reused until the site rejects it.` +
        (s.browser_running ? ' Browser ready.' : '');
    } else if (s.cookie_minting) {
      clearance.textContent = 'Site access will refresh automatically when needed.';
    } else if (s.session_ready) {
      clearance.textContent = 'Automatic site access is disabled. The site currently loads without a clearance cookie.';
    } else {
      clearance.textContent = 'Automatic site access is disabled. Paste a cf_clearance value in the session cookie field.';
    }
  }

  $('btn-check-access').disabled = accessCheckPending || s.cookie_refreshing;
  const detail = $('access-detail');
  if (detail) {
    if (accessCheckPending) {
      detail.textContent = 'Requesting the listing to confirm access…';
    } else if (s.account_configured) {
      detail.textContent = `Account cookie configured; login validity is not verified. ${s.prefer_hd ? 'HD is requested first, with standard-quality fallback.' : 'Standard quality is selected.'}`;
    } else {
      detail.textContent = 'Browsing as a guest. Only the standard-quality file is available without an account cookie.';
    }
    if (!s.session_ready) detail.textContent += ' Visiting the listing will establish the site session.';
  }

  $('settings-banner').innerHTML = (siteReady || s.cookie_minting) ? '' :
    '<div class="banner warn">Cloudflare clearance is not configured. Enable automatic site access ' +
    'or include a cf_clearance cookie in the session cookie field.</div>';
}

const duration = (secs) => {
  if (secs < 60) return `${secs}s`;
  if (secs < 3600) return `${Math.floor(secs / 60)}m`;
  return `${Math.floor(secs / 3600)}h`;
};

async function loadStatus() {
  const revision = statusRevision;
  try {
    const status = await api('/p91/api/status');
    // A slow poll must not overwrite a newer push update.
    if (revision === statusRevision) renderStatus(status);
  } catch (e) { /* the event stream reports connection failures */ }
}

// ── listing ───────────────────────────────────────────────────────────────
function renderCards(data) {
  return data.videos.map((v, i) => `
    <div class="card">
      ${v.image_url
        ? `<img alt="" class="thumb" src="${esc(v.image_url)}" referrerpolicy="no-referrer" loading="lazy" onerror="this.style.visibility='hidden'">`
        : '<div class="thumb"></div>'}
      <div class="body">
        <div class="title" title="${esc(v.title)}">
          <span class="rank">#${(data.page - 1) * data.per_page + (v.rank ?? i + 1)}</span> ${esc(v.title)}
        </div>
        <div class="row">
          <span class="muted">${v.hd ? '<span class="tag">HD</span> ' : ''}${v.original ? '<span class="tag">91</span> ' : ''}${v.duration_secs ? Math.round(v.duration_secs / 60) + ' min' : ''}</span>
          <button class="tiny" data-id="${esc(v.id)}" data-url="${esc(v.url)}"
                  data-title="${esc(v.title)}" data-rank="${v.rank ?? ''}"
                  data-vid="${esc(v.vid ?? '')}"
                  ${v.downloaded || v.in_progress ? 'disabled' : ''}>
            ${v.downloaded ? 'Downloaded' : v.in_progress ? 'Downloading' : 'Download'}
          </button>
        </div>
      </div>
    </div>`).join('');
}

// ── tasks and history ─────────────────────────────────────────────────────
const { loadTasks, loadHistory, receiveTask, mutateTasks, linkBrowser } = createVideoLibrary({
  renderCards,
  updateLinkButtons,
  describe(link) {
    return { meta: `${link.daily_quota} per run` };
  },
  apiBase: '/p91/api',
  loadStatus,
  progress: (t) => t.state === 'completed' ? 100
    : t.total_bytes > 0 ? Math.min(100, (t.downloaded_bytes / t.total_bytes) * 100) : 0,
  detail: (t) => t.state === 'running' || t.state === 'paused'
    ? (t.total_bytes > 0 ? `${bytes(t.downloaded_bytes)} / ${bytes(t.total_bytes)}` : bytes(t.downloaded_bytes))
    : (t.message || ''),
});

// ── settings ──────────────────────────────────────────────────────────────
const FIELDS = ['cookie', 'user_agent', 'site_base', 'prefer_hd', 'hd_only',
  'title_filter', 'title_filter_regex', 'max_pages', 'min_duration_secs', 'concurrent_videos',
  'browser_enabled', 'browser_path', 'browser_profile_dir'];

const syncPresets = bindSettingPresets({
  max_pages: presets.pages,
  concurrent_videos: presets.concurrency,
});
let savedSettings = null;
let settingsSaving = false;
const queueSettings = scheduleRender(updateSettingsControls);
const queueLinkSearch = scheduleRender(updateLinkButtons);
function readSettings() {
  const values = Object.fromEntries(FIELDS.map((key) => {
    const el = $(key);
    const value = el.type === 'number' ? Number(el.value)
      : el.tagName === 'SELECT' ? el.value === 'true' : el.value;
    return [key, value];
  }));
  values.links = [...document.querySelectorAll('.ranking-link')].map((row) => ({
    url: row.querySelector('[data-link-url]').value.trim(),
    daily_quota: Number(row.querySelector('[data-link-quota]').value),
  }));
  return values;
}
function settingsChanged() {
  if (savedSettings === null) return false;
  const current = readSettings();
  return FIELDS.some((key) => current[key] !== savedSettings[key])
    || JSON.stringify(current.links) !== JSON.stringify(configuredLinks(savedSettings));
}
function updateSettingsControls() {
  const dirty = settingsChanged();
  $('btn-save').disabled = !dirty || settingsSaving;
  $('btn-discard').disabled = !dirty || settingsSaving;
  $('btn-save').textContent = settingsSaving ? 'Saving…' : 'Save settings';
  $('save-note').classList.toggle('is-dirty', dirty);
  $('save-note').textContent = settingsSaving ? 'Saving changes…' : dirty ? 'Unsaved changes' : 'All changes saved';
  $('regex-hint').hidden = $('title_filter_regex').value !== 'true';
  $('title_filter').placeholder = $('title_filter_regex').value === 'true' ? 'e.g. (?i)keyword' : 'All titles';
}
function configuredLinks(cfg) {
  const links = cfg.links?.length ? cfg.links : [{ url: cfg.popular_path, daily_quota: cfg.top_n }];
  return links.map((link) => ({ url: link.url, daily_quota: link.daily_quota }));
}
function addLinkRow(link = { url: '', daily_quota: 10 }) {
  const row = document.createElement('details');
  row.className = 'ranking-link settings-item';
  row.innerHTML = `<summary><span class="settings-item-icon" aria-hidden="true">↗</span><span class="settings-item-summary"><strong data-link-name></strong><span data-link-preview></span></span><span class="settings-item-edit">Edit</span></summary>
    <div class="settings-item-fields">
      <label class="field full">Listing URL or path
        <input data-link-url required placeholder="https://www.91porn.com/v.php?category=top&viewtype=basic"><span class="hint">Use a full listing URL or a path on your configured site.</span></label>
      <label class="field">Downloads per run
        <input data-link-quota type="number" required min="1" max="100"><span class="hint">Number of new completed downloads to save from this link.</span></label>
      <div class="settings-item-actions full"><button type="button" class="tiny danger" data-remove-link>Remove link</button></div>
    </div>`;
  const urlInput = row.querySelector('[data-link-url]');
  urlInput.value = link.url;
  row.querySelector('[data-link-quota]').value = link.daily_quota;
  const updateSummary = () => {
    row.querySelector('[data-link-name]').textContent = urlInput.value.trim() || 'New listing link';
    const quota = row.querySelector('[data-link-quota]').value;
    const quotaText = quota ? `${quota} ${quota === '1' ? 'download' : 'downloads'} per run` : 'Set a download quota';
    row.querySelector('[data-link-preview]').textContent = quotaText;
  };
  urlInput.addEventListener('input', updateSummary);
  updateSummary();
  row.addEventListener('input', updateSummary);
  row.querySelector('[data-remove-link]').onclick = () => {
    const next = row.nextElementSibling || row.previousElementSibling;
    row.remove();
    updateLinkButtons();
    updateSettingsControls();
    (next && !next.hidden ? next.querySelector('summary') : $('btn-add-link')).focus();
  };
  $('ranking-links').appendChild(row);
  return row;
}
function updateLinkButtons() {
  const buttons = document.querySelectorAll('[data-remove-link]');
  buttons.forEach((button) => { button.disabled = buttons.length === 1; });
  const rows = [...$('ranking-links').children];
  const query = $('ranking-search').value.trim().toLowerCase();
  let visible = 0;
  for (const row of rows) {
    row.hidden = !row.querySelector('[data-link-url]').value.toLowerCase().includes(query);
    if (!row.hidden) visible++;
  }
  $('ranking-count').textContent = rows.length;
  $('ranking-search-count').textContent = query ? `${visible} of ${rows.length} links` : `${rows.length} listing ${rows.length === 1 ? 'link' : 'links'}`;
  $('no-ranking-matches').hidden = visible > 0;
}
$('ranking-search').addEventListener('input', queueLinkSearch);
$('ranking-search').addEventListener('keydown', (event) => {
  if (event.key === 'Enter') event.preventDefault();
});
$('settings-form').addEventListener('invalid', (event) => {
  const row = event.target.closest('.ranking-link');
  if (row) {
    $('ranking-search').value = '';
    updateLinkButtons();
    row.open = true;
  }
}, true);
$('btn-add-link').onclick = () => {
  $('ranking-search').value = '';
  const row = addLinkRow();
  updateLinkButtons();
  row.open = true;
  row.querySelector('input').focus();
  updateSettingsControls();
};
function populateSettings(cfg) {
  $('ranking-links').innerHTML = '';
  configuredLinks(cfg).forEach((link, index) => {
    addLinkRow(link).dataset.savedIndex = index;
  });
  updateLinkButtons();
  for (const key of FIELDS) $(key).value = String(cfg[key] ?? '');
  syncPresets();
  updateSettingsControls();
}
async function loadSettings() {
  savedSettings = await api('/p91/api/config');
  populateSettings(savedSettings);
  linkBrowser.update(configuredLinks(savedSettings), true);
  $('settings-fields').disabled = false;
}
async function saveSettings() {
  settingsSaving = true;
  $('settings-fields').disabled = true;
  $('settings-error').hidden = true;
  updateSettingsControls();
  try {
    const previous = savedSettings;
    savedSettings = await api('/p91/api/config', { method: 'PUT', body: JSON.stringify(readSettings()) });
    const reload = ['title_filter', 'title_filter_regex', 'site_base', 'hd_only', 'min_duration_secs'].some((key) => previous[key] !== savedSettings[key]);
    linkBrowser.update(configuredLinks(savedSettings), reload);
    populateSettings(savedSettings);
    toast('Settings saved', 'ok');
    loadStatus();
  } catch (e) {
    $('settings-error').textContent = e.message;
    $('settings-error').hidden = false;
    $('settings-error').scrollIntoView({ block: 'center' });
  } finally {
    settingsSaving = false;
    $('settings-fields').disabled = false;
    updateSettingsControls();
  }
}
$('settings-form').addEventListener('input', queueSettings);
$('settings-form').addEventListener('change', queueSettings);
$('settings-form').addEventListener('invalid', (event) => {
  const details = event.target.closest('details');
  if (details) details.open = true;
}, true);
$('btn-discard').onclick = () => {
  populateSettings(savedSettings);
  $('settings-error').hidden = true;
};
window.addEventListener('beforeunload', (event) => {
  if (settingsChanged()) { event.preventDefault(); event.returnValue = ''; }
});

// ── wiring ────────────────────────────────────────────────────────────────
$('btn-run').onclick = async () => {
  try { await api('/p91/api/daily/run', { method: 'POST' }); toast('Download job started', 'ok'); }
  catch (e) { toast(e.message, 'err'); }
};
$('btn-pause').onclick = async () => { await api('/p91/api/daily/pause', { method: 'POST' }); toast('Pausing all downloads'); };
$('btn-cancel').onclick = async () => { await api('/p91/api/daily/cancel', { method: 'POST' }); toast('Cancelling all downloads'); };
$('btn-resume').onclick = async () => {
  const r = await api('/p91/api/tasks/resume-all', { method: 'POST' });
  toast(`Resumed ${r.count} task(s)`, 'ok');
};
$('settings-form').onsubmit = (event) => { event.preventDefault(); if (!settingsSaving && settingsChanged()) saveSettings(); };
$('btn-refresh-cookie').onclick = async () => {
  if ($('btn-refresh-cookie').disabled) return;
  cookieRefreshPending = true;
  if (latestStatus) renderStatus({ ...latestStatus, cookie_refreshing: true, cookie_error: null });
  $('btn-refresh-cookie').disabled = true;
  try {
    await api('/p91/api/cookie/refresh', { method: 'POST' });
    toast('Fresh clearance cookie adopted', 'ok');
  } catch (e) {
    toast(e.message, 'err');
  } finally {
    cookieRefreshPending = false;
    await loadStatus();
    if (latestStatus) renderStatus(latestStatus);
  }
};
$('btn-check-access').onclick = async () => {
  if ($('btn-check-access').disabled) return;
  accessCheckPending = true;
  if (latestStatus) renderStatus(latestStatus);
  try {
    const r = await api('/p91/api/access/check', { method: 'POST' });
    toast(`Access works — ${r.videos} videos on page 1`, 'ok');
  } catch (e) {
    toast(e.message, 'err');
  } finally {
    accessCheckPending = false;
    await loadStatus();
    if (latestStatus) renderStatus(latestStatus);
  }
};

for (const id of ['btn-run', 'btn-pause', 'btn-cancel', 'btn-resume']) {
  const button = $(id);
  const action = button.onclick;
  button.onclick = () => {
    if (id === 'btn-cancel' && !confirm('Cancel all downloads for this source and remove partial files?')) return;
    runAction(button, () => mutateTasks(action));
  };
}

// Live snapshots cover startup and reconnects; poll only if the stream is down.
const es = connectEvents('/p91/api/events');
es.addEventListener('status', (ev) => renderStatus(JSON.parse(ev.data)));
es.addEventListener('task', (ev) => receiveTask(JSON.parse(ev.data)));
function reconcileLibrary() {
  loadTasks({ fresh: true });
  if ($('history-tab').getAttribute('aria-selected') === 'true') loadHistory({ fresh: true });
}
es.addEventListener('open', reconcileLibrary);
es.addEventListener('resync', reconcileLibrary);

loadSettings().catch((e) => {
  $('link-empty').textContent = 'Could not load links. Reload the page to try again.';
  toast('Could not load settings: ' + e.message, 'err');
  $('btn-save').disabled = true;
  $('save-note').textContent = 'Could not load settings. Reload to try again.';
});
pollWhenVisible(() => {
  if (es.readyState !== EventSource.OPEN) return Promise.all([loadStatus(), loadTasks()]);
}, 15000);
