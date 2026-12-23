import { chatKey, channelName, subscriptions, subscriptionState, openSubscription, refreshSubscriptions } from "./telegram-settings.js";
import { createSnapshotRefresh } from "./snapshot-refresh.js";
import { $, api, bindTabs, bindHistoryPagination, connectEvents, scheduleRender, reconcileRows, historyPeriod, dateTime, label, sizeLabel, bytes, esc, toast } from "./shared.js";

const statusEl = document.querySelector("#status");
const requestEl = document.querySelector("#request-status");
const filesEl = document.querySelector("#downloaded-files");
const bytesEl = document.querySelector("#downloaded-bytes");
const activeEl = document.querySelector("#active-count");
const downloadsEl = document.querySelector("#tasks-body");
const completedEl = document.querySelector("#history-body");
const tabEls = [...document.querySelectorAll('[role="tab"]')];
const controls = Object.fromEntries(["pause", "resume", "cancel"].map(action => [action, document.querySelector(`#btn-${action}`)]));
let loginStep = null;
let paused = false;
let cancelling = false;
let scanning = false;
let controlBusy = false;
let historyBusy = false;
let channelNamesSignature = null;
let historyRevision = null;
let requestStatus = null;
const isReady = () => loginStep?.step === 'ready';
function updateControls() {
  const unavailable = controlBusy || cancelling || !isReady();
  controls.pause.disabled = unavailable || paused;
  controls.resume.disabled = unavailable || !paused;
  controls.cancel.disabled = unavailable;
  $('btn-browse-resume').disabled = controls.resume.disabled;
  $('btn-run').disabled = unavailable || paused;
}
const historyPager = bindHistoryPagination(renderHistoryPage);

bindTabs(tabEls, (tab) => {
  if (tab.id === 'completed-tab') loadHistory();
  if (tab.id === 'browse-tab') {
    returnButton.hidden = true;
    openFirstChat();
  }
});

// ── chats ─────────────────────────────────────────────────────────────────
// Browsing has its own cursors; it never changes the downloader's scan position.
const viewport = document.querySelector('.viewport');
const wide = matchMedia('(min-width: 761px)');
const layout = $('chat-layout');
const chatList = $('chat-list');
const chatSearch = $('chat-list-search');
const mediaGrid = $('browse-grid');
const returnButton = $('btn-back-chat');
const shortDate = new Intl.DateTimeFormat('en-GB', { day: 'numeric', month: 'short', year: 'numeric' });
// The open chat: { id, name, cursors, page, next, wanted, loaded }.
let chat = null;
let mediaRequest = null;
let listScroll = 0;
let detailScroll = 0;
let activeTransfers = [];
// The server runs requests one at a time in this order and reports outcomes
// only as status text. `chat` is a chatKey, or null when a link has no known ID.
let downloads = [];
let subscribing = [];

const subscribed = (chatId) => subscriptions()?.find(item => chatKey(item.chat_id) === chatKey(chatId));
const chatTitle = (item) => {
  const name = channelName(item.id);
  return name === item.id && item.name ? item.name : name;
};

function renderChatList() {
  const saved = subscriptions();
  if (!saved) return;
  const query = chatSearch.value.trim().toLowerCase();
  const items = saved.map(item => ({
    id: item.chat_id, name: channelName(item.chat_id), note: item.download_filter || 'All matching media',
  }));
  const matches = items.filter(item => `${item.name} ${item.id} ${item.note}`.toLowerCase().includes(query));
  // Keep a previewed chat in the list so it stays reachable on a narrow screen.
  if (chat && !subscribed(chat.id)) matches.unshift({ id: chat.id, name: chatTitle(chat), note: 'Preview, not subscribed' });
  $('chat-list-count').textContent = saved.length || '';
  chatSearch.hidden = saved.length < 8 && !query;
  $('chat-list-empty').hidden = matches.length > 0;
  $('chat-list-empty').textContent = saved.length ? 'No matching chats.' : 'No subscriptions yet. Paste a chat link above to add one.';
  reconcileRows(chatList, matches.map(item => {
    const row = document.createElement('li');
    row.dataset.rowId = chatKey(item.id);
    const selected = chat && chatKey(chat.id) === chatKey(item.id);
    row.innerHTML = `<button type="button" data-chat="${esc(item.id)}" ${selected ? 'aria-current="true"' : ''}><strong>${esc(item.name)}</strong><span>${esc(item.note)}</span></button>`;
    return row;
  }));
}

function renderChatDetail() {
  const ready = isReady();
  $('btn-browse-refresh').disabled = !ready || !chat || Boolean(mediaRequest);
  $('browse-pagination').hidden = !chat?.loaded || (chat.page === 0 && chat.next === null);
  $('browse-paused').hidden = !paused || cancelling;
  if (!chat) return;
  $('browse-page').textContent = `Page ${chat.page + 1}`;
  $('browse-prev').disabled = !ready || Boolean(mediaRequest) || chat.page === 0;
  $('browse-next').disabled = !ready || Boolean(mediaRequest) || chat.next === null;
  $('chat-name').textContent = chatTitle(chat);
  const subscription = subscribed(chat.id);
  const state = subscriptions() ? subscriptionState(chat.id) : '';
  $('chat-meta').textContent = subscription
    ? `Subscribed · ${subscription.download_filter || 'All matching media'}`
    : 'Not subscribed. Previewing does not download anything.';
  $('btn-edit-subscription').hidden = !subscription && !state;
  $('chat-unsaved').hidden = !state;
  $('chat-unsaved').textContent = { added: 'Subscription not saved', edited: 'Unsaved edits', removed: 'Removal not saved' }[state] || '';
  const pending = subscribing.some(item => item.chat === chatKey(chat.id));
  const button = $('btn-subscribe');
  button.hidden = !subscriptions() || Boolean(subscription) || Boolean(state);
  button.disabled = !ready || pending;
  button.textContent = pending ? 'Subscribing…' : chatLink(chat.id) ? 'Subscribe' : 'Add in Preferences';
}
function renderChats() {
  renderChatList();
  renderChatDetail();
}

function showMediaMessage(text, failed = false) {
  $('browse-banner').hidden = !text;
  $('browse-banner').classList.toggle('is-error', failed);
  $('browse-message').textContent = text;
  $('btn-browse-retry').hidden = !failed;
}

function openChat(id) {
  mediaRequest?.abort();
  mediaRequest = null;
  chat = { id, name: '', cursors: [0], page: 0, next: null, wanted: 0, loaded: false };
  mediaGrid.replaceChildren();
  showMediaMessage('');
  renderChats();
  updateCards();
  loadMedia(0);
}
function showChat(id) {
  if (layout.dataset.view === 'list') listScroll = viewport.scrollTop;
  layout.dataset.view = 'detail';
  if (!chat || chatKey(chat.id) !== chatKey(id)) openChat(id);
  if (wide.matches) return;
  viewport.scrollTop = 0;
  $('chat-name').focus({ preventScroll: true });
}
// A narrow screen starts on the list, so only a wide one opens a chat by itself.
function openFirstChat() {
  if (chat || !wide.matches || !isReady() || $('telegram-browse').hidden) return;
  const first = subscriptions()?.[0];
  if (first) openChat(first.chat_id);
}

async function loadMedia(page) {
  const target = chat;
  if (!target || !isReady()) return;
  mediaRequest?.abort();
  const request = new AbortController();
  mediaRequest = request;
  target.wanted = page;
  mediaGrid.setAttribute('aria-busy', 'true');
  showMediaMessage('Loading photos and videos…');
  renderChatDetail();
  try {
    const query = new URLSearchParams({ chat: target.id, before: target.cursors[page] });
    const data = await api('/telegram/api/media?' + query, { signal: request.signal });
    if (mediaRequest !== request) return;
    const turned = page !== target.page;
    Object.assign(target, { name: data.chat_name, page, next: data.next_before, loaded: true });
    if (target.next !== null) target.cursors[page + 1] = target.next;
    renderMedia(data.media);
    showMediaMessage('');
    if (turned) $('chat-name').scrollIntoView({ block: 'nearest' });
  } catch (error) {
    if (mediaRequest !== request || error.name === 'AbortError') return;
    showMediaMessage(error.message, true);
  } finally {
    if (mediaRequest === request) {
      mediaRequest = null;
      mediaGrid.removeAttribute('aria-busy');
      renderChats();
    }
  }
}

function renderMedia(media) {
  mediaGrid.innerHTML = media.map(item => {
    const title = item.caption || `Message ${item.message_id}`;
    const duration = item.duration_secs > 0 ? `${Math.floor(item.duration_secs / 60)}:${String(item.duration_secs % 60).padStart(2, '0')}` : '';
    const resolution = item.media_type !== 'video' ? ''
      : item.width > 0 && item.height > 0 ? `${Math.min(item.width, item.height)}p` : 'Resolution unknown';
    const facts = [label(item.media_type), resolution, bytes(item.size)].filter(Boolean).join(' · ');
    return `<div class="card">
      <div class="thumb browse-thumb"><span class="muted">${label(item.media_type)} preview unavailable</span>${item.image_url ? `<img alt="" src="${esc(item.image_url)}" loading="lazy">` : ''}${duration ? `<span class="thumb-duration">${duration}</span>` : ''}</div>
      <div class="bar" hidden><i></i></div>
      <div class="body"><div class="title" title="${esc(title)}">${esc(title)}</div>
        <div class="muted card-facts">${facts}</div>
        <p class="card-error" hidden></p>
        <div class="row"><time class="muted" datetime="${esc(item.date)}" title="Message ${item.message_id}">${shortDate.format(new Date(item.date))}</time><button class="tiny" type="button" data-message="${item.message_id}" data-downloaded="${item.downloaded}" aria-label="Download ${esc(title)}">Download</button></div>
      </div></div>`;
  }).join('') || '<p class="empty">No photos or videos on this page. Other media types are not shown in previews.</p>';
  mediaGrid.querySelectorAll('img').forEach(image => {
    image.addEventListener('error', () => image.remove(), { once: true });
    image.addEventListener('load', () => { image.previousElementSibling.hidden = true; }, { once: true });
  });
  updateCards();
}

const findDownload = (key, message) => downloads.find(item => item.chat === key && item.message === message);
// Cards follow live transfers and request outcomes without reloading the page.
function updateCards() {
  const key = chat && chatKey(chat.id);
  const waiting = downloads.filter(item => item.chat === key && item.state === 'queued').length;
  $('browse-queue').hidden = !chat || !waiting;
  $('browse-queue-text').textContent = `${waiting} ${waiting === 1 ? 'request' : 'requests'} in progress.${scanning ? ' A scan is running, so new requests start when it finishes.' : ''}`;
  for (const button of mediaGrid.querySelectorAll('button[data-message]')) {
    const message = Number(button.dataset.message);
    const request = findDownload(key, message);
    const transfer = activeTransfers.find(item => item.msg_id === message && item.source_name === chat.name);
    const percent = transfer ? Math.round(Math.min(100, Math.max(0, transfer.percent))) : 0;
    const [state, text] = transfer ? ['running', `${percent}%`]
      : button.dataset.downloaded === 'true' ? ['completed', 'Downloaded']
      : request?.state === 'queued' ? ['queued', 'Queued']
      // The server also reports this when preferences skip the file.
      : request?.state === 'finished' ? ['finished', 'Finished']
      : request?.state === 'failed' ? ['failed', 'Retry'] : ['', 'Download'];
    const card = button.closest('.card');
    button.dataset.state = state;
    if (button.textContent !== text) button.textContent = text;
    button.title = state === 'finished' ? 'Refresh to see whether it was saved or skipped by your preferences' : '';
    button.setAttribute('aria-label', `${text}: ${card.querySelector('.title').textContent}`);
    button.disabled = !isReady() || paused || cancelling || !['', 'failed'].includes(state);
    const bar = card.querySelector('.bar');
    bar.hidden = !transfer;
    bar.firstElementChild.style.width = `${percent}%`;
    const error = card.querySelector('.card-error');
    error.hidden = state !== 'failed';
    error.textContent = state === 'failed' ? request.error : '';
  }
}

// Register before sending: the outcome may arrive ahead of the response.
async function requestDownload(key, message, send) {
  downloads = downloads.filter(item => item.chat !== key || item.message !== message);
  const request = { chat: key, message, state: 'queued', error: '' };
  downloads.push(request);
  updateCards();
  try { return await send(); }
  catch (error) {
    Object.assign(request, { state: 'failed', error: error.message });
    updateCards();
    throw error;
  }
}
async function requestSubscription(key, link) {
  const request = { chat: key };
  subscribing.push(request);
  renderChatDetail();
  try {
    return await api('/telegram/subscriptions', { method: 'POST', body: JSON.stringify({ chat_link: link }) });
  } catch (error) {
    subscribing = subscribing.filter(item => item !== request);
    renderChatDetail();
    throw error;
  }
}

async function finishSubscription(text) {
  const request = subscribing.shift();
  renderChatDetail();
  if (text.startsWith('Could not')) {
    if (request) toast(text, 'err');
    return;
  }
  if (request) toast(text, 'ok');
  const added = await refreshSubscriptions();
  if (!request?.chat || !chat || chatKey(chat.id) !== request.chat || subscribed(chat.id)) return;
  // A username is stored as its numeric ID. Follow the open preview to that ID.
  const name = text.replace(/^(Subscribed|Already subscribed) to /, '');
  const matches = added.length === 1 ? added : (subscriptions() || []).filter(item => channelName(item.chat_id) === name);
  if (matches.length !== 1) return;
  const key = chatKey(matches[0].chat_id);
  for (const item of downloads) if (item.chat === request.chat) item.chat = key;
  chat.id = matches[0].chat_id;
  renderChats();
  updateCards();
}

function receiveRequestStatus(text) {
  if (text === requestStatus) return;
  const initial = requestStatus === null;
  requestStatus = text;
  // The first snapshot may repeat an outcome from before this page opened.
  if (initial) return;
  requestEl.textContent = text;
  requestEl.classList.toggle('is-error', text.startsWith('Could not'));
  const outcome = text.match(/^(Finished downloading|Could not download) message (\d+) from /);
  if (outcome) {
    const request = downloads.find(item => item.state === 'queued' && item.message === Number(outcome[2]));
    if (!request) return;
    const failed = outcome[1] === 'Could not download';
    Object.assign(request, { state: failed ? 'failed' : 'finished', error: failed ? text : '' });
    if (failed) toast(text, 'err');
    updateCards();
  } else if (/^(Subscribed|Already subscribed|Could not subscribe) to /.test(text)) {
    finishSubscription(text).catch(error => toast(`Could not refresh subscriptions: ${error.message}`, 'err'));
  }
}

chatList.addEventListener('click', event => {
  const button = event.target.closest('button[data-chat]');
  if (button) showChat(button.dataset.chat);
});
chatSearch.addEventListener('input', renderChatList);
$('btn-chat-back').onclick = () => {
  layout.dataset.view = 'list';
  viewport.scrollTop = listScroll;
  chatList.querySelector('[aria-current]')?.focus({ preventScroll: true });
};
$('btn-browse-refresh').onclick = () => {
  const key = chatKey(chat.id);
  downloads = downloads.filter(item => item.chat !== key);
  chat.cursors = [0];
  updateCards();
  loadMedia(0);
};
$('btn-browse-retry').onclick = () => loadMedia(chat.wanted);
$('browse-prev').onclick = () => loadMedia(chat.page - 1);
$('browse-next').onclick = () => loadMedia(chat.page + 1);
$('btn-view-tasks').onclick = () => $('active-tab').click();
mediaGrid.addEventListener('click', async event => {
  const button = event.target.closest('button[data-message]');
  if (!button || button.disabled) return;
  const message = Number(button.dataset.message);
  const chatId = chat.id;
  try {
    await requestDownload(chatKey(chatId), message, () => api('/telegram/api/media/download', {
      method: 'POST', body: JSON.stringify({ chat_id: chatId, message_id: message }),
    }));
  } catch (error) { toast(error.message, 'err'); }
});

function editSubscription() {
  detailScroll = viewport.scrollTop;
  $('settings-tab').click();
  returnButton.textContent = `‹ Back to ${chatTitle(chat)}`;
  returnButton.hidden = false;
  openSubscription(chat.id);
}
$('btn-edit-subscription').onclick = editSubscription;
returnButton.onclick = () => {
  $('browse-tab').click();
  viewport.scrollTop = detailScroll;
  $('btn-edit-subscription').focus({ preventScroll: true });
};
$('btn-subscribe').onclick = async () => {
  const link = chatLink(chat.id);
  if (!link) return editSubscription();
  try { await requestSubscription(chatKey(chat.id), link); }
  catch (error) { toast(error.message, 'err'); }
};
window.addEventListener('telegram:subscriptions', () => {
  renderChats();
  openFirstChat();
});

// ── add by link ───────────────────────────────────────────────────────────
const formEl = $('download-form');
const linkEl = $('chat-link');
const addButtons = Object.fromEntries([...formEl.querySelectorAll('button')].map(button => [button.value, button]));
let adding = false;
// Private channel links carry the channel ID without the -100… dialog offset.
const CHANNEL_OFFSET = 1_000_000_000_000;
// The link that subscribes to a chat, or '' when an ID has no link form.
function chatLink(id) {
  if (!/^-?\d+$/.test(id)) return `@${id.replace(/^@/, '')}`;
  const channel = -Number(id) - CHANNEL_OFFSET;
  return channel > 0 ? `https://t.me/c/${channel}` : '';
}
// Mirrors the forms the server accepts, to offer only the actions that apply.
function parseTarget(input) {
  const value = input.trim();
  if (/^-?\d+$/.test(value)) return { chat: value, link: chatLink(value) };
  if (/^@?\w{1,32}$/.test(value)) return { chat: value.replace(/^@/, ''), link: chatLink(value) };
  const path = value.match(/^(?:https?:\/\/)?(?:t\.me|telegram\.me|telegram\.dog|tg\.dev|telesco\.pe)\/([^?#]+)/i)?.[1];
  const parts = path?.split('/').filter(Boolean) ?? [];
  if (!parts.length) return null;
  if (parts[0] === 'joinchat' || parts[0].startsWith('+')) return { link: value, invite: true };
  const kind = parts[0] === 's' || parts[0] === 'c' ? parts.shift() : '';
  const name = parts.shift() ?? '';
  if (!(kind === 'c' ? /^\d+$/ : /^\w{1,32}$/).test(name)) return null;
  const message = Number(parts.at(-1));
  return {
    chat: kind === 'c' ? String(-(CHANNEL_OFFSET + Number(name))) : name,
    link: value,
    message: Number.isInteger(message) && message > 0 ? message : 0,
  };
}
function updateAddForm() {
  const target = parseTarget(linkEl.value);
  const ready = isReady() && !adding;
  addButtons.preview.disabled = !ready || !target?.chat;
  addButtons.once.disabled = !ready || !target?.message;
  addButtons.subscribe.disabled = !ready || !target?.link;
  $('link-hint').textContent = !linkEl.value.trim() ? 'Paste a message or chat link to download once or subscribe.'
    : !target ? 'This is not a Telegram link, @username or chat ID.'
    : target.invite ? 'Invite link. Subscribing joins the chat with your account.'
    : target.message ? `Link to message ${target.message}.`
    : target.link ? 'Chat link. Downloading once needs a link to a message.'
    : 'This ID can be previewed. Open it to add it in Preferences.';
}
linkEl.addEventListener('input', updateAddForm);
formEl.addEventListener('submit', async event => {
  event.preventDefault();
  const target = parseTarget(linkEl.value);
  const action = event.submitter?.value;
  if (!target || !action) return;
  if (action === 'preview') {
    showChat(target.chat);
    return;
  }
  const key = target.chat ? chatKey(target.chat) : null;
  const link = target.link;
  adding = true;
  updateAddForm();
  try {
    if (action === 'subscribe') await requestSubscription(key, link);
    else await requestDownload(key, target.message, () => api('/telegram/downloads', { method: 'POST', body: JSON.stringify({ chat_link: link }) }));
    linkEl.value = '';
  } catch (error) {
    requestEl.textContent = error.message || 'Could not reach the downloader';
    requestEl.classList.add('is-error');
  } finally {
    adding = false;
    updateAddForm();
  }
});

// ── controls ──────────────────────────────────────────────────────────────
// These stay visible outside the Tasks tab, so failures use a toast.
async function runControl(action) {
  controlBusy = true;
  updateControls();
  try {
    const result = await api(`/telegram/${action}`, { method: 'POST' });
    if (result.message) toast(result.message, 'ok');
  } catch (error) {
    toast(error.message || 'Could not reach the downloader', 'err');
  } finally {
    controlBusy = false;
    updateControls();
  }
}
controls.pause.onclick = () => runControl('pause');
controls.resume.onclick = () => runControl('resume');
controls.cancel.onclick = () => {
  if (confirm('Cancel all Telegram downloads? This deletes partial files and retry data, then pauses Telegram.')) runControl('cancel');
};
$('btn-browse-resume').onclick = () => runControl('resume');
$('btn-run').onclick = () => runControl('scan');

function setText(selector, value, root = document) {
  root.querySelector(selector).textContent = value;
}

function updateHistoryControls() {
  historyPager.setDisabled(historyBusy);
  document.querySelector('#btn-reload-history').disabled = historyBusy;
  document.querySelector('#btn-clear-history').disabled = historyBusy || !completedEl.children.length;
  completedEl.querySelectorAll('button').forEach(button => { button.disabled = historyBusy; });
}

function renderHistory(items, days) {
  const historyEmpty = document.querySelector('#history-empty');
  historyEmpty.hidden = items.length !== 0;
  historyEmpty.textContent = `No downloads in the last ${days} days.`;
  historyPager.update(items);
}

function renderHistoryPage(items) {
  const rows = [];
  for (const item of items) {
    const row = document.createElement("tr");
    row.dataset.rowId = item.id;
    row.innerHTML = `
      <td><span class="truncate file"></span></td>
      <td class="muted msg"></td>
      <td class="muted size"></td>
      <td class="muted"><time></time></td>
      <td><span class="tag completed">Completed</span></td>
      <td class="muted"><span class="truncate path"></span></td>
      <td><button class="tiny" type="button" data-forget>Forget</button></td>`;
    row.querySelector('button').dataset.forget = item.id;
    row.querySelector('button').title = 'Forget this record and allow downloading again; keep the saved file';
    setText(".file", item.file_name, row);
    row.querySelector('.file').title = item.file_name;
    setText(".size", sizeLabel(item.size), row);
    setText(".msg", `#${item.msg_id}`, row);
    setText(".path", item.path, row);
    row.querySelector('.path').title = item.path;
    const date = new Date(item.completed_at);
    const time = row.querySelector("time");
    time.dateTime = date.toISOString();
    time.textContent = dateTime(item.completed_at);
    rows.push(row);
  }
  reconcileRows(completedEl, rows);
  updateHistoryControls();
}

const historySnapshots = createSnapshotRefresh((signal) => api('/telegram/api/history', { signal }), (snapshot) => {
  renderHistory(snapshot.records, snapshot.history_retention_days);
  historyPeriod('telegram', snapshot.history_retention_days);
  filesEl.textContent = snapshot.downloaded_files.toLocaleString();
  bytesEl.textContent = sizeLabel(snapshot.downloaded_bytes);
}, (error) => { throw error; });
function refreshHistory() { return historySnapshots.refresh({ fresh: true }); }

async function historyAction(path, message) {
  if (historyBusy) return;
  historyBusy = true;
  updateHistoryControls();
  const banner = document.querySelector('#history-banner');
  banner.hidden = true;
  banner.className = 'banner';
  try {
    if (path) await api(path, { method: 'DELETE' });
    await refreshHistory();
    if (message) {
      banner.textContent = message;
      banner.hidden = false;
    }
  } catch (error) {
    banner.textContent = error.message;
    banner.className = 'banner err';
    banner.hidden = false;
  } finally {
    historyBusy = false;
    updateHistoryControls();
  }
}

function loadHistory() { return historyAction(); }
document.querySelector('#btn-reload-history').onclick = loadHistory;
document.querySelector('#btn-clear-history').onclick = () => {
  if (!confirm('Clear retained history? Saved files are kept and these messages can be requested again. Chat scan positions are unchanged.')) return;
  historyAction('/telegram/api/history', 'History cleared. Saved files were kept.');
};
completedEl.addEventListener('click', (event) => {
  const button = event.target.closest('button[data-forget]');
  if (button) historyAction('/telegram/api/history/' + encodeURIComponent(button.dataset.forget), 'Removed from history. You can request the message again; the saved file was kept.');
});

function render(snapshot) {
  const channelNames = snapshot.channel_names || {};
  const namesSignature = JSON.stringify(channelNames);
  if (namesSignature !== channelNamesSignature) {
    channelNamesSignature = namesSignature;
    window.dispatchEvent(new CustomEvent('telegram:channel-names', { detail: channelNames }));
  }
  const wasReady = isReady();
  renderLogin(snapshot.login);
  historyPeriod("telegram", snapshot.history_retention_days);
  paused = snapshot.paused;
  cancelling = snapshot.cancelling;
  scanning = Boolean(snapshot.scan?.running);
  activeTransfers = snapshot.active;
  updateControls();
  renderChatDetail();
  updateCards();
  if (!wasReady && isReady()) {
    updateAddForm();
    if (chat && !chat.loaded) loadMedia(chat.wanted);
    openFirstChat();
  }
  statusEl.hidden = !isReady();
  statusEl.textContent = cancelling ? 'Cancelling' : paused ? 'Paused' : scanning ? 'Scanning' : snapshot.next_run_at ? `Next run: ${dateTime(snapshot.next_run_at)}` : label(snapshot.status);
  statusEl.className = 'pill ' + (snapshot.status === 'running' && !paused && !cancelling ? 'ok' : '');
  const loginBadge = document.querySelector('#pill-login');
  const ready = isReady();
  const working = loginStep?.step === 'working';
  loginBadge.textContent = ready ? 'Connected' : working ? 'Connecting' : 'Login required';
  loginBadge.className = 'pill ' + (ready ? 'ok' : working ? '' : 'err');
  document.querySelector('#task-count').textContent = snapshot.active.length || '';
  filesEl.textContent = snapshot.downloaded_files.toLocaleString();
  bytesEl.textContent = sizeLabel(snapshot.downloaded_bytes);
  activeEl.textContent = snapshot.active_count;
  // Live snapshots carry only a history revision; fetch records when it moves.
  if (snapshot.history_revision !== historyRevision) {
    historyRevision = snapshot.history_revision;
    historySnapshots.invalidate();
    if (document.querySelector('#completed-tab').getAttribute('aria-selected') === 'true') {
      historySnapshots.refresh().catch(() => {});
    }
  }

  const rows = [];
  document.querySelector('#tasks-empty').style.display = snapshot.active.length ? 'none' : 'block';
  document.querySelector('#tasks-empty').textContent = !ready ? 'Connect Telegram under Chats to start downloading.'
    : cancelling ? 'Cancelling downloads…'
    : paused ? 'Telegram is paused. Resume it to continue scanning and downloading.'
    : scanning ? 'Scanning subscribed chats. New media appears here when its download starts.'
    : 'No tasks. Completed downloads appear in History.';
  for (const item of snapshot.active) {
    const row = document.createElement('tr');
    row.dataset.rowId = item.id != null ? String(item.id) : `${item.msg_id}:${item.path}`;
    const state = cancelling ? 'cancelling' : paused ? 'paused' : 'running';
    const percent = Math.min(100, Math.max(0, item.percent));
    row.innerHTML = `
      <td><span class="truncate file"></span></td>
      <td class="muted"><span class="truncate source"></span></td>
      <td><span class="tag ${state}">${label(state)}</span></td>
      <td><div class="bar" role="progressbar" aria-label="Download progress" aria-valuenow="${Math.round(percent)}" aria-valuemin="0" aria-valuemax="100"><i style="width:${percent.toFixed(1)}%"></i></div><span class="muted">${percent.toFixed(0)}%</span></td>
      <td class="muted task-speed"></td>
      <td class="muted"><span class="truncate detail"></span></td>`;
    setText('.file', item.file_name, row);
    row.querySelector('.file').title = item.file_name;
    setText('.source', [item.source_name, `Message ${item.msg_id}`].filter(Boolean).join(' · '), row);
    setText('.task-speed', paused || cancelling ? '—' : sizeLabel(item.speed), row);
    setText('.detail', `${sizeLabel(item.downloaded)} / ${sizeLabel(item.total)}`, row);
    row.querySelector('.detail').title = item.path;
    rows.push(row);
  }
  reconcileRows(downloadsEl, rows);
}

const loginForm = document.querySelector("#login-form");
const loginValue = document.querySelector("#login-value");
const loginHash = document.querySelector("#login-hash");
const loginButton = document.querySelector("#login-submit");
const loginError = document.querySelector("#login-error");
function renderLogin(login) {
  if (!login) return;
  const wasReady = isReady();
  const changed = !loginStep || loginStep.id !== login.id || loginStep.step !== login.step;
  loginStep = login;
  const ready = login.step === "ready";
  const hasInput = ["credentials", "phone", "code", "password"].includes(login.step);
  // Submitting a step reports "working". Keep the panel up until the next answer.
  document.querySelector("#login-panel").hidden = ready;
  // A brief reconnect keeps the open chat in place. A new login replaces it.
  if (ready || login.step !== 'working') layout.hidden = !ready;
  else if (!wasReady && !chat) layout.hidden = true;
  if (wasReady && !ready) updateAddForm();
  if (hasInput) {
    for (const step of document.querySelectorAll('#login-steps li')) {
      if (step.dataset.step === login.step) step.setAttribute('aria-current', 'step');
      else step.removeAttribute('aria-current');
    }
  }
  document.querySelector("#login-message").textContent = login.message;
  document.querySelector("#login-value-field").hidden = !hasInput;
  document.querySelector("#login-hash-field").hidden = login.step !== "credentials";
  document.querySelector("#login-help").hidden = login.step !== "credentials";
  document.querySelector("#login-reset").hidden = login.step !== "retry";
  loginValue.required = hasInput;
  loginHash.required = login.step === "credentials";
  loginButton.disabled = login.step === "working" || ready;
  loginButton.textContent = login.step === "retry" ? "Retry login" : login.step === "working" ? "Connecting…" : login.step === "phone" ? "Send code" : "Continue";
  const labels = { credentials: "API ID", phone: "Phone number", code: "Verification code", password: "Two-factor password" };
  document.querySelector("#login-value-label").textContent = labels[login.step] || "Value";
  loginValue.type = login.step === "password" ? "password" : login.step === "phone" ? "tel" : "text";
  loginValue.inputMode = ["credentials", "code"].includes(login.step) ? "numeric" : "text";
  loginValue.autocomplete = login.step === "password" ? "current-password" : login.step === "code" ? "one-time-code" : "off";
  loginValue.placeholder = login.step === "phone" ? "+49…" : "";
  if (changed) {
    loginValue.value = "";
    loginHash.value = "";
    loginError.textContent = "";
    if (hasInput) loginValue.focus();
  }
}
async function submitLogin(value) {
  loginButton.disabled = true;
  document.querySelector("#login-reset").disabled = true;
  loginError.textContent = "";
  try {
    await api("/telegram/login", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id: loginStep.id, value, api_hash: loginHash.value }),
    });
    loginValue.value = "";
    loginHash.value = "";
  } catch (error) {
    loginError.textContent = error.message;
  } finally {
    loginButton.disabled = loginStep.step === "working" || loginStep.step === "ready";
    document.querySelector("#login-reset").disabled = false;
  }
}
loginForm.addEventListener("submit", (event) => {
  event.preventDefault();
  submitLogin(loginStep.step === "retry" ? "retry" : loginValue.value);
});
document.querySelector("#login-reset").addEventListener("click", () => submitLogin("credentials"));

updateAddForm();
const queueSnapshot = scheduleRender(render);
let connectedBefore = false;
connectEvents("/telegram/events", {
  message(event) {
    const snapshot = JSON.parse(event.data);
    // Rendering is coalesced, so read each request outcome before it is replaced.
    receiveRequestStatus(snapshot.request_status);
    queueSnapshot(snapshot);
  },
  open() {
    // Outcomes sent while the page was hidden are lost. Read the result instead.
    if (connectedBefore) {
      subscribing = [];
      if (downloads.some(item => item.state === 'queued')) {
        toast('Reconnected. Refresh the chat to check pending downloads.');
      }
      refreshSubscriptions().catch(() => { /* the next connection retries */ });
    }
    connectedBefore = true;
  },
});
