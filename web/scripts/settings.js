import { $, api, scheduleRender } from './shared.js';
import { bindSettingPresets, presets } from './settings-presets.js';
const paths = ['host', 'telegram_download_path', 'jav_download_path', 'p91_download_path', 'pornhub_download_path', 'temp_path'];
const numbers = ['port', 'history_retention_days', 'min_video_resolution', 'download_limit_mb_per_sec', 'telegram_download_limit_mb_per_sec', 'jav_download_limit_mb_per_sec', 'p91_download_limit_mb_per_sec', 'pornhub_download_limit_mb_per_sec'];
const modules = ['telegram', 'jav', 'p91', 'pornhub'];
const syncPresets = bindSettingPresets({
  download_limit_mb_per_sec: [[0, 'Unlimited'], ...presets.speed],
  min_video_resolution: presets.resolution,
  ...Object.fromEntries(modules.flatMap(name => [
    [`${name}_download_limit_mb_per_sec`, [[0, 'No separate limit'], ...presets.speed]],
    [`${name}_min_video_resolution`, [['', 'Use global minimum'], ...presets.resolution]],
  ])),
});
let current;
let saving = false;
let saved = '';
const queueUpdate = scheduleRender(update);
function visibility() {
  for (const name of modules) {
    const daily = $(`${name}-mode`).value === 'daily';
    const enabled = $(`${name}-enabled`).value === 'true';
    const seconds = Number($(`${name}-interval_secs`).value);
    const interval = seconds % 3600 === 0 ? seconds / 3600 + ' h'
      : seconds % 60 === 0 ? seconds / 60 + ' min' : seconds + ' s';
    const timing = daily ? 'Daily at ' + $(`${name}-daily_time`).value : 'Every ' + interval;
    $(`${name}-summary`).textContent = enabled ? timing : 'Off';
    for (const key of ['mode', 'daily_time', 'interval_secs', 'run_on_start']) {
      const input = $(`${name}-${key}`);
      const inactive = key === 'daily_time' ? !daily : key === 'interval_secs' ? daily : false;
      input.disabled = !enabled || inactive;
      input.closest('.field').hidden = inactive;
    }
  }
}
function openSection() {
  const section = $(location.hash.slice(1) || 'storage');
  if (!section || !$('common-fields').contains(section)) return;
  if (section.tagName === 'DETAILS') section.open = true;
  if (location.hash) section.scrollIntoView();
  highlightSection();
}
window.addEventListener('hashchange', openSection);
const links = [...document.querySelectorAll('.settings-nav a')];
const viewport = document.querySelector('.viewport');
function highlightSection() {
  const top = viewport.getBoundingClientRect().top + 48;
  const last = viewport.scrollTop + viewport.clientHeight >= viewport.scrollHeight - 1;
  const target = $(location.hash.slice(1));
  const visible = target && target.getBoundingClientRect().bottom > top;
  const active = last && visible
    ? links.find(link => link.hash === (target.matches('[data-schedule]') ? '#schedules' : location.hash))
    : last ? links.at(-1) : links.findLast(link => $(link.hash.slice(1)).getBoundingClientRect().top <= top);
  for (const link of links) {
    if (link === (active || links[0])) link.setAttribute('aria-current', 'location');
    else link.removeAttribute('aria-current');
  }
}
viewport.addEventListener('scroll', scheduleRender(highlightSection));
highlightSection();

function read() {
  const config = structuredClone(current);
  for (const key of paths) config[key] = $(key).value.trim();
  for (const key of numbers) config[key] = Number($(key).value);
  for (const name of modules) {
    const key = `${name}_min_video_resolution`;
    config[key] = $(key).value.trim() === '' ? null : Number($(key).value);
  }
  for (const name of modules) for (const [key, value] of Object.entries(config.schedules[name])) {
    const raw = $(`${name}-${key}`).value;
    config.schedules[name][key] = typeof value === 'boolean' ? raw === 'true' : typeof value === 'number' ? Number(raw) : raw;
  }
  return config;
}
function changed() { return current && JSON.stringify(read()) !== saved; }
function update() {
  const global = Number($('min_video_resolution').value);
  const describe = value => value > 0 ? `${value}p` : 'no filtering';
  for (const name of modules) {
    const input = $(`${name}_min_video_resolution`);
    const inherited = input.value.trim() === '';
    input.placeholder = `Use global (${describe(global)})`;
    $(`${name}_min_video_resolution-preset`).options[0].textContent = `Use global (${describe(global)})`;
    $(`${name}-resolution-hint`).textContent = inherited
      ? `Using global: ${describe(global)}.`
      : `Override: ${describe(Number(input.value))}. Select “Use global” to inherit.`;
  }
  const dirty = changed();
  $('save-settings').disabled = saving || !dirty;
  $('reload-settings').disabled = saving || !dirty;
  $('save-note').classList.toggle('is-dirty', Boolean(dirty));
  $('save-note').textContent = saving ? 'Saving changes…' : dirty ? 'Unsaved changes' : current ? 'All changes saved' : 'Loading settings…';
}
function render(config) {
  current = config;
  saved = JSON.stringify(config);
  for (const key of [...paths, ...numbers]) $(key).value = config[key];
  for (const name of modules) $(`${name}_min_video_resolution`).value = config[`${name}_min_video_resolution`] ?? '';
  for (const name of modules) for (const [key, value] of Object.entries(config.schedules[name])) $(`${name}-${key}`).value = String(value);
  syncPresets();
  visibility();
  update();
}
$('common-settings').addEventListener('input', () => { $('settings-result').hidden = true; queueUpdate(); });
$('common-settings').addEventListener('change', () => { visibility(); queueUpdate(); });
$('reload-settings').addEventListener('click', () => { render(current); $('settings-result').hidden = true; });
$('common-settings').addEventListener('submit', async event => {
  event.preventDefault();
  if (saving || !changed()) return;
  const config = read();
  const restart = config.host !== current.host || config.port !== current.port;
  saving = true;
  $('common-fields').disabled = true;
  $('settings-result').hidden = true;
  update();
  try {
    render(await api('/api/config', {method:'PUT', body:JSON.stringify(config)}));
    $('settings-result').textContent = restart ? 'Settings saved. Restart the application to apply host or port changes.' : 'Settings saved.';
    $('settings-result').className = 'banner';
  } catch (error) {
    $('settings-result').textContent = error.message;
    $('settings-result').className = 'banner err';
  } finally {
    saving = false;
    $('common-fields').disabled = false;
    $('settings-result').hidden = false;
    visibility();
    update();
  }
});
window.addEventListener('beforeunload', event => { if (changed()) event.preventDefault(); });
api('/api/config').then(config => {
  render(config);
  openSection();
  $('common-fields').disabled = false;
}).catch(error => {
  $('settings-result').textContent = error.message;
  $('settings-result').className = 'banner err';
  $('settings-result').hidden = false;
  $('save-note').textContent = 'Could not load settings. Reload to try again.';
});
