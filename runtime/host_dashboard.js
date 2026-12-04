'use strict';

const $ = (id) => document.getElementById(id);
const [token, destination] = location.hash.slice(1).split('/');
const list = $('cards');
const registration = $('registration');
const form = $('host-form');
const confirmation = $('confirm-delete');
const metricKeys = ['speedup', 'up_mbps', 'down_mbps'];
const attention = {
  verification_needed: '等待 SSH 授权验证。可交由 AI 继续处理。',
  authorization_failed: 'SSH 授权未完成。可交由 AI 检查连接和授权。',
  password_rejected: '服务器未接受密码登录。可交由 AI 检查登录方式。',
  key_required: '暂未确认公钥授权。可交由 AI 继续验证。',
  key_verification: '已尝试安装公钥，免密验证未通过。可交由 AI 继续检查。',
  host_key: '主机密钥未知或已变更。请核对服务器指纹，再由 AI 继续验证。',
  local_key_missing: '本机 SSH 密钥不完整。可交由 AI 检查密钥对。',
  metrics_needed: '公钥已验证。补齐速度比及上下行参数后可参与调度。',
  environment_needed: '公钥已验证。请由 AI 检查服务器运行环境。',
};
let records = [];
let observations = new Map();
let generation = 0;
let busy = false;

function element(tag, text, classes) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (classes) node.className = classes;
  return node;
}

function message(id, text) {
  $(id).textContent = text || '';
  $(id).hidden = !text;
}

async function api(path, body) {
  if (!token) throw new Error('请使用终端给出的完整面板地址。');
  const options = { headers: { 'X-Dashboard-Token': token } };
  if (body) {
    options.method = 'POST';
    options.headers['Content-Type'] = 'application/json';
    options.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(path, options);
  } catch {
    throw new Error('无法连接本机面板。请确认启动它的终端仍在运行。');
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || '操作未完成，请重试。');
  return data;
}

function addPair(parent, label, value) {
  parent.append(element('dt', label), element('dd', value));
}

function number(value, unit = '') {
  if (value === undefined || value === null) return '未配置';
  return `${new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 6 }).format(value)}${unit}`;
}

function connection(record) {
  if (!record.connection) return record.ssh;
  const { host, user, port } = record.connection;
  const address = host.includes(':') ? `[${host}]` : host;
  return `${user ? `${user}@` : ''}${address}${port ? `:${port}` : ''}`;
}

function renderCard(record, expanded) {
  const card = element('article', undefined, 'server');
  card.dataset.ssh = record.ssh;
  const heading = element('div', undefined, 'server-head');
  const title = element('div');
  const endpoint = connection(record);
  title.append(element('h3', endpoint));
  if (endpoint !== record.ssh) title.append(element('p', record.ssh, 'alias'));
  const probe = observations.get(record.ssh);
  const paused = record.enabled === false;
  const pending = record.authorization === 'pending';
  const labels = element('div', undefined, 'labels');
  const badge = (text, kind) => labels.append(element('span', text, `badge ${kind || ''}`));
  if (paused) badge('已停用');
  else if (probe?.reachable) badge('SSH 可达', 'good');
  else if (probe && !pending) badge('SSH 不可达', 'bad');
  else if (!pending) badge('尚未检查');
  if (pending) badge('待验证', 'warn');
  else if (!paused && !record.scheduled) badge('待完善', 'warn');
  heading.append(title, labels);
  card.append(heading);

  const rates = element('dl', undefined, 'rates');
  for (const [direction, label] of [['up', '上传 · 本机 → 服务器'], ['down', '下载 · 服务器 → 本机']]) {
    const column = element('div');
    addPair(column, label, number(record[`${direction}_mbps`], ' Mbps'));
    rates.append(column);
  }
  card.append(rates);
  if (probe?.reachable) {
    const hw = probe.hardware || {};
    const spec = [[probe.os, probe.arch].filter(Boolean).join(' '),
      hw.visible_cpus && `${hw.visible_cpus} 核 CPU`,
      hw.memory_bytes && number(hw.memory_bytes / 2 ** 30, ' GiB 内存'),
      hw.gpus?.map((gpu) => gpu.name).filter(Boolean).join('、'),
    ].filter(Boolean);
    if (spec.length) card.append(element('p', spec.join(' · '), 'hardware'));
  }
  if (attention[record.attention]) card.append(element('p', attention[record.attention], 'attention'));

  const details = element('details', undefined, 'config');
  details.open = expanded;
  details.append(element('summary', '配置与运行环境'));
  const specs = element('dl');
  addPair(specs, '参与调度', record.scheduled ? '是' : '否');
  addPair(specs, 'SSH 别名', record.ssh);
  if (record.connection) {
    addPair(specs, 'SSH 用户', record.connection.user || 'SSH 配置默认');
    addPair(specs, 'SSH 端口', record.connection.port ?? 'SSH 配置默认');
  }
  addPair(specs, '速度比', number(record.speedup, ' ×'));
  addPair(specs, '执行槽上限', record.slots ?? '自动');
  addPair(specs, '标签', record.tags?.join('、') || '无');
  addPair(specs, '每小时费用', number(record.price_per_hour));
  addPair(specs, '每 GB 上传费用', number(record.up_price_per_gb ?? 0));
  addPair(specs, '每 GB 下载费用', number(record.down_price_per_gb ?? 0));
  addPair(specs, '单次任务固定费用', number(record.fixed_cost ?? 0));
  addPair(specs, '启动开销', number(record.setup_seconds ?? 1, ' 秒'));
  addPair(specs, '传输开销', number(record.transfer_seconds ?? 1, ' 秒'));
  addPair(specs, '操作超时', number(record.operation_timeout ?? 300, ' 秒'));
  addPair(specs, '输入压缩', record.compress ? '开启' : '关闭');
  addPair(specs, '远端工作目录', record.work_root || '远端用户主目录');
  if (probe?.reachable) {
    addPair(specs, '运行环境', probe.ready ? '就绪' : '待检查');
    if (probe.missing?.length) addPair(specs, '缺失工具', probe.missing.join('、'));
    if (probe.work_root_writable !== undefined) addPair(specs, '工作目录可写', probe.work_root_writable ? '是' : '否');
  }
  details.append(specs);
  card.append(details);

  const actions = element('div', undefined, 'server-actions');
  const toggle = element('button', paused ? '启用' : '停用');
  toggle.disabled = busy;
  toggle.addEventListener('click', () => change(record.ssh, paused ? 'enable' : 'disable'));
  const remove = element('button', '删除', 'danger');
  remove.disabled = busy;
  remove.addEventListener('click', () => {
    confirmation.dataset.ssh = record.ssh;
    confirmation.returnValue = '';
    $('delete-copy').textContent = `将从本机移除 ${endpoint} 的记录，并将其移出后续调度。服务器上已有的公钥授权会保留。`;
    confirmation.showModal();
  });
  actions.append(toggle, remove);
  card.append(actions);
  return card;
}

function render() {
  const expanded = new Set(Array.from(list.querySelectorAll('details[open]'), (item) => item.closest('article').dataset.ssh));
  list.replaceChildren(...records.map((record) => renderCard(record, expanded.has(record.ssh))));
  $('empty').hidden = records.length !== 0;
  $('total').textContent = records.length;
  $('online').textContent = records.filter((record) => record.enabled !== false && observations.get(record.ssh)?.reachable).length;
  $('disabled').textContent = records.filter((record) => record.enabled === false).length;
  $('pending').textContent = records.filter((record) => record.authorization === 'pending').length;
}

async function refresh() {
  const current = ++generation;
  $('refresh').disabled = true;
  message('page-error', '');
  $('checked').textContent = '正在读取记录…';
  try {
    const data = await api('/api/hosts');
    if (current !== generation) return;
    records = data.hosts;
    render();
    $('checked').textContent = '正在检查 SSH 状态…';
    const state = await api('/api/status');
    if (current !== generation) return;
    observations = new Map(state.probes.map((probe) => [probe.host, probe]));
    render();
    $('checked').textContent = state.probes.length ? `最近检查 ${new Date(state.observed_at).toLocaleString('zh-CN')}` : '当前没有需要检查的服务器。';
  } catch (error) {
    if (current === generation) {
      message('page-error', error.message);
      $('checked').textContent = '检查未完成';
    }
  } finally {
    if (current === generation) $('refresh').disabled = false;
  }
}

async function change(ssh, action) {
  if (busy) return;
  busy = true;
  render();
  try {
    await api('/api/hosts/change', { ssh, action });
    observations.delete(ssh);
    busy = false;
    await refresh();
  } catch (error) {
    message('page-error', error.message);
  } finally {
    busy = false;
    render();
  }
}

function showForm() {
  form.reset();
  message('form-error', '');
  registration.showModal();
  form.elements.command.focus();
}

for (const id of ['new-host', 'empty-add']) $(id).addEventListener('click', showForm);
for (const id of ['close-form', 'cancel-form']) $(id).addEventListener('click', () => registration.close());
$('refresh').addEventListener('click', refresh);
confirmation.addEventListener('close', () => {
  if (confirmation.returnValue === 'delete') change(confirmation.dataset.ssh, 'delete');
});
registration.addEventListener('cancel', (event) => {
  if ($('submit-form').disabled) event.preventDefault();
});
registration.addEventListener('close', () => { form.elements.password.value = ''; });
form.addEventListener('submit', async (event) => {
  event.preventDefault();
  const metrics = Object.fromEntries(metricKeys.filter((key) => form.elements[key].value !== '')
    .map((key) => [key, form.elements[key].valueAsNumber]));
  if (Object.keys(metrics).length !== 0 && Object.keys(metrics).length !== metricKeys.length) {
    message('form-error', '请同时填写速度比、上传速率和下载速率。');
    return;
  }
  const request = { command: form.elements.command.value.trim(), password: form.elements.password.value,
    trust_new_host: form.elements.trust.checked, metrics };
  form.elements.password.value = '';
  message('form-error', '');
  const buttons = ['submit-form', 'cancel-form', 'close-form'].map($);
  buttons.forEach((button) => { button.disabled = true; });
  $('submit-form').textContent = '正在验证 SSH…';
  try {
    await api('/api/hosts', request);
    registration.close();
    await refresh();
  } catch (error) {
    message('form-error', error.message);
  } finally {
    request.password = '';
    buttons.forEach((button) => { button.disabled = false; });
    $('submit-form').textContent = '登记并验证';
  }
});

refresh();
if (token && destination === 'register') showForm();
