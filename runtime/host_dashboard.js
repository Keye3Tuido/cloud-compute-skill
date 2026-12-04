'use strict';

const $ = (id) => document.getElementById(id);
const [token, destination] = location.hash.slice(1).split('/');
const registration = $('registration');
const confirmation = $('confirm-delete');
const form = $('host-form');
const refreshPeriodMs = 30_000;
let records = [];
let selected;
let observations = new Map();
let measuring;
let selectionRefresh;
let reloadAfterRefresh = false;
let changing = false;

function element(tag, text, classes) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (classes) node.className = classes;
  return node;
}

async function api(path, body) {
  if (!token) throw new Error('请使用终端给出的完整面板地址。');
  let response;
  try {
    const options = { headers: { 'X-Dashboard-Token': token } };
    if (body) {
      options.headers['Content-Type'] = 'application/json';
      options.method = 'POST';
      options.body = JSON.stringify(body);
    }
    response = await fetch(path, options);
  } catch {
    throw new Error('无法连接本机探测面板。');
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || '读取失败，请刷新。');
  return data;
}

function connection(record) {
  if (!record.connection) return record.ssh;
  const { host, user, port } = record.connection;
  const address = host.includes(':') ? `[${host}]` : host;
  return `${user ? `${user}@` : ''}${address}${port ? `:${port}` : ''}`;
}

function hostName(record) {
  return observations.get(record.ssh)?.hostname || connection(record);
}

function connectionStatus(record) {
  if (record.enabled === false) return ['已停用', ''];
  if (record.authorization === 'pending') return ['待验证', 'warn'];
  const probe = observations.get(record.ssh);
  if (!probe) return ['尚未检查', ''];
  return probe.reachable ? ['SSH 可达', 'good'] : ['SSH 不可达', 'bad'];
}

function badge(record) {
  const [text, kind] = connectionStatus(record);
  return element('span', text, `badge ${kind}`);
}

function section(title, pairs) {
  const block = element('section', undefined, 'config');
  block.append(element('h4', title));
  const details = element('dl');
  for (const [label, value] of pairs) details.append(element('dt', label), element('dd', value));
  block.append(details);
  return block;
}

function number(value, unit = '') {
  if (value == null || !Number.isFinite(value)) return '未测出';
  return `${new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 2 }).format(value)}${unit}`;
}

function managementActions(record) {
  const actions = element('div', undefined, 'actions server-actions');
  const paused = record.enabled === false;
  const toggle = element('button', paused ? '启用' : '停用');
  toggle.type = 'button';
  toggle.disabled = changing;
  toggle.addEventListener('click', () => changeHost(record.ssh, paused ? 'enable' : 'disable'));
  const remove = element('button', '删除', 'danger');
  remove.type = 'button';
  remove.disabled = changing || record.attention === 'verification_needed';
  remove.addEventListener('click', () => {
    confirmation.dataset.ssh = record.ssh;
    confirmation.returnValue = '';
    $('delete-copy').textContent = `确定从本机移除「${hostName(record)}」的记录？`;
    confirmation.showModal();
  });
  actions.append(toggle, remove);
  return actions;
}

function renderDetail(record) {
  const probe = observations.get(record.ssh);
  const hardware = probe?.hardware;
  const card = element('article', undefined, 'server');
  const heading = element('div', undefined, 'server-head');
  const title = element('div');
  const name = hostName(record);
  title.append(element('h3', name));
  if (name !== connection(record)) title.append(element('p', connection(record), 'alias'));
  heading.append(title, badge(record));
  card.append(heading);
  if (record.authorization === 'pending') {
    const reason = {
      verification_needed: '正在验证 SSH 连接…',
      host_key: '主机密钥验证失败，请核对服务器指纹。',
      password_rejected: '服务器未接受 SSH 密码。',
    }[record.attention] || '尚未完成免密授权。';
    card.append(element('p', reason, 'registration-status'));
    if (record.attention !== 'verification_needed') {
      const retry = element('button', '重新验证', 'registration-status');
      retry.type = 'button';
      retry.addEventListener('click', () => showRegistration(record));
      card.append(retry);
    }
    card.append(managementActions(record));
    return card;
  }

  const rates = element('dl', undefined, 'rates');
  const network = probe?.network;
  for (const [direction, label] of [['up', '上传 · 本机 → 服务器'], ['down', '下载 · 服务器 → 本机']]) {
    const metric = element('div');
    const value = network?.[`${direction}_mbps`];
    const state = record.enabled === false ? '已停用' : measuring === record.ssh ? '正在测速…' : '暂无测速结果';
    metric.append(element('dt', label), element('dd', value == null ? state : number(value, ' Mbps')));
    if (value != null) {
      const date = new Date(network.observed_at).toLocaleTimeString('zh-CN');
      metric.append(element('small', measuring === record.ssh ? `正在刷新 · 上次 ${date}` : `实测于 ${date}`));
    }
    rates.append(metric);
  }
  card.append(rates);

  const gpuDetails = (hardware?.gpus ?? []).map((gpu, index) => {
    const details = [gpu.name];
    if (gpu.vram_mib != null) details.push(number(gpu.vram_mib / 1024, ' GiB 显存'));
    details.push(`利用率 ${number(gpu.utilization_percent, '%')}`);
    return [`GPU ${index + 1}`, details.filter(Boolean).join(' · ')];
  });
  if (!gpuDetails.length) gpuDetails.push(['GPU', hardware ? '未检出 GPU' : '未测出']);
  const cuda = hardware?.cuda_devices;
  card.append(section('CPU', [
    ['型号', hardware?.cpu || '未测出'],
    ['可见逻辑核心', number(hardware?.visible_cpus)],
    ['CPU 配额', hardware ? (hardware.cpu_quota == null ? '未检测到配额' : number(hardware.cpu_quota, ' 核')) : '未测出'],
    ['当前利用率', number(hardware?.cpu_utilization_percent, '%')],
  ]));
  card.append(section('GPU 与 CUDA', [
    ...gpuDetails,
    ['CUDA', cuda == null ? '未测出' : cuda > 0 ? `可用 · ${number(cuda)} 个 CUDA 设备` : '不可用'],
  ]));
  card.append(section('运行环境', [
    ['SSH 别名', record.ssh],
    ['操作系统', [probe?.os, probe?.arch].filter(Boolean).join(' · ') || '未测出'],
    ['内存', number((hardware?.memory_limit_bytes ?? hardware?.memory_bytes) / 2 ** 30, ' GiB')],
    ...(probe?.missing?.length ? [['任务运行环境缺少', probe.missing.join('、')]] : []),
  ]));
  card.append(managementActions(record));
  return card;
}

function render() {
  $('empty').hidden = records.length !== 0;
  $('servers').hidden = records.length === 0;
  const list = $('server-list');
  const focused = list.contains(document.activeElement) ? document.activeElement.dataset.ssh : null;
  list.replaceChildren();
  for (const record of records) {
    const row = element('button', undefined, 'server-row');
    row.type = 'button';
    row.dataset.ssh = record.ssh;
    row.setAttribute('aria-current', record.ssh === selected ? 'true' : 'false');
    row.append(element('span', hostName(record), 'endpoint'), badge(record));
    row.addEventListener('click', () => {
      if (selected === record.ssh) return;
      selected = record.ssh;
      render();
      clearTimeout(selectionRefresh);
      selectionRefresh = setTimeout(refreshWhileVisible, 180);
    });
    const item = element('li');
    item.append(row);
    list.append(item);
    if (focused === record.ssh) row.focus();
  }
  const active = records.find((record) => record.ssh === selected);
  $('server-detail').replaceChildren(...(active ? [renderDetail(active)] : []));
}

async function refresh() {
  if ($('refresh').disabled) return;
  $('refresh').disabled = true;
  $('page-error').hidden = true;
  let checkedSelection;
  try {
    ({ hosts: records } = await api('/api/hosts'));
    if (!records.some((record) => record.ssh === selected)) {
      selected = records.find((record) => record.enabled)?.ssh ?? records[0]?.ssh;
    }
    checkedSelection = selected;
    measuring = records.find((record) => record.ssh === selected && record.enabled && record.authorization !== 'pending')?.ssh;
    $('checked').textContent = '正在检查服务器…';
    render();
    const query = measuring ? `?measure=${encodeURIComponent(measuring)}` : '';
    const state = await api(`/api/status${query}`);
    observations = new Map(state.probes.map((probe) => {
      const previous = observations.get(probe.host);
      return [probe.host, { hostname: previous?.hostname, network: previous?.network, ...probe }];
    }));
    $('checked').textContent = state.probes.length ? `最近检查 ${new Date(state.observed_at).toLocaleString('zh-CN')}` : '当前没有需要检查的服务器。';
  } catch (error) {
    $('page-error').textContent = error.message;
    $('page-error').hidden = false;
    $('checked').textContent = '检查未完成';
  } finally {
    measuring = undefined;
    $('refresh').disabled = false;
    render();
  }
  if (reloadAfterRefresh || (checkedSelection && selected !== checkedSelection)) {
    reloadAfterRefresh = false;
    refresh();
  }
}

function refreshWhileVisible() {
  if (!document.hidden && !registration.open && !confirmation.open && !changing) refresh();
}

async function changeHost(ssh, action) {
  if (changing) return;
  changing = true;
  $('page-error').hidden = true;
  render();
  try {
    await api('/api/hosts/change', { ssh, action });
    observations.delete(ssh);
    if (action === 'delete') {
      records = records.filter((record) => record.ssh !== ssh);
      if (selected === ssh) selected = records.find((record) => record.enabled)?.ssh ?? records[0]?.ssh;
    } else {
      records = records.map((record) => record.ssh === ssh ? { ...record, enabled: action === 'enable' } : record);
    }
    if ($('refresh').disabled) reloadAfterRefresh = true;
    else refresh();
  } catch (error) {
    $('page-error').textContent = error.message;
    $('page-error').hidden = false;
  } finally {
    changing = false;
    render();
  }
}

confirmation.addEventListener('close', () => {
  if (confirmation.returnValue === 'delete') changeHost(confirmation.dataset.ssh, 'delete');
});

function showRegistration(record) {
  form.reset();
  $('form-error').hidden = true;
  $('registration-title').textContent = record ? '重新验证服务器' : '登记服务器';
  if (record) {
    const { host, user, port } = record.connection ?? { host: record.ssh };
    const address = host.includes(':') ? `[${host}]` : host;
    form.elements.command.value = `ssh ${port ? `-p ${port} ` : ''}${user ? `${user}@` : ''}${address}`;
  }
  registration.showModal();
  (record ? form.elements.password : form.elements.command).focus();
}

$('register').addEventListener('click', () => showRegistration());
$('cancel-registration').addEventListener('click', () => registration.close());
registration.addEventListener('cancel', (event) => {
  if ($('submit-registration').disabled) event.preventDefault();
});
registration.addEventListener('close', () => { form.elements.password.value = ''; });
form.addEventListener('submit', async (event) => {
  event.preventDefault();
  const submit = $('submit-registration');
  if (submit.disabled) return;
  const cancel = $('cancel-registration');
  const password = form.elements.password;
  const body = { command: form.elements.command.value.trim(), password: password.value };
  password.value = '';
  submit.disabled = cancel.disabled = true;
  submit.textContent = '正在验证…';
  $('form-error').hidden = true;
  try {
    const result = await api('/api/hosts', body);
    selected = result.ssh;
    observations.delete(selected);
    registration.close();
    if ($('refresh').disabled) reloadAfterRefresh = true;
    else refresh();
  } catch (error) {
    $('form-error').textContent = error.message;
    $('form-error').hidden = false;
  } finally {
    body.password = '';
    submit.disabled = cancel.disabled = false;
    submit.textContent = '登记并验证';
  }
});

$('refresh').addEventListener('click', refresh);
document.addEventListener('visibilitychange', refreshWhileVisible);
setInterval(refreshWhileVisible, refreshPeriodMs);
refresh();
if (token && destination === 'register') showRegistration();
