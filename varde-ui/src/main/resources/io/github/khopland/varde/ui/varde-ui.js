'use strict';

const PAGE_SIZE = 25;
const MAX_ROWS = 500;

let selectedTopic = null;
// Queued tasks are paged by task id; a refresh reloads as many rows as are currently shown.
let queueRows = [];
let queueHasMore = false;
// Outcomes are keyset-paged newest first by (completedAt, taskId) inside the chosen window.
let outRows = [];
let outHasMore = false;
let topicReqSeq = 0;
let refreshInFlight = false;

function getToken() {
  return sessionStorage.getItem('varde_bearer_token') || '';
}

function setError(msg) {
  const banner = document.getElementById('errorBanner');
  if (!msg) {
    banner.style.display = 'none';
    banner.textContent = '';
  } else {
    banner.style.display = 'block';
    banner.textContent = msg;
  }
}

async function apiFetch(url, options) {
  const opts = options ? Object.assign({}, options) : {};
  const headers = Object.assign({}, opts.headers || {});
  const token = getToken();
  if (token) {
    headers['Authorization'] = 'Bearer ' + token;
  }
  if (opts.method && opts.method.toUpperCase() !== 'GET') {
    headers['X-Varde-Csrf'] = '1';
  }
  opts.headers = headers;
  const resp = await fetch(url, opts);
  if (!resp.ok) {
    let detail = resp.status + ' ' + resp.statusText;
    try {
      const body = await resp.json();
      if (body && body.error) detail += ' (' + body.error + ')';
    } catch (_) {
      // ignore non-JSON body
    }
    throw new Error(detail);
  }
  return resp.json();
}

function tdText(text, className) {
  const td = document.createElement('td');
  if (className) td.className = className;
  td.textContent = text;
  return td;
}

function emptyRow(colspan, message) {
  const tr = document.createElement('tr');
  const td = document.createElement('td');
  td.colSpan = colspan;
  td.className = 'muted';
  td.textContent = message;
  tr.appendChild(td);
  return tr;
}

function actionButton(label, onClick, variant) {
  const btn = document.createElement('button');
  btn.type = 'button';
  btn.textContent = label;
  if (variant) btn.className = variant;
  btn.addEventListener('click', (event) => {
    event.stopPropagation();
    onClick();
  });
  return btn;
}

function actionsCell(buttons) {
  const td = document.createElement('td');
  td.className = 'actions';
  for (const b of buttons) td.appendChild(b);
  return td;
}

async function postAction(url, label) {
  try {
    await apiFetch(url, { method: 'POST' });
    await refresh();
  } catch (err) {
    setError(label + ' failed: ' + err.message);
  }
}

async function deleteTopic(name) {
  if (!confirm('Delete topic "' + name + '" with its dead letters and outcomes? This cannot be undone.')) {
    return;
  }
  try {
    await apiFetch('/api/topics/' + encodeURIComponent(name) + '/delete', { method: 'POST' });
  } catch (err) {
    setError('Delete topic failed: ' + err.message);
    return;
  }
  if (selectedTopic === name) {
    selectedTopic = null;
    queueRows = [];
    outRows = [];
    document.getElementById('detailCard').style.display = 'none';
  }
  await refresh();
}

async function refresh(fromTimer) {
  if (fromTimer && refreshInFlight) {
    return;
  }
  refreshInFlight = true;
  try {
    const h = await apiFetch('/api/health');
    const pill = document.getElementById('healthPill');
    pill.textContent = h.status + ' (node ' + h.nodeId + ')';
    pill.className = 'pill ' + h.status;

    const [topics, families, nodes] = await Promise.all([
      apiFetch('/api/topics'),
      apiFetch('/api/families'),
      apiFetch('/api/nodes')
    ]);
    renderTopics(topics);
    renderFamilies(families);
    renderNodes(nodes);

    setError('');
    if (selectedTopic) {
      await loadTopic(selectedTopic, false);
    }
  } catch (err) {
    setError('API request failed: ' + err.message);
  } finally {
    refreshInFlight = false;
  }
}

function renderTopics(topics) {
  const tb = document.getElementById('topicsBody');
  tb.replaceChildren();
  if (!topics.length) {
    tb.appendChild(emptyRow(7, 'No topics yet'));
    return;
  }
  for (const t of topics) {
    const tr = document.createElement('tr');
    tr.className = 'clickable' + (t.name === selectedTopic ? ' selected' : '');
    tr.dataset.topic = t.name;
    tr.addEventListener('click', () => {
      if (selectedTopic !== tr.dataset.topic) {
        selectedTopic = tr.dataset.topic;
        queueRows = [];
        outRows = [];
      }
      refresh();
    });
    tr.appendChild(tdText(t.name, 'mono'));
    tr.appendChild(tdText(t.ordering));
    tr.appendChild(tdText(String(t.ready)));
    tr.appendChild(tdText(String(t.active)));
    tr.appendChild(tdText(String(t.scheduled)));
    tr.appendChild(tdText(String(t.deadLetter), t.deadLetter > 0 ? 'bad' : ''));
    const enc = encodeURIComponent(t.name);
    const claiming = actionsCell([
      t.paused
        ? actionButton('Resume', () => postAction('/api/topics/' + enc + '/resume', 'Resume'))
        : actionButton('Pause', () => postAction('/api/topics/' + enc + '/pause', 'Pause'), 'secondary')
    ]);
    if (t.ready === 0 && t.active === 0 && t.scheduled === 0) {
      claiming.appendChild(actionButton('Delete', () => deleteTopic(t.name), 'secondary'));
    }
    if (t.paused) {
      const label = document.createElement('span');
      label.className = 'warn';
      label.textContent = 'Paused ';
      claiming.prepend(label);
    }
    tr.appendChild(claiming);
    tb.appendChild(tr);
  }
}

function renderFamilies(families) {
  const card = document.getElementById('familiesCard');
  const tb = document.getElementById('familiesBody');
  tb.replaceChildren();
  if (!families.length) {
    card.style.display = 'none';
    return;
  }
  card.style.display = 'block';
  for (const f of families) {
    const tr = document.createElement('tr');
    tr.appendChild(tdText(f.name, 'mono'));
    tr.appendChild(tdText(f.activeKeys.length ? f.activeKeys.join(', ') : 'none', 'mono'));
    const keysTd = document.createElement('td');
    keysTd.className = 'actions';
    const encFamily = encodeURIComponent(f.name);
    for (const k of f.keys) {
      const encKey = encodeURIComponent(k.key);
      const btn = k.active
        ? actionButton(k.key + ' ×', () => postAction('/api/families/' + encFamily + '/keys/' + encKey + '/deactivate', 'Deactivate'), 'secondary')
        : actionButton('Activate ' + k.key, () => postAction('/api/families/' + encFamily + '/keys/' + encKey + '/activate', 'Activate'));
      keysTd.appendChild(btn);
    }
    tr.appendChild(keysTd);
    tb.appendChild(tr);
  }
}

function renderNodes(nodes) {
  const tb = document.getElementById('nodesBody');
  tb.replaceChildren();
  if (!nodes.length) {
    tb.appendChild(emptyRow(5, 'No nodes registered'));
    return;
  }
  for (const n of nodes) {
    const tr = document.createElement('tr');
    tr.appendChild(tdText(String(n.id), 'mono'));
    tr.appendChild(tdText(n.name, 'mono'));
    const status = n.alive ? 'alive' : (n.stoppedAt ? 'stopped' : 'lease expired');
    tr.appendChild(tdText(status, n.alive ? 'ok' : 'muted'));
    tr.appendChild(tdText(n.startedAt, 'mono'));
    tr.appendChild(tdText(n.heartbeatAt, 'mono'));
    tb.appendChild(tr);
  }
}

function queueUrl(name, after, limit) {
  const state = document.getElementById('queueStateSelect').value;
  let url = '/api/topics/' + encodeURIComponent(name) + '/tasks?after=' + after + '&limit=' + limit;
  if (state) url += '&state=' + state;
  return url;
}

async function loadTopic(name, appendPage) {
  const seq = ++topicReqSeq;
  const stateFilter = document.getElementById('queueStateSelect').value;
  document.getElementById('detailCard').style.display = 'block';
  document.getElementById('detailTitle').textContent = 'Topic: ' + name;
  const enc = encodeURIComponent(name);

  let requested;
  let queueRequest;
  if (appendPage) {
    const after = queueRows.length ? queueRows[queueRows.length - 1].taskId : 0;
    requested = PAGE_SIZE;
    queueRequest = apiFetch(queueUrl(name, after, PAGE_SIZE));
  } else {
    requested = Math.min(MAX_ROWS, Math.max(PAGE_SIZE, queueRows.length));
    queueRequest = apiFetch(queueUrl(name, 0, requested));
  }
  const outRequested = Math.min(MAX_ROWS, Math.max(PAGE_SIZE, outRows.length));
  const filter = outcomeFilter();
  const [page, dls, outs, counts] = await Promise.all([
    queueRequest,
    apiFetch('/api/topics/' + enc + '/dead-letters?limit=25'),
    apiFetch(outcomesUrl(name, filter, null, outRequested)),
    filter.from ? apiFetch('/api/topics/' + enc + '/outcome-counts?' + windowQuery(filter)) : Promise.resolve(null)
  ]);
  // Discard stale responses if the user switched topics, changed the filter, or started a newer load
  if (seq !== topicReqSeq || name !== selectedTopic || stateFilter !== document.getElementById('queueStateSelect').value) {
    return;
  }
  outRows = outs;
  outHasMore = outs.length === outRequested && outRows.length < MAX_ROWS;
  renderOutcomeCounts(counts);
  if (appendPage) {
    queueRows = queueRows.concat(page);
    queueHasMore = page.length === PAGE_SIZE && queueRows.length < MAX_ROWS;
  } else {
    queueRows = page;
    queueHasMore = page.length === requested && queueRows.length < MAX_ROWS;
  }
  renderQueue();
  renderDeadLetters(dls);
  renderOutcomes();
}

// datetime-local values are local time; the API takes ISO-8601 instants.
function localInputToIso(id) {
  const v = document.getElementById(id).value;
  return v ? new Date(v).toISOString() : '';
}

function outcomeFilter() {
  return {
    from: localInputToIso('outFromInput'),
    to: localInputToIso('outToInput'),
    outcome: document.getElementById('outOutcomeSelect').value
  };
}

function windowQuery(filter) {
  const parts = [];
  if (filter.from) parts.push('from=' + encodeURIComponent(filter.from));
  if (filter.to) parts.push('to=' + encodeURIComponent(filter.to));
  return parts.join('&');
}

function outcomesUrl(name, filter, before, limit) {
  let url = '/api/topics/' + encodeURIComponent(name) + '/outcomes?limit=' + limit;
  const win = windowQuery(filter);
  if (win) url += '&' + win;
  if (filter.outcome) url += '&outcome=' + filter.outcome;
  if (before) url += '&beforeAt=' + encodeURIComponent(before.completedAt) + '&beforeId=' + before.taskId;
  return url;
}

async function loadOlderOutcomes() {
  if (!selectedTopic || !outRows.length) return;
  const name = selectedTopic;
  const seq = topicReqSeq;
  const page = await apiFetch(outcomesUrl(name, outcomeFilter(), outRows[outRows.length - 1], PAGE_SIZE));
  if (seq !== topicReqSeq || name !== selectedTopic) return;
  outRows = outRows.concat(page);
  outHasMore = page.length === PAGE_SIZE && outRows.length < MAX_ROWS;
  renderOutcomes();
}

function renderOutcomeCounts(counts) {
  const el = document.getElementById('outCounts');
  if (!counts) {
    el.style.display = 'none';
    el.textContent = '';
    return;
  }
  const parts = ['Total ' + counts.total];
  for (const k of ['SUCCEEDED', 'FILTERED', 'CANCELLED', 'EXPIRED', 'DISCARDED']) {
    if (counts[k]) parts.push(k.toLowerCase() + ' ' + counts[k]);
  }
  el.textContent = parts.join(' · ');
  el.style.display = 'block';
}

function renderQueue() {
  const body = document.getElementById('queueBody');
  body.replaceChildren();
  if (!queueRows.length) {
    body.appendChild(emptyRow(9, 'None'));
  }
  for (const t of queueRows) {
    const tr = document.createElement('tr');
    tr.appendChild(tdText(String(t.taskId), 'mono'));
    tr.appendChild(tdText(t.identifier, 'mono'));
    tr.appendChild(tdText(t.cancelRequested ? t.state + ' (cancelling)' : t.state));
    tr.appendChild(tdText(String(t.priority)));
    tr.appendChild(tdText(String(t.failures), t.failures > 0 ? 'bad' : ''));
    tr.appendChild(tdText(t.runAt, 'mono'));
    tr.appendChild(tdText(t.node || '', 'mono'));
    tr.appendChild(tdText(t.progress === null ? '' : t.progress + '%'));
    const buttons = [];
    if (t.state === 'SCHEDULED') {
      buttons.push(actionButton('Run now', () => postAction('/api/tasks/' + t.taskId + '/run-now', 'Run now')));
    }
    if (!t.cancelRequested) {
      buttons.push(actionButton('Cancel', () => {
        if (confirm('Cancel task ' + t.taskId + '?')) {
          postAction('/api/tasks/' + t.taskId + '/cancel', 'Cancel');
        }
      }, 'secondary'));
    }
    tr.appendChild(actionsCell(buttons));
    body.appendChild(tr);
  }
  document.getElementById('queueMoreBtn').style.display = queueHasMore ? 'inline-block' : 'none';
}

function renderDeadLetters(dls) {
  const dlBody = document.getElementById('dlBody');
  dlBody.replaceChildren();
  if (!dls.length) {
    dlBody.appendChild(emptyRow(5, 'None'));
    return;
  }
  for (const d of dls) {
    const tr = document.createElement('tr');
    tr.appendChild(tdText(String(d.taskId), 'mono'));
    tr.appendChild(tdText(d.identifier, 'mono'));
    tr.appendChild(tdText(String(d.failures)));
    tr.appendChild(tdText(d.lastError || '', 'mono'));
    tr.appendChild(actionsCell([
      actionButton('History', () => toggleAttempts(tr, d.taskId), 'secondary'),
      actionButton('Revive', () => postAction('/api/dead-letters/' + d.taskId + '/revive', 'Revive')),
      actionButton('Discard', () => {
        if (confirm('Discard dead letter ' + d.taskId + '? Its payload copy is deleted.')) {
          postAction('/api/dead-letters/' + d.taskId + '/discard', 'Discard');
        }
      }, 'danger')
    ]));
    dlBody.appendChild(tr);
  }
}

async function toggleAttempts(row, taskId) {
  const next = row.nextElementSibling;
  if (next && next.dataset.attemptsFor === String(taskId)) {
    next.remove();
    return;
  }
  let attempts;
  try {
    attempts = await apiFetch('/api/tasks/' + taskId + '/attempts');
  } catch (e) {
    setError('History failed: ' + e.message);
    return;
  }
  const tr = document.createElement('tr');
  tr.dataset.attemptsFor = String(taskId);
  const td = document.createElement('td');
  td.colSpan = row.children.length;
  if (!attempts.length) {
    td.textContent = 'No attempt history recorded';
  } else {
    const list = document.createElement('ol');
    list.reversed = true;
    for (const a of attempts) {
      const li = document.createElement('li');
      li.className = 'mono';
      li.textContent = '#' + a.attempt + ' ' + a.failedAt + ' ' + a.kind.toLowerCase()
        + (a.node ? ' on ' + a.node : '') + ': ' + (a.error || '');
      list.appendChild(li);
    }
    td.appendChild(list);
  }
  tr.appendChild(td);
  row.after(tr);
}

function renderOutcomes() {
  const outBody = document.getElementById('outBody');
  outBody.replaceChildren();
  document.getElementById('outMoreBtn').style.display = outHasMore ? 'inline-block' : 'none';
  if (!outRows.length) {
    outBody.appendChild(emptyRow(6, 'None'));
    return;
  }
  for (const o of outRows) {
    const tr = document.createElement('tr');
    tr.appendChild(tdText(String(o.taskId), 'mono'));
    tr.appendChild(tdText(o.identifier, 'mono'));
    tr.appendChild(tdText(o.outcome));
    tr.appendChild(tdText(o.completedAt, 'mono'));
    tr.appendChild(tdText(o.lastError || '', 'mono'));
    tr.appendChild(actionsCell([
      actionButton('Replay', () => postAction(
        '/api/outcomes/' + o.taskId + '/replay?completedAt=' + encodeURIComponent(o.completedAt), 'Replay'))
    ]));
    outBody.appendChild(tr);
  }
}

async function search(identifier) {
  const body = document.getElementById('searchBody');
  try {
    const rows = await apiFetch('/api/tasks/search?limit=50&identifier=' + encodeURIComponent(identifier));
    body.replaceChildren();
    if (!rows.length) {
      body.appendChild(emptyRow(7, 'No tasks with identifier ' + identifier));
      return;
    }
    for (const t of rows) {
      const tr = document.createElement('tr');
      tr.appendChild(tdText(String(t.taskId), 'mono'));
      tr.appendChild(tdText(t.topic, 'mono'));
      tr.appendChild(tdText(t.identifier, 'mono'));
      tr.appendChild(tdText(t.state, t.state === 'dead_letter' ? 'bad' : ''));
      tr.appendChild(tdText(String(t.claims)));
      tr.appendChild(tdText(String(t.failures)));
      tr.appendChild(tdText(t.createdAt, 'mono'));
      body.appendChild(tr);
    }
  } catch (err) {
    setError('Search failed: ' + err.message);
  }
}

document.getElementById('tokenInput').value = getToken();
document.getElementById('saveTokenBtn').addEventListener('click', () => {
  const val = document.getElementById('tokenInput').value.trim();
  if (val) {
    sessionStorage.setItem('varde_bearer_token', val);
  } else {
    sessionStorage.removeItem('varde_bearer_token');
  }
  refresh();
});
document.getElementById('refreshBtn').addEventListener('click', () => refresh());
document.getElementById('queueStateSelect').addEventListener('change', () => {
  queueRows = [];
  if (selectedTopic) loadTopic(selectedTopic, false).catch(err => setError(err.message));
});
document.getElementById('queueMoreBtn').addEventListener('click', () => {
  if (selectedTopic) loadTopic(selectedTopic, true).catch(err => setError(err.message));
});
document.getElementById('outFilterForm').addEventListener('submit', (event) => {
  event.preventDefault();
  outRows = [];
  if (selectedTopic) loadTopic(selectedTopic, false).catch(err => setError(err.message));
});
document.getElementById('outClearBtn').addEventListener('click', () => {
  document.getElementById('outFromInput').value = '';
  document.getElementById('outToInput').value = '';
  document.getElementById('outOutcomeSelect').value = '';
  outRows = [];
  if (selectedTopic) loadTopic(selectedTopic, false).catch(err => setError(err.message));
});
document.getElementById('outMoreBtn').addEventListener('click', () => {
  loadOlderOutcomes().catch(err => setError(err.message));
});
// Bulk dead-letter actions: the server handles one bounded batch per request, so repeat until a batch is empty
async function bulkDeadLetters(action, label) {
  const topic = selectedTopic;
  if (!topic) return;
  const identifier = document.getElementById('dlBulkIdentifier').value.trim();
  const scope = identifier ? 'identifier ' + identifier + ' on ' + topic : 'every dead letter on ' + topic;
  const warning = action === 'discard' ? ' Their payload copies are deleted.' : '';
  if (!confirm(label + ' ' + scope + '?' + warning)) return;
  let url = '/api/topics/' + encodeURIComponent(topic) + '/dead-letters/' + action + '?limit=500';
  if (identifier) url += '&identifier=' + encodeURIComponent(identifier);
  const key = action === 'revive' ? 'revived' : 'discarded';
  try {
    for (let batch = 0; batch < 1000; batch++) {
      const res = await apiFetch(url, { method: 'POST' });
      if (!res[key]) break;
    }
    await refresh();
  } catch (err) {
    setError(label + ' failed: ' + err.message);
  }
}
document.getElementById('dlReviveAllBtn').addEventListener('click', () => bulkDeadLetters('revive', 'Revive'));
document.getElementById('dlDiscardAllBtn').addEventListener('click', () => bulkDeadLetters('discard', 'Discard'));
document.getElementById('searchForm').addEventListener('submit', (event) => {
  event.preventDefault();
  const identifier = document.getElementById('searchInput').value.trim();
  if (identifier) search(identifier);
});

refresh(false);
setInterval(() => {
  if (!document.hidden) refresh(true);
}, 5000);
document.addEventListener('visibilitychange', () => {
  if (!document.hidden) refresh(true);
});
