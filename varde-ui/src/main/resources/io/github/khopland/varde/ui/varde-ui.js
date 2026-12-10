'use strict';

let selectedTopic = null;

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

async function refresh() {
  try {
    const h = await apiFetch('/api/health');
    const pill = document.getElementById('healthPill');
    pill.textContent = h.status + ' (node ' + h.nodeId + ')';
    pill.className = 'pill ' + h.status;

    const topics = await apiFetch('/api/topics');
    const tb = document.getElementById('topicsBody');
    tb.replaceChildren();
    if (!topics.length) {
      tb.appendChild(emptyRow(6, 'No topics yet'));
    } else {
      for (const t of topics) {
        const tr = document.createElement('tr');
        tr.className = 'clickable';
        tr.dataset.topic = t.name;
        tr.addEventListener('click', () => {
          selectedTopic = tr.dataset.topic;
          loadTopic(selectedTopic).catch(err => setError(err.message));
        });
        tr.appendChild(tdText(t.name, 'mono'));
        tr.appendChild(tdText(t.ordering));
        tr.appendChild(tdText(String(t.ready)));
        tr.appendChild(tdText(String(t.active)));
        tr.appendChild(tdText(String(t.scheduled)));
        tr.appendChild(tdText(String(t.deadLetter), t.deadLetter > 0 ? 'bad' : ''));
        tb.appendChild(tr);
      }
    }

    setError('');
    if (selectedTopic) {
      await loadTopic(selectedTopic);
    }
  } catch (err) {
    setError('API request failed: ' + err.message);
  }
}

async function loadTopic(name) {
  document.getElementById('detailCard').style.display = 'block';
  document.getElementById('detailTitle').textContent = 'Topic: ' + name;
  const enc = encodeURIComponent(name);
  const [dls, outs] = await Promise.all([
    apiFetch('/api/topics/' + enc + '/dead-letters?limit=25'),
    apiFetch('/api/topics/' + enc + '/outcomes?limit=25')
  ]);

  const dlBody = document.getElementById('dlBody');
  dlBody.replaceChildren();
  if (!dls.length) {
    dlBody.appendChild(emptyRow(5, 'None'));
  } else {
    for (const d of dls) {
      const tr = document.createElement('tr');
      tr.appendChild(tdText(String(d.taskId), 'mono'));
      tr.appendChild(tdText(d.identifier, 'mono'));
      tr.appendChild(tdText(String(d.failures)));
      tr.appendChild(tdText(d.lastError || '', 'mono'));
      const actionTd = document.createElement('td');
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.textContent = 'Revive';
      btn.addEventListener('click', () => revive(d.taskId));
      actionTd.appendChild(btn);
      tr.appendChild(actionTd);
      dlBody.appendChild(tr);
    }
  }

  const outBody = document.getElementById('outBody');
  outBody.replaceChildren();
  if (!outs.length) {
    outBody.appendChild(emptyRow(5, 'None'));
  } else {
    for (const o of outs) {
      const tr = document.createElement('tr');
      tr.appendChild(tdText(String(o.taskId), 'mono'));
      tr.appendChild(tdText(o.identifier, 'mono'));
      tr.appendChild(tdText(o.outcome));
      tr.appendChild(tdText(o.completedAt, 'mono'));
      const actionTd = document.createElement('td');
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.textContent = 'Replay';
      btn.addEventListener('click', () => replay(o.taskId, o.completedAt));
      actionTd.appendChild(btn);
      tr.appendChild(actionTd);
      outBody.appendChild(tr);
    }
  }
}

async function revive(id) {
  try {
    await apiFetch('/api/dead-letters/' + id + '/revive', { method: 'POST' });
    await refresh();
  } catch (err) {
    setError('Revive failed: ' + err.message);
  }
}

async function replay(id, completedAt) {
  try {
    await apiFetch('/api/outcomes/' + id + '/replay?completedAt=' + encodeURIComponent(completedAt), { method: 'POST' });
    await refresh();
  } catch (err) {
    setError('Replay failed: ' + err.message);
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

refresh();
setInterval(refresh, 5000);
