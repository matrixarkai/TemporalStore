// SPDX-License-Identifier: Apache-2.0
'use strict';
// Customer data reaches the page only through textContent and value, never HTML.

const PAGES = [
  ['overview', 'Overview', 'Traffic and latency for the selected service, read from the server log.'],
  ['graph', 'Service graph', 'Blocks and the events that connect them. Add a block, then wire an event to a route.'],
  ['observe', 'Observability', 'Health, traffic, links and traces, for the last 30 minutes of retained requests.'],
  ['builder', 'Service builder', 'Edit the definition, deploy a new version or roll back.'],
  ['playground', 'Playground', 'Send a request as a tenant and see the response.'],
  ['state', 'State explorer', 'Records read from the TemporalStore shard.'],
  ['logs', 'Request logs', 'Newest first. Reload to see requests from other clients.'],
  ['access', 'Tenants and keys', 'Each tenant has its own keys, data and rate limit.'],
  ['api', 'API reference', 'Generated from the active version.'],
  ['audit', 'Audit log', 'Changes to definitions, tenants and keys.'],
];

const $ = (id) => document.getElementById(id);
let token = '';
let overview = { services: [], tenants: [] };
let page = 'overview';
let selected = '';
let issued = null;
let response = null;
let draft = null;
let form = {};

function el(tag, attributes, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes || {})) {
    if (name.startsWith('on')) node.addEventListener(name.slice(2), value);
    else if (name === 'value') node.value = value;
    else if (value !== false && value !== null && value !== undefined) node.setAttribute(name, value === true ? '' : value);
  }
  for (const child of children.flat()) {
    if (child !== null && child !== undefined && child !== false) node.append(child);
  }
  return node;
}

const panel = (title, body, action) =>
  el('div', { class: 'panel' }, el('div', { class: 'bar' }, el('h2', {}, title), action), el('div', { class: 'body' }, body));

function table(headings, rows, empty) {
  if (!rows.length) return el('div', { class: 'empty' }, empty);
  return el('div', { class: 'scroll' }, el('table', {},
    el('thead', {}, el('tr', {}, headings.map((h) => el('th', {}, h)))),
    el('tbody', {}, rows.map((cells) => el('tr', {}, cells.map((c) => el('td', {}, c)))))));
}

const tablePanel = (title, headings, rows, empty, action) =>
  el('div', { class: 'panel' }, el('div', { class: 'bar' }, el('h2', {}, title), action), table(headings, rows, empty));

const options = (values, current) => values.map((v) => el('option', { value: v, selected: v === current }, v));
const time = (seconds) => new Date(seconds * 1000).toLocaleTimeString();
const statusCell = (status) => el('span', { class: status < 400 ? 'ok' : 'bad' }, String(status));
const notice = (text) => { $('notice').textContent = text; };
const service = () => overview.services.find((s) => s.name === selected);

async function api(path, body) {
  const init = { headers: { Authorization: 'Bearer ' + token } };
  if (body !== undefined) {
    init.method = 'POST';
    init.headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(body);
  }
  const reply = await fetch('/admin/' + path, init);
  const data = await reply.json();
  if (!reply.ok) throw new Error(data.error ? data.error.message : 'HTTP ' + reply.status);
  return data;
}

// Run an action, then redraw. Errors are shown, never swallowed.
async function act(task, done) {
  notice('');
  try {
    await task();
    await refresh();
    if (done) notice(done);
  } catch (error) {
    notice(error.message);
  }
}

function sample(definition, route) {
  if (definition.kind === 'ranking') {
    const entity = { user: 42, channel: 3, kind: 2 };
    return route === '/rank' ? entity
      : { ...entity, request_id: crypto.randomUUID(), item: 1, impressions: 100, clicks: 9 };
  }
  const found = definition.routes.find((r) => r.path === route);
  const body = { [found.key]: found.key + '-42', request_id: crypto.randomUUID() };
  for (const [name, rule] of Object.entries(found.args)) body[name] = rule.default ?? rule.min;
  return body;
}

const routesOf = (definition) =>
  definition.kind === 'ranking' ? ['/observe', '/rank'] : definition.routes.map((r) => r.path);

function flow(definition) {
  const step = (title, detail) => el('div', { class: 'step' }, title, el('small', {}, detail));
  const chain = (steps) => el('div', { class: 'flow' },
    steps.flatMap((s, i) => (i ? [el('span', { class: 'arrow', 'aria-hidden': 'true' }, '→'), s] : [s])));
  if (definition.kind === 'ranking') {
    return chain([step('Tenant key', 'identifies the tenant'), step('Append', 'impressions and clicks per item'),
      step('Window', definition.window_seconds + ' s trailing'), step('Rank', definition.score + ', top ' + definition.top_k)]);
  }
  return el('div', {}, definition.routes.map((route) => chain([
    step('POST ' + route.path, 'key: tenant + ' + route.key),
    step('Dedup', 'request_id'),
    ...route.ops.map((op) => step(op.op + ' ' + (typeof op.amount === 'object' ? op.amount.arg : op.amount),
      op.op === 'limit' ? 'max ' + op.max + ' per ' + op.window_seconds + ' s' : 'atomic')),
    step(route.emit ? 'Receipt + outbox' : 'Receipt', route.emit ? route.emit + ' (see Service graph)' : 'JSON'),
  ])));
}

const svg = (tag, attributes, ...children) => {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [name, value] of Object.entries(attributes || {})) {
    if (name.startsWith('on')) node.addEventListener(name.slice(2), value);
    else node.setAttribute(name, value);
  }
  for (const child of children.flat()) if (child !== null && child !== undefined) node.append(child);
  return node;
};

const BLOCK = { width: 230, head: 46, row: 22, gapX: 110, gapY: 24 };

// Columns follow the direction events travel; the server refuses cycles.
function layout(graph) {
  const depth = Object.fromEntries(graph.blocks.map((b) => [b.id, 0]));
  for (let pass = 0; pass < graph.blocks.length; pass++) {
    for (const link of graph.links) {
      if (link.source in depth && link.target in depth) depth[link.target] = Math.max(depth[link.target], depth[link.source] + 1);
    }
  }
  const bottom = [];
  const places = {};
  for (const block of graph.blocks) {
    const column = depth[block.id];
    const height = BLOCK.head + BLOCK.row * (block.routes.length + block.events.length) + 8;
    const y = bottom[column] ?? 12;
    places[block.id] = { x: 12 + column * (BLOCK.width + BLOCK.gapX), y, height };
    bottom[column] = y + height + BLOCK.gapY;
  }
  return { places, width: 24 + bottom.length * (BLOCK.width + BLOCK.gapX) - BLOCK.gapX, height: Math.max(0, ...bottom.filter(Boolean)) };
}

function drawGraph(graph) {
  if (!graph.blocks.length) return el('div', { class: 'empty' }, 'No blocks yet. Add one from the palette.');
  const { places, width, height } = layout(graph);
  const routeY = (block, path) => places[block.id].y + BLOCK.head + BLOCK.row * block.routes.findIndex((r) => r.path === path) + 11;
  const eventY = (block, name) => places[block.id].y + BLOCK.head + BLOCK.row * (block.routes.length + block.events.indexOf(name)) + 11;
  const byId = Object.fromEntries(graph.blocks.map((b) => [b.id, b]));
  const wires = graph.links.flatMap((link) => {
    const source = byId[link.source];
    const target = byId[link.target];
    if (!source || !target || !source.events.includes(link.event) || !target.routes.some((r) => r.path === link.route)) return [];
    const x1 = places[source.id].x + BLOCK.width;
    const y1 = eventY(source, link.event);
    const x2 = places[target.id].x;
    const y2 = routeY(target, link.route);
    const bend = BLOCK.gapX / 2;
    return [svg('path', { class: 'wire', d: `M${x1} ${y1} C${x1 + bend} ${y1} ${x2 - bend} ${y2} ${x2} ${y2}` }),
      svg('circle', { class: 'port', cx: x2, cy: y2, r: 4 })];
  });
  const blocks = graph.blocks.map((block) => {
    const { x, y, height: tall } = places[block.id];
    const pick = () => { selected = block.id; draft = null; response = null; go('playground'); };
    return svg('g', {
      class: 'block', tabindex: '0', role: 'button', 'aria-label': 'Try ' + block.id, onclick: pick,
      onkeydown: (event) => { if (event.key === 'Enter') pick(); },
    },
    svg('rect', { x, y, width: BLOCK.width, height: tall, rx: 9 }),
    svg('text', { class: 'name', x: x + 12, y: y + 20 }, block.id),
    svg('text', { class: 'kind', x: x + 12, y: y + 36 }, block.kind + ' block · v' + block.version),
    block.routes.map((r) => svg('text', { x: x + 12, y: routeY(block, r.path) + 4 }, '▸ POST ' + r.path)),
    block.events.map((name) => [
      svg('text', { class: 'event', x: x + BLOCK.width - 12, y: eventY(block, name) + 4, 'text-anchor': 'end' }, name + ' ▸'),
      svg('circle', { class: 'port', cx: x + BLOCK.width, cy: eventY(block, name), r: 4 }),
    ]).flat());
  });
  return el('div', { class: 'scroll' }, svg('svg', { class: 'graph', width, height, viewBox: `0 0 ${width} ${height}` }, wires, blocks));
}

// One measure per chart and one axis. Each bar carries its numbers as a hover title,
// and the same numbers are in the table below the charts.
function bars(title, series, parts, unit) {
  const width = 640;
  const height = 120;
  const slot = width / series.length;
  const totals = series.map((b) => parts.reduce((sum, p) => sum + (b[p.field] ?? 0), 0));
  const top = Math.max(1, ...totals);
  const marks = series.map((bucket, i) => {
    let base = height;
    const label = time(bucket.minute) + ' Â· ' + parts.map((p) => p.label + ' ' + (bucket[p.field] ?? 0) + unit).join(', ');
    return svg('g', {}, svg('title', {}, label),
      svg('rect', { class: 'hit', x: i * slot, y: 0, width: slot, height }),
      parts.map((p) => {
        const tall = ((bucket[p.field] ?? 0) / top) * (height - 4);
        if (!tall) return null;
        base -= tall;
        return svg('rect', { class: p.class, x: i * slot + 1, y: base, width: slot - 2, height: Math.max(1, tall - 1), rx: 2 });
      }));
  });
  const legend = parts.length > 1 && el('span', { class: 'muted' }, parts.map((p) => el('span', { class: 'key ' + p.class }, p.label)));
  return panel(title, el('div', {},
    el('div', { class: 'muted' }, 'peak ' + Math.round(top * 100) / 100 + unit),
    svg('svg', { class: 'chart', viewBox: `0 0 ${width} ${height}`, preserveAspectRatio: 'none', role: 'img', 'aria-label': title }, marks,
      svg('line', { class: 'axis', x1: 0, x2: width, y1: height, y2: height })),
    el('div', { class: 'bar-ends muted' }, el('span', {}, time(series[0].minute)), el('span', {}, 'now'))), legend);
}

const views = {
  async observe() {
    const seen = await api('observe' + (form.scopeService ? '?service=' + encodeURIComponent(form.scopeService) : ''));
    const { health, series, links, failures, recent } = seen;
    const chooser = el('select', { id: 'observe-service', onchange: (e) => { form.scopeService = e.target.value; refresh(); } },
      el('option', { value: '' }, 'all services'),
      overview.services.map((s) => el('option', { value: s.name, selected: s.name === form.scopeService }, s.name)));
    const open = (id) => act(async () => { form.trace = await api('trace?id=' + encodeURIComponent(id)); });
    const traceButton = (id) => (id ? el('button', { onclick: () => open(id) }, id.slice(0, 8)) : '');
    const tiles = [['Health', (health.status === 'ok' ? 'âœ“ ' : 'âš  ') + health.status],
      ['Requests', series.reduce((n, b) => n + b.ok + b.failed, 0)],
      ['Failed', series.reduce((n, b) => n + b.failed, 0)],
      ['Records waiting', health.backlog.pending], ['Blocked', health.backlog.blocked],
      ['Oldest blocked', health.backlog.oldest_blocked_seconds + ' s']];
    const spans = form.trace && form.trace.spans;
    return el('div', {},
      el('div', { class: 'metrics' }, tiles.map(([label, value]) =>
        el('div', { class: 'metric' }, el('span', { class: 'muted' }, label), el('strong', {}, String(value))))),
      el('div', { class: 'row' }, el('label', { class: 'inline', for: 'observe-service' }, 'Charts for'), chooser,
        el('button', { onclick: () => refresh() }, 'Reload')),
      bars('Requests per minute', series, [{ field: 'ok', label: 'succeeded', class: 'good' },
        { field: 'failed', label: 'âœ• failed', class: 'critical' }], ''),
      bars('p99 latency per minute', series, [{ field: 'p99_ms', label: 'p99', class: 'good' }], ' ms'),
      el('details', {}, el('summary', {}, 'Show as a table'),
        tablePanel('By minute', ['Minute', 'Succeeded', 'Failed', 'p99'],
          series.filter((b) => b.ok + b.failed).map((b) => [time(b.minute), String(b.ok), String(b.failed), b.p99_ms + ' ms']), 'No requests.')),
      tablePanel('Links', ['From', 'To', 'Delivered', 'Blocked tries', 'Rejected', 'Last'],
        links.map((l) => [l.source + ' Â· ' + l.event, l.target + ' Â· ' + l.route, String(l.delivered),
          String(l.blocked_attempts), String(l.rejected), l.last_status === null ? 'â€”' : statusCell(l.last_status)]), 'No links.'),
      tablePanel('Failures by route', ['Service', 'Route', 'Status', 'Count', 'Example trace'],
        failures.map((f) => [f.service, f.route, statusCell(f.status), String(f.count), traceButton(f.trace_id)]), 'No failures.'),
      tablePanel('Recent requests', ['Time', 'Service', 'Route', 'Tenant', 'Status', 'Trace'],
        recent.map((r) => [time(r.ts), r.service, r.route, r.tenant, statusCell(r.status), traceButton(r.trace_id)]), 'No requests.'),
      spans && tablePanel('Trace ' + form.trace.trace_id, ['At', 'Service', 'Route', 'Via', 'Status', 'Took'],
        spans.map((s) => ['+' + Math.round((s.ts - spans[0].ts) * 1000) + ' ms', s.service, s.route,
          s.link_id ? 'link ' + s.link_id : 'API call', statusCell(s.status), (s.latency_us / 1000).toFixed(2) + ' ms']),
        'No requests for this trace.', el('button', { onclick: () => { form.trace = null; refresh(); } }, 'Close')));
  },

  async graph() {
    const graph = await api('platform-graph');
    const { templates } = await api('templates');
    const { rows } = await api('deliveries');
    const deployed = new Set(graph.blocks.map((b) => b.id));
    const palette = el('div', { class: 'flow' },
      templates.map((definition) => el('button', {
        disabled: deployed.has(definition.name),
        onclick: () => act(() => api('deploy', { definition }), definition.name + ' added.'),
      }, (deployed.has(definition.name) ? '✓ ' : '+ ') + definition.name)),
      el('button', { onclick: () => go('builder') }, 'Custom block…'));
    const planned = el('p', { class: 'muted' },
      'Running underneath: gateway, one TemporalStore shard, SQLite metadata. Not in this build: metaserver, proxy, replicated storage, cache and object blocks.');
    const sources = graph.blocks.flatMap((b) => b.events.map((name) => [b.id, name]));
    const targets = graph.blocks.filter((b) => b.kind === 'record').flatMap((b) => b.routes.map((r) => [b.id, r]));
    const source = el('select', { id: 'link-source' }, sources.map(([id, name], i) => el('option', { value: i }, id + ' · ' + name)));
    const target = el('select', { id: 'link-target', onchange: () => suggest() },
      targets.map(([id, route], i) => el('option', { value: i }, id + ' · POST ' + route.path)));
    const mapping = el('textarea', { id: 'link-mapping', spellcheck: 'false' });
    mapping.style.minHeight = '90px';
    function suggest() {
      const route = targets[Number(target.value)]?.[1];
      if (!route) return;
      const body = { [route.key]: '$key' };
      for (const [name, rule] of Object.entries(route.args)) if (rule.default === undefined) body[name] = rule.min;
      mapping.value = JSON.stringify(body);
    }
    // Redraws rebuild the form, so the choices are kept by name.
    const chosen = () => [sources[Number(source.value)]?.join(' '), targets[Number(target.value)] && targets[Number(target.value)][0] + ' ' + targets[Number(target.value)][1].path];
    const sourceAt = sources.findIndex((s) => s.join(' ') === form.linkSource);
    const targetAt = targets.findIndex(([id, route]) => id + ' ' + route.path === form.linkTarget);
    if (sourceAt >= 0) source.value = String(sourceAt);
    if (targetAt >= 0) target.value = String(targetAt);
    for (const list of [source, target]) list.addEventListener('change', () => { [form.linkSource, form.linkTarget] = chosen(); });
    suggest();
    const connect = () => act(async () => {
      let parsed;
      try { parsed = JSON.parse(mapping.value); } catch (error) { throw new Error('Not valid JSON: ' + error.message); }
      const [from, event] = sources[Number(source.value)];
      const [to, route] = targets[Number(target.value)];
      await api('connect', { source: from, event, target: to, route: route.path, mapping: parsed });
    }, 'Connected.');
    return el('div', {},
      panel('Palette', el('div', {}, palette, planned)),
      el('div', { class: 'panel' }, el('div', { class: 'bar' }, el('h2', {}, 'Graph'), el('button', { onclick: () => refresh() }, 'Reload')), drawGraph(graph)),
      el('div', { class: 'pair' },
        panel('Connect blocks', sources.length
          ? el('div', {}, el('label', { for: 'link-source' }, 'When'), source, el('label', { for: 'link-target' }, 'Call'), target,
            el('label', { for: 'link-mapping' }, 'With body ("$key" is the source record\'s key)'), mapping,
            el('div', { class: 'row' }, el('button', { class: 'primary', onclick: connect }, 'Connect')))
          : el('p', { class: 'muted' }, 'No block emits an event yet. A route emits one when its definition has "emit".')),
        el('div', {},
          tablePanel('Links', ['From', 'To', ''], graph.links.map((l) => [l.source + ' · ' + l.event, l.target + ' · ' + l.route,
            el('button', { onclick: () => act(() => api('disconnect', { id: l.id }), 'Link removed.') }, 'Remove')]), 'No links.'),
          tablePanel('Deliveries', ['Time', 'Link', 'Tenant', 'Key', 'Status'],
            rows.slice(0, 10).map((r) => [time(r.ts), String(r.link_id), r.tenant, r.key, statusCell(r.status)]), 'Nothing delivered yet.'))));
  },


  async overview() {
    const current = service();
    if (!current) return panel('No service yet', el('p', {}, 'Deploy one in the Service builder.'));
    const s = current.stats;
    const ms = (v) => (v === null ? '—' : v + ' ms');
    const metrics = [['Requests', s.requests], ['Replays', s.replays], ['Rejected', s.rejected],
      ['Rate limited', s.limited], ['Keys', s.keys], ['p50 latency', ms(s.p50_ms)], ['p99 latency', ms(s.p99_ms)]];
    const { rows } = await api('logs?service=' + encodeURIComponent(selected));
    return el('div', {},
      el('div', { class: 'metrics' }, metrics.map(([label, value]) =>
        el('div', { class: 'metric' }, el('span', { class: 'muted' }, label), el('strong', {}, String(value))))),
      panel(current.name + ' · version ' + current.version, flow(current.definition)),
      tablePanel('Latest requests', ['Time', 'Status', 'Tenant', 'Route', 'Key'],
        rows.slice(0, 8).map((r) => [time(r.ts), statusCell(r.status), r.tenant, r.route, r.key ?? '']),
        'No requests yet. Try the Playground.'));
  },

  async builder() {
    const current = service();
    const { versions } = current ? await api('versions?service=' + encodeURIComponent(selected)) : { versions: [] };
    const starter = { name: 'counter', kind: 'record', routes: [{ path: '/add', key: 'name', args: {}, ops: [{ op: 'increment', amount: 1 }] }] };
    const editor = el('textarea', {
      'aria-label': 'Service definition', spellcheck: 'false',
      value: draft ?? JSON.stringify(current ? current.definition : starter, null, 2),
      oninput: (event) => { draft = event.target.value; },
    });
    const deploy = () => act(async () => {
      let definition;
      try { definition = JSON.parse(editor.value); } catch (error) { throw new Error('Not valid JSON: ' + error.message); }
      const { version } = await api('deploy', { definition });
      selected = definition.name;
      draft = null;
      notice('Version ' + version + ' is active.');
    });
    return el('div', { class: 'pair' },
      panel('Definition', el('div', {}, editor,
        el('p', { class: 'muted' }, 'Operations: reserve, increment, put, limit. An amount may be {"arg": "name"}. Change "name" to create another service.'),
        el('div', { class: 'row' }, el('button', { class: 'primary', onclick: deploy }, 'Deploy'),
          el('button', { onclick: () => { draft = null; refresh(); } }, 'Discard edits')))),
      el('div', {},
        current && panel('Active flow', flow(current.definition)),
        tablePanel('Versions', ['Version', 'Created', ''], versions.map((v) => [
          v.version, new Date(v.created_at * 1000).toLocaleString(),
          v.version === current.version ? el('span', { class: 'ok' }, 'active')
            : el('button', { onclick: () => act(() => api('rollback', { service: selected, version: v.version }), 'Version ' + v.version + ' is active.') }, 'Activate'),
        ]), 'No versions.')));
  },

  async playground() {
    const current = service();
    if (!current) return panel('No service yet', el('p', {}, 'Deploy one in the Service builder.'));
    const routes = routesOf(current.definition);
    if (form.service !== selected || !routes.includes(form.route)) {
      form = { service: selected, route: routes[0], body: JSON.stringify(sample(current.definition, routes[0]), null, 2), tenant: form.tenant };
    }
    const tenants = overview.tenants.map((t) => t.id);
    if (!tenants.includes(form.tenant)) form.tenant = tenants[0];
    const tenant = el('select', { id: 'tenant', onchange: (e) => { form.tenant = e.target.value; } }, options(tenants, form.tenant));
    const route = el('select', {
      id: 'route',
      onchange: (e) => { form.route = e.target.value; form.body = JSON.stringify(sample(current.definition, form.route), null, 2); refresh(); },
    }, options(routes, form.route));
    const body = el('textarea', { id: 'body', spellcheck: 'false', value: form.body, oninput: (e) => { form.body = e.target.value; } });
    body.style.minHeight = '180px';
    const send = () => act(async () => {
      let parsed;
      try { parsed = JSON.parse(body.value); } catch (error) { throw new Error('Not valid JSON: ' + error.message); }
      response = await api('invoke', { tenant: tenant.value, service: selected, route: route.value, body: parsed });
    });
    const fresh = () => { form.body = JSON.stringify(sample(current.definition, form.route), null, 2); refresh(); };
    return el('div', { class: 'pair' },
      panel('Request', el('div', {}, el('label', { for: 'tenant' }, 'Tenant'), tenant,
        el('label', { for: 'route' }, 'Route'), route, el('label', { for: 'body' }, 'Body'), body,
        el('p', { class: 'muted' }, 'Sending the same request_id again replays the receipt.'),
        el('div', { class: 'row' }, el('button', { class: 'primary', id: 'send', onclick: send, disabled: !tenants.length }, 'Send'),
          el('button', { onclick: fresh }, 'New request')))),
      panel('Response', el('div', {},
        response && el('p', {}, statusCell(response.status)),
        el('pre', { id: 'result' }, response ? JSON.stringify(response.body, null, 2) : 'Send a request to see the response.'))));
  },

  async state() {
    const current = service();
    if (!current) return panel('No service yet', el('p', {}, 'Deploy one in the Service builder.'));
    const { rows } = await api('state?service=' + encodeURIComponent(selected));
    if (current.definition.kind === 'ranking') {
      return tablePanel('Ranking entities', ['Tenant', 'user/channel/kind', 'Last write'],
        rows.map((r) => [r.tenant, r.key, time(r.updated_at)]), 'No observations yet. Rank them from the Playground.');
    }
    return tablePanel('Records', ['Tenant', 'Key', 'Value', 'Receipts kept', 'Pending events', 'Last write'],
      rows.map((r) => [r.tenant, r.key, String(r.value), String(r.receipts), String(r.events.length), time(r.updated_at)]),
      'No records yet.', el('button', { onclick: () => refresh() }, 'Reload'));
  },

  async logs() {
    const { rows } = await api('logs?service=' + encodeURIComponent(selected));
    return tablePanel('Requests', ['Time', 'Status', 'Version', 'Tenant', 'Route', 'Key', 'Request ID', 'Latency'],
      rows.map((r) => [time(r.ts), el('span', {}, statusCell(r.status), r.duplicate ? ' replay' : ''), String(r.version),
        r.tenant, r.route, r.key ?? '', r.request_id ?? '', (r.latency_us / 1000).toFixed(2) + ' ms']),
      'No requests yet.', el('button', { onclick: () => refresh() }, 'Reload'));
  },

  async access() {
    const { keys } = await api('keys');
    const { rows: usage } = await api('usage');
    const id = el('input', { id: 'tenant-id', placeholder: 'tenant-id' });
    const rps = el('input', { id: 'tenant-rps', type: 'number', min: '1', placeholder: '50' });
    const quota = el('input', { id: 'tenant-quota', type: 'number', min: '1', placeholder: '10000' });
    const save = () => act(() => api('tenants', {
      id: id.value, rps: rps.value ? Number(rps.value) : null, max_keys: quota.value ? Number(quota.value) : null,
    }), 'Tenant saved.');
    const scope = el('select', { id: 'key-scope' }, el('option', { value: '' }, 'all services'),
      overview.services.map((s) => el('option', { value: s.name, selected: s.name === form.scope }, 'only ' + s.name)));
    scope.addEventListener('change', () => { form.scope = scope.value; });
    const issue = (tenant) => act(async () => {
      issued = await api('keys', { tenant, services: form.scope ? [form.scope] : null });
    });
    const suspend = (t) => act(() => api('tenants', { id: t.tenant, status: t.status === 'active' ? 'suspended' : 'active' }),
      t.tenant + (t.status === 'active' ? ' suspended.' : ' resumed.'));
    return el('div', {},
      issued && panel('New key for ' + issued.tenant, el('div', {},
        el('p', { class: 'bad' }, 'Copy it now. Only its hash is stored.'), el('pre', {}, issued.secret)),
        el('button', { onclick: () => { issued = null; refresh(); } }, 'Done')),
      tablePanel('Tenants', ['Tenant', 'Status', 'Req / s', 'Keys', 'Logged', 'Rejected', ''],
        usage.map((t) => [t.tenant, el('span', { class: t.status === 'active' ? 'ok' : 'bad' }, t.status), String(t.rps),
          t.keys + ' of ' + t.max_keys, String(t.requests), String(t.rejected),
          el('div', { class: 'row' }, el('button', { onclick: () => issue(t.tenant) }, 'Issue key'),
            el('button', { onclick: () => suspend(t) }, t.status === 'active' ? 'Suspend' : 'Resume'))]),
        'No tenants.', el('label', { class: 'inline' }, 'New keys may call ', scope)),
      panel('Add or update a tenant', el('div', {}, el('label', { for: 'tenant-id' }, 'Tenant ID'), id,
        el('label', { for: 'tenant-rps' }, 'Requests per second (empty keeps the current value)'), rps,
        el('label', { for: 'tenant-quota' }, 'Stored key quota'), quota,
        el('p', {}, el('button', { class: 'primary', onclick: save }, 'Save tenant')))),
      tablePanel('API keys', ['ID', 'Tenant', 'Starts with', 'May call', 'Expires', ''], keys.map((k) => [String(k.id), k.tenant, k.prefix + '…',
        k.scopes ? k.scopes.join(', ') : 'all services',
        k.expires_at ? new Date(k.expires_at * 1000).toLocaleString() : 'never',
        k.revoked_at ? el('span', { class: 'bad' }, 'revoked')
          : el('button', { onclick: () => act(() => api('revoke', { id: k.id }), 'Key revoked.') }, 'Revoke')]), 'No keys issued.'));
  },

  async api() {
    const current = service();
    if (!current) return panel('No service yet', el('p', {}, 'Deploy one in the Service builder.'));
    const spec = await api('openapi?service=' + encodeURIComponent(selected));
    const route = routesOf(current.definition)[0];
    const quote = (text) => "'" + text.replaceAll("'", "'\\''") + "'";
    const curl = 'curl ' + location.origin + '/v1/' + current.name + route +
      ' \\\n  -H "Authorization: Bearer $TSSTUDIO_KEY" \\\n  -H "Content-Type: application/json" \\\n  -d ' +
      quote(JSON.stringify(sample(current.definition, route)));
    const download = () => {
      const link = el('a', { href: URL.createObjectURL(new Blob([JSON.stringify(spec, null, 2)])), download: current.name + '.openapi.json' });
      link.click();
      setTimeout(() => URL.revokeObjectURL(link.href), 1000);
    };
    return el('div', {}, panel('Call it', el('pre', {}, curl)),
      panel('OpenAPI 3.1', el('pre', {}, JSON.stringify(spec, null, 2)), el('button', { onclick: download }, 'Download')));
  },

  async audit() {
    const { rows } = await api('audit');
    return tablePanel('Changes', ['Time', 'Action', 'Detail'],
      rows.map((r) => [new Date(r.ts * 1000).toLocaleString(), r.action, r.detail]), 'Nothing yet.');
  },
};

let drawing = 0;

async function refresh() {
  const turn = ++drawing;
  try {
    overview = await api('overview');
    if (!service()) selected = overview.services[0]?.name ?? '';
    const [, title, subtitle] = PAGES.find(([id]) => id === page);
    const content = await views[page]();
    // A slower, older redraw must not overwrite a newer one.
    if (turn !== drawing) return;
    $('status').textContent = 'Local · TemporalStore shard';
    $('status').classList.remove('down');
    $('service').replaceChildren(...options(overview.services.map((s) => s.name), selected));
    $('nav').replaceChildren(...PAGES.map(([id, label]) =>
      el('button', { 'aria-current': id === page ? 'page' : false, onclick: () => go(id) }, label)));
    $('title').textContent = title;
    $('subtitle').textContent = subtitle;
    $('view').replaceChildren(content);
  } catch (error) {
    $('status').textContent = 'Not connected';
    $('status').classList.add('down');
    notice(error.message);
  }
}

function go(next) {
  page = next;
  notice('');
  refresh();
}

function start() {
  const match = location.hash.match(/token=([\w-]+)/);
  if (match) {
    sessionStorage.setItem('tsstudio-token', match[1]);
    history.replaceState(null, '', location.pathname);
  }
  token = sessionStorage.getItem('tsstudio-token') || '';
  $('service').addEventListener('change', (event) => {
    selected = event.target.value;
    draft = null;
    response = null;
    refresh();
  });
  if (!token) {
    $('status').textContent = 'No token';
    notice('Open the link printed by `python3 -m tsstudio dev`; it carries the admin token.');
    return;
  }
  refresh();
}

start();
