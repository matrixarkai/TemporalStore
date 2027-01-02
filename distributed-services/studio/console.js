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

// The canvas edits a draft of the graph document. Nothing changes until a plan is applied.
let board = null;

// The rest of the pool, by kind. None of these can run in Studio yet.
const LATER = {
  'TemporalStore data': ['fields', 'leaderboard', 'sequence and set', 'expiry and sessions', 'agent memory']
    .map((name) => [name, 'engine has it, no block yet']),
  'Flow': ['webhook in', 'webhook out', 'schedule', 'saga', 'approval'].map((name) => [name, 'designed']),
  'Compute': ['function (Wasm)', 'HTTP action', 'saved group'].map((name) => [name, 'designed']),
  'AI and model serving': ['vLLM', 'SGLang', 'Ray Serve app', 'vector database']
    .map((name) => [name, 'open source: adapter and license check']),
  'Data and events': ['Postgres change feed', 'ClickHouse']
    .map((name) => [name, 'open source: adapter and license check']),
  'Observability': ['OpenTelemetry Collector', 'Prometheus', 'Grafana', 'Loki']
    .map((name) => [name, 'open source: adapter and license check']),
};

// Positions are a viewing preference. They stay in this browser and never reach the server.
function storedLayout() {
  try { return JSON.parse(localStorage.getItem('tsstudio-layout')) || {}; } catch { return {}; }
}
function keepLayout(places) {
  try { localStorage.setItem('tsstudio-layout', JSON.stringify(places)); } catch { /* private window */ }
}

const sameEnds = (a, b) => ['source', 'event', 'target', 'route'].every((end) => a[end] === b[end]);

// A ready-made graph for showing the canvas: each order and each restock is counted per item.
function loadExample(templates) {
  const template = (name) => structuredClone(templates.find((t) => t.name === name));
  const wanted = [template('inventory'), { ...template('tally'), name: 'orders' }, { ...template('tally'), name: 'restocks' }];
  for (const d of wanted) if (!board.services.some((s) => s.name === d.name)) board.services.push(d);
  for (const [event, target] of [['reserved', 'orders'], ['restocked', 'restocks']]) {
    const link = { source: 'inventory', event, target, route: '/add', mapping: { name: '$key' } };
    if (!board.links.some((l) => sameEnds(l, link))) board.links.push(link);
  }
  Object.assign(board.places, { inventory: [20, 90], orders: [340, 30], restocks: [340, 190] });
  Object.assign(board, { dirty: true, plan: null, selected: null });
}

const needsOf = (manifest) => [...manifest.requires, ...manifest.accepts];
const nodeKey = (name) => '#' + name;  // keeps a node's position apart from a service of the same name

// A replicated shard behind a proxy, with a memory cache on each data node.
function loadCluster() {
  const data = ['data-1', 'data-2', 'data-3'];
  const wanted = [
    { name: 'meta', block: 'metaserver', uses: [] },
    { name: 'raft', block: 'matrixraft', uses: [] },
    { name: 'cache', block: 'matrixcache', uses: [] },
    ...data.map((name) => ({ name, block: 'datanode', uses: ['cache', 'meta', 'raft'] })),
    { name: 'edge', block: 'proxy', uses: [...data, 'meta'] },
  ];
  for (const node of wanted) if (!board.nodes.some((n) => n.name === node.name)) board.nodes.push(node);
  const top = 440;
  Object.assign(board.places, { '#meta': [20, top], '#raft': [20, top + 130], '#cache': [20, top + 250],
    '#data-1': [320, top], '#data-2': [320, top + 170], '#data-3': [320, top + 340], '#edge': [620, top + 110] });
  Object.assign(board, { dirty: true, plan: null, selected: null });
}

async function showFiles() {
  board.files = await api('graph-files');
}

// Real requests through the local server, as a tenant called demo, so there is something to watch.
async function sendOrders(count) {
  if (!overview.tenants.some((t) => t.id === 'demo')) await api('tenants', { id: 'demo', rps: 1000 });
  for (let n = 0; n < count; n++) {
    for (const route of ['/restock', '/reserve']) {
      const sent = await api('invoke', { tenant: 'demo', service: 'inventory', route,
        body: { sku: 'sku-' + (n % 3 + 1), quantity: 1, request_id: crypto.randomUUID() } });
      if (sent.status >= 400) throw new Error(sent.body.error?.message ?? 'HTTP ' + sent.status);
    }
  }
  // Delivery over the wires is asynchronous; give it a moment before reading the counts.
  await new Promise((done) => setTimeout(done, 700));
  board.pulse = Date.now();
}

function canvasView(live, templates, health, catalog, useCases) {
  const fresh = () => ({ revision: live.revision, services: structuredClone(live.services),
    links: live.links.map(({ source, event, target, route, mapping }) => ({ source, event, target, route, mapping })),
    nodes: structuredClone(live.infrastructure ?? []), hosts: structuredClone(live.hosts ?? []),
    places: storedLayout(), selected: null, plan: null, allow: false, dirty: false });
  if (!board || !board.dirty) {
    const files = board?.revision === live.revision ? board.files : undefined;
    board = { ...fresh(), selected: board?.selected ?? null, pulse: board?.pulse, files };
  }
  const stale = board.revision !== live.revision;
  const deployed = new Set(live.services.map((s) => s.name));
  const byName = () => Object.fromEntries(board.services.map((s) => [s.name, s]));
  const events = (d) => [...new Set((d.routes ?? []).map((r) => r.emit).filter(Boolean))];
  const inputs = (d) => (d.kind === 'ranking' ? ['/observe', '/rank'] : d.routes.map((r) => r.path));
  const size = (d) => BLOCK.head + BLOCK.row * (inputs(d).length + events(d).length) + 8;

  const automatic = layout({ blocks: board.services.map((d) => ({ id: d.name, routes: inputs(d), events: events(d) })), links: board.links });
  // Columns by wire direction; with no wires yet, two columns so the first wire has room.
  board.services.forEach((d, i) => {
    board.places[d.name] ??= board.links.length ? [automatic.places[d.name].x, automatic.places[d.name].y]
      : [20 + (i % 2) * 320, 20 + Math.floor(i / 2) * 170];
  });
  const place = (name) => board.places[name] ?? [20, 20];
  const manifestOf = (node) => catalog.find((m) => m.block === node.block);
  const nodeByName = (name) => board.nodes.find((n) => n.name === name);
  const nodeSize = (node) => BLOCK.head + BLOCK.row * (needsOf(manifestOf(node)).length + 1) + 8;
  board.nodes.forEach((node, i) => {
    board.places[nodeKey(node.name)] ??= [20 + (i % 3) * 300, 440 + Math.floor(i / 3) * 150];
  });
  const provides = (node, what) => Boolean(node) && manifestOf(node).provides.includes(what);
  // Which of the things the user wants the provider is wired for.
  const joining = (provider, user) => needsOf(manifestOf(user)).find((what) => provides(provider, what));
  const needPort = (node, what) => { const [x, y] = place(nodeKey(node.name));
    return [x, y + BLOCK.head + BLOCK.row * needsOf(manifestOf(node)).indexOf(what) + 11]; };
  const givePort = (node) => { const [x, y] = place(nodeKey(node.name));
    return [x + BLOCK.width, y + BLOCK.head + BLOCK.row * needsOf(manifestOf(node)).length + 11]; };
  const usable = (provider, user) => provider !== user && !user.uses.includes(provider.name)
    && Boolean(joining(provider, user));
  const inPort = (d, path) => { const [x, y] = place(d.name); return [x, y + BLOCK.head + BLOCK.row * inputs(d).indexOf(path) + 11]; };
  const outPort = (d, event) => { const [x, y] = place(d.name);
    return [x + BLOCK.width, y + BLOCK.head + BLOCK.row * (inputs(d).length + events(d).indexOf(event)) + 11]; };
  const curve = ([x1, y1], [x2, y2]) => {
    const bend = Math.max(50, Math.abs(x2 - x1) / 2);
    return `M${x1} ${y1} C${x1 + bend} ${y1} ${x2 - bend} ${y2} ${x2} ${y2}`;
  };

  const reaches = (from, to, seen = new Set()) => from === to
    || (seen.add(from), board.links.some((l) => l.source === from && !seen.has(l.target) && reaches(l.target, to, seen)));
  function problem(link) {
    const source = byName()[link.source];
    const target = byName()[link.target];
    if (!source || !target || source.kind === 'ranking' || target.kind === 'ranking') return 'only record blocks can be linked';
    if (board.links.some((l) => sameEnds(l, link))) return 'already connected this way';
    if (reaches(link.target, link.source)) return 'this link would let events travel in a circle';
    return null;
  }

  const graph = svg('svg', { class: 'graph canvas', role: 'group', tabindex: '-1', 'aria-label': 'Service graph canvas' });
  const scroller = el('div', { class: 'scroll' }, graph);
  const snap = (value) => Math.round(value / 10) * 10;
  let zoom = 1;
  const coarse = matchMedia('(pointer: coarse)').matches;
  // Where a wire can be started or let go: around the dot, or along its whole row for a finger.
  const target = (px, py, side, data) => coarse
    ? svg('rect', { class: 'hit', x: side > 0 ? px - 16 : px - 116, y: py - 11, width: 132, height: 22, ...data })
    : svg('circle', { class: 'hit', cx: px, cy: py, r: 13, ...data });
  // Offered once there is something to arrange.
  const tidyButton = el('button', { hidden: true, onclick: () => tidy() }, 'Tidy');
  const side = el('div', {});
  let drag = null;
  const edit = () => { board.dirty = true; board.plan = null; board.allow = false; };

  function connect(source, event, target, route) {
    const link = { source, event, target, route };
    const why = problem(link);
    if (why) return notice('Refused: ' + why + '.');
    const found = byName()[target].routes.find((r) => r.path === route);
    link.mapping = { [found.key]: '$key' };
    for (const [name, rule] of Object.entries(found.args)) if (rule.default === undefined) link.mapping[name] = rule.min;
    edit();
    board.links.push(link);
    board.selected = { link: board.links.length - 1 };
    notice('');
    paint();
  }

  function use(provider, user) {
    if (!usable(provider, user)) return notice(`Refused: ${user.name} cannot use ${provider.name}.`);
    edit();
    user.uses.push(provider.name);
    user.uses.sort();
    board.selected = { node: user.name };
    notice('');
    paint();
  }

  const boxes = () => [...board.services.map((d) => [...place(d.name), size(d)]),
    ...board.nodes.map((n) => [...place(nodeKey(n.name)), nodeSize(n)])];
  // The nearest free spot to the wanted one, looking down first and then to the right.
  function freeSpot([x, y], height) {
    const taken = boxes();
    const clear = (px, py) => taken.every(([bx, by, bh]) =>
      px + BLOCK.width + 24 <= bx || bx + BLOCK.width + 24 <= px || py + height + 16 <= by || by + bh + 16 <= py);
    for (let column = 0; column < 20; column++) {
      for (let row = 0; row < 40; row++) {
        const spot = [x + column * (BLOCK.width + 60), y + row * 30];
        if (row * 30 <= 420 && clear(...spot)) return spot;
      }
    }
    return [x, y];
  }
  const corner = () => [snap(scroller.scrollLeft / zoom + 20), snap(scroller.scrollTop / zoom + 20)];

  // Wire what can only be wired one way: a requirement with exactly one provider on the canvas.
  function autoWire() {
    const done = [];
    for (const user of board.nodes) {
      for (const what of manifestOf(user).requires) {
        if (user.uses.some((name) => provides(nodeByName(name), what))) continue;
        const providers = board.nodes.filter((other) => other !== user && provides(other, what));
        if (providers.length !== 1) continue;
        user.uses.push(providers[0].name);
        user.uses.sort();
        done.push(`${user.name} uses ${providers[0].name}`);
      }
    }
    return done;
  }

  function addNode(manifest, at, onto) {
    let name = manifest.block;
    for (let n = 2; nodeByName(name); n++) name = manifest.block + '-' + n;
    edit();
    const node = { name, block: manifest.block, uses: [] };
    const spot = freeSpot(at ?? corner(), nodeSize(node));
    board.nodes.push(node);
    board.places[nodeKey(name)] = spot;
    board.selected = { node: name };
    const done = [];
    // Dropped onto a block: wire the two, whichever way round they fit.
    const target = onto && nodeByName(onto);
    for (const [provider, user] of target ? [[node, target], [target, node]] : []) {
      if (!usable(provider, user)) continue;
      user.uses.push(provider.name);
      user.uses.sort();
      done.push(`${user.name} uses ${provider.name}`);
      break;
    }
    done.push(...autoWire());
    notice(done.length ? 'Wired: ' + done.join(', ') + '.' : '');
    keepLayout(board.places);
    paint();
  }

  // Places a use case's blocks together. A block already there under the same name is shared,
  // as is one that may only appear once.
  function addUseCase(useCase, at) {
    for (const wanted of useCase.templates ?? []) add(templates.find((t) => t.name === wanted), at);
    if (!useCase.nodes) return;
    edit();
    const renamed = {};
    const added = [];
    for (const wanted of useCase.nodes) {
      let node = board.nodes.find((n) => n.block === wanted.block
        && (n.name === wanted.name || manifestOf(n).max_instances === 1));
      if (!node) {
        let name = wanted.name;
        for (let n = 2; nodeByName(name); n++) name = wanted.name + '-' + n;
        node = { ...structuredClone(wanted), name, uses: [] };
        added.push(node);
        board.nodes.push(node);
        board.places[nodeKey(name)] = [-1000, -1000];
      }
      // A use case that needs several copies raises the count of a block already on the board.
      if ((wanted.count ?? 1) > (node.count ?? 1)) node.count = wanted.count;
      renamed[wanted.name] = node.name;
    }
    for (const wanted of useCase.nodes) {
      const node = nodeByName(renamed[wanted.name]);
      node.uses = [...new Set([...node.uses, ...(wanted.uses ?? []).map((name) => renamed[name])])].sort();
    }
    // Columns follow the wires, starting at the first free spot.
    const depth = (node) => Math.max(0, ...node.uses.map(nodeByName).filter(Boolean).map((used) => depth(used) + 1));
    const [left, top] = at ?? corner();
    for (const node of added) {
      board.places[nodeKey(node.name)] = freeSpot([left + depth(node) * (BLOCK.width + 40), top], nodeSize(node));
    }
    board.selected = null;
    notice(`${useCase.title}: ${added.length} blocks added. ${useCase.about}`);
    keepLayout(board.places);
    paint();
  }

  function remove() {
    const chosen = board.selected;
    if (chosen?.node) {
      edit();
      board.nodes = board.nodes.filter((n) => n.name !== chosen.node);
      for (const other of board.nodes) other.uses = other.uses.filter((n) => n !== chosen.node);
    } else if (chosen?.uses) {
      edit();
      const user = nodeByName(chosen.uses[0]);
      user.uses = user.uses.filter((n) => n !== chosen.uses[1]);
    } else if (chosen?.link !== undefined) {
      edit();
      board.links.splice(chosen.link, 1);
    } else if (chosen?.block && !deployed.has(chosen.block)) {
      edit();
      board.services = board.services.filter((s) => s.name !== chosen.block);
      board.links = board.links.filter((l) => l.source !== chosen.block && l.target !== chosen.block);
    } else return;
    board.selected = null;
    paint();
  }

  // Columns follow the wires: what is used stands left of what uses it.
  function tidy() {
    const depth = new Map();
    const at = (node) => {
      if (!depth.has(node.name)) {
        depth.set(node.name, 0);
        depth.set(node.name, Math.max(0, ...node.uses.map(nodeByName).filter(Boolean).map((used) => at(used) + 1)));
      }
      return depth.get(node.name);
    };
    const bottoms = [];
    const top = board.services.length ? Math.max(...board.services.map((d) => place(d.name)[1] + size(d))) + 40 : 20;
    for (const node of board.nodes) {
      const column = at(node);
      board.places[nodeKey(node.name)] = [20 + column * (BLOCK.width + 40), bottoms[column] ?? top];
      bottoms[column] = (bottoms[column] ?? top) + nodeSize(node) + 24;
    }
    keepLayout(board.places);
    paint();
  }

  function add(template, at) {
    const taken = byName();
    let name = template.name;
    for (let n = 2; taken[name]; n++) name = template.name + '-' + n;
    edit();
    board.services.push({ ...structuredClone(template), name });
    const added = board.services.pop();
    const spot = freeSpot(at ?? corner(), size(added));
    board.services.push(added);
    board.places[name] = spot;
    board.selected = { block: name };
    keepLayout(board.places);
    paint();
  }

  function paint() {
    const blocks = byName();
    const wires = board.links.flatMap((link, index) => {
      const source = blocks[link.source];
      const target = blocks[link.target];
      if (!source || !target) return [];
      const d = curve(outPort(source, link.event), inPort(target, link.route));
      const chosen = board.selected?.link === index;
      const seen = health.find((h) => sameEnds(h, link));
      const drawnWire = [svg('path', { class: 'wire' + (chosen ? ' chosen' : ''), d }),
        svg('path', { class: 'grab', d, 'data-link': index })];
      if (!seen) return drawnWire;
      const [x1, y1] = outPort(source, link.event);
      const [x2, y2] = inPort(target, link.route);
      drawnWire.push(svg('text', { class: 'count', x: (x1 + x2) / 2, y: (y1 + y2) / 2 - 7, 'text-anchor': 'middle' },
        seen.delivered + ' delivered' + (seen.rejected ? `, ${seen.rejected} rejected` : '')));
      if (Date.now() - (board.pulse ?? 0) < 4000 && !matchMedia('(prefers-reduced-motion: reduce)').matches) {
        for (const delay of [0, 0.4, 0.8]) {
          const dot = svg('circle', { class: 'pulse', r: 5, opacity: 0 });
          const move = svg('animateMotion', { dur: '1.2s', repeatCount: '2', begin: 'indefinite', path: d });
          dot.append(move);
          // Start relative to now: the canvas has its own clock that began when it was built.
          setTimeout(() => { dot.setAttribute('opacity', 1); move.beginElement(); }, delay * 1000);
          setTimeout(() => dot.remove(), delay * 1000 + 2400);
          drawnWire.push(dot);
        }
      }
      return drawnWire;
    });
    const drawn = board.services.map((d) => {
      const [x, y] = place(d.name);
      const group = svg('g', {
        class: 'block' + (board.selected?.block === d.name ? ' chosen' : ''), 'data-block': d.name, tabindex: '0',
        role: 'group', 'aria-label': d.name + ' block. Arrow keys move it, Enter selects it.',
      },
      svg('rect', { x, y, width: BLOCK.width, height: size(d), rx: 9 }),
      svg('text', { class: 'name', x: x + 12, y: y + 20 }, d.name),
      svg('text', { class: 'kind', x: x + 12, y: y + 36 }, d.kind + ' block' + (deployed.has(d.name)
        ? ` · ${overview.services.find((s) => s.name === d.name)?.stats.requests ?? 0} requests` : ' · new')));
      for (const path of inputs(d)) {
        const [px, py] = inPort(d, path);
        const fits = drag?.wire ? (problem({ source: drag.source, event: drag.event, target: d.name, route: path }) ? ' no' : ' ok') : '';
        group.append(svg('text', { x: px + 12, y: py + 4 }, 'POST ' + path),
          svg('circle', { class: 'port' + fits, cx: px, cy: py, r: 6 }),
          target(px, py, 1, { 'data-in': path, 'data-owner': d.name }));
      }
      for (const event of events(d)) {
        const [px, py] = outPort(d, event);
        group.append(svg('text', { class: 'event', x: px - 12, y: py + 4, 'text-anchor': 'end' }, event),
          svg('circle', { class: 'port', cx: px, cy: py, r: 6 }),
          target(px, py, -1, { 'data-out': event, 'data-owner': d.name }));
      }
      return group;
    });
    const dependencies = board.nodes.flatMap((user) => user.uses.map(nodeByName).filter(Boolean).flatMap((provider) => {
      const d = curve(givePort(provider), needPort(user, joining(provider, user)));
      const chosen = board.selected?.node === user.name
        || (board.selected?.uses?.[0] === user.name && board.selected.uses[1] === provider.name);
      return [svg('path', { class: 'uses' + (chosen ? ' chosen' : ''), d }),
        svg('path', { class: 'grab', d, 'data-uses': user.name + ' ' + provider.name })];
    }));
    const machines = board.nodes.map((node) => {
      const manifest = manifestOf(node);
      const [x, y] = place(nodeKey(node.name));
      const fitting = drag?.gives ? usable(nodeByName(drag.gives), node)
        : drag?.need ? usable(node, nodeByName(drag.owner)) : false;
      const group = svg('g', {
        class: 'block infra' + (manifest.runnable || manifest.kind === 'data' ? '' : ' planned') + (board.selected?.node === node.name ? ' chosen' : '')
          + (fitting ? ' fits' : ''),
        'data-node': node.name, tabindex: '0', role: 'group',
        'aria-label': `${node.name}, ${manifest.title}. Arrow keys move it, Enter selects it.`,
      },
      svg('rect', { x, y, width: BLOCK.width, height: nodeSize(node), rx: 9 }),
      svg('text', { class: 'name', x: x + 12, y: y + 20 }, node.name + (node.count > 1 ? ` × ${node.count}` : '')),
      svg('text', { class: 'kind', x: x + 12, y: y + 36 }, manifest.title + (manifest.kind === 'data' ? ' · data' : manifest.runnable ? '' : ' · planned only')));
      for (const what of needsOf(manifest)) {
        const [px, py] = needPort(node, what);
        const fits = drag?.gives && provides(nodeByName(drag.gives), what)
          ? (usable(nodeByName(drag.gives), node) ? ' ok' : ' no') : '';
        const unmet = manifest.requires.includes(what)
          && !node.uses.some((name) => provides(nodeByName(name), what));
        group.append(svg('text', { class: unmet ? 'unmet' : '', x: px + 12, y: py + 4 },
          (manifest.requires.includes(what) ? 'needs ' : 'can use ') + what),
          svg('circle', { class: 'port' + fits + (unmet ? ' unmet' : ''), cx: px, cy: py, r: 6 }),
          target(px, py, 1, { 'data-need': what, 'data-owner': node.name }));
      }
      const [px, py] = givePort(node);
      group.append(svg('text', { class: 'event', x: px - 12, y: py + 4, 'text-anchor': 'end' }, manifest.provides.join(', ')),
        svg('circle', { class: 'port', cx: px, cy: py, r: 6 }),
        target(px, py, -1, { 'data-gives': node.name }));
      return group;
    });
    const width = Math.max(520, ...board.services.map((d) => place(d.name)[0] + BLOCK.width + 40),
      ...board.nodes.map((n) => place(nodeKey(n.name))[0] + BLOCK.width + 40));
    const height = Math.max(380, ...board.services.map((d) => place(d.name)[1] + size(d) + 40),
      ...board.nodes.map((n) => place(nodeKey(n.name))[1] + nodeSize(n) + 40));
    // The scale holds still while something is being dragged.
    if (!drag) zoom = Math.max(0.55, Math.min(1, (scroller.clientWidth ? scroller.clientWidth - 1 : width) / width));
    graph.setAttribute('viewBox', `0 0 ${width} ${height}`);
    graph.setAttribute('width', width * zoom);
    graph.setAttribute('height', height * zoom);
    tidyButton.hidden = board.nodes.length < 2;
    graph.replaceChildren(...wires, ...dependencies,
      ...(drag?.wire ? [svg('path', { class: 'wire loose', d: curve(outPort(blocks[drag.source], drag.event), drag.at) })] : []),
      ...drawn, ...machines,
      ...(drag?.gives ? [svg('path', { class: 'wire loose', d: curve(givePort(nodeByName(drag.gives)), drag.at) })] : []),
      ...(drag?.need ? [svg('path', { class: 'wire loose', d: curve(drag.at, needPort(nodeByName(drag.owner), drag.need)) })] : []));
    if (!drag) paintSide();
  }

  // Left unticked, a block may run on any host and Studio spreads its copies.
  function runsOn(node) {
    return el('fieldset', {}, el('legend', {}, 'Only on'), board.hosts.map((host) => el('label', { class: 'inline' },
      el('input', { type: 'checkbox', checked: node.hosts?.includes(host.name), onchange: (e) => {
        edit();
        const named = (node.hosts ?? []).filter((n) => n !== host.name);
        if (e.target.checked) named.push(host.name);
        if (named.length) node.hosts = named.sort(); else delete node.hosts;
        paint();
      } }), ' ' + host.name)));
  }

  function dropHost(name) {
    edit();
    board.hosts = board.hosts.filter((h) => h.name !== name);
    for (const node of board.nodes) {
      const left = (node.hosts ?? []).filter((n) => n !== name);
      if (left.length) node.hosts = left; else delete node.hosts;
    }
    paint();
  }

  // Hosts by zone, with what the last plan or the applied graph puts on each.
  function topology() {
    const shown = board.plan ?? (board.dirty ? null : live.running);
    const on = (host) => (shown?.placement ?? []).filter((c) => c.host === host).map((c) => c.name);
    const zones = [...new Set(board.hosts.map((h) => h.zone ?? ''))].sort();
    const [name, address, zone] = ['name, e.g. a', 'private address', 'zone (optional)']
      .map((hint) => el('input', { placeholder: hint, 'aria-label': 'Host ' + hint }));
    return el('div', {},
      !board.hosts.length && el('p', { class: 'muted' }, 'Everything runs on this machine. Add hosts to spread copies across them.'),
      zones.map((z) => el('div', {}, z && el('strong', {}, 'zone ' + z),
        el('ul', {}, board.hosts.filter((h) => (h.zone ?? '') === z).map((h) => el('li', {},
          `${h.name} · ${h.address}` + (on(h.name).length ? ': ' + on(h.name).join(', ') : '') + ' ',
          el('button', { 'aria-label': 'Remove host ' + h.name, onclick: () => dropHost(h.name) }, 'Remove')))))),
      (shown?.findings ?? []).map((text) => el('p', { class: 'bad' }, text)),
      el('details', {}, el('summary', {}, 'Add a host'), name, address, zone,
        el('div', { class: 'row' },
          el('button', { onclick: () => {
            if (!name.value.trim() || !address.value.trim()) return notice('A host needs a name and an address.');
            edit();
            const host = { name: name.value.trim(), address: address.value.trim() };
            if (zone.value.trim()) host.zone = zone.value.trim();
            board.hosts.push(host);
            notice('');
            paint();
          } }, 'Add'),
          !board.hosts.length && el('button', { onclick: () => {
            edit();
            // Loopback addresses, so the three scripts can all be tried on one Linux machine.
            board.hosts = ['a', 'b', 'c'].map((n, i) => ({ name: n, address: `127.0.0.${i + 2}`, zone: `z${i + 1}` }));
            paint();
          } }, 'Three zones on this machine'))));
  }

  // One control per setting: a list where there are choices, a text box otherwise.
  function control(node, setting) {
    const given = node.settings?.[setting.name];
    const change = (typed) => {
      edit();
      const settings = { ...node.settings };
      if (!typed) delete settings[setting.name];
      else settings[setting.name] = setting.type === 'boolean' ? typed === 'true'
        : setting.type !== 'string' && /^\d+$/.test(typed) ? Number(typed) : typed;
      if (Object.keys(settings).length) node.settings = settings; else delete node.settings;
      paint();
    };
    const choices = setting.type === 'boolean' ? ['true', 'false'] : setting.values;
    const hint = setting.secret ? 'name of a variable, e.g. SERVICE_PASSWORD' : String(setting.default ?? 'required');
    const input = choices
      ? el('select', { onchange: (e) => change(e.target.value) },
        el('option', { value: '' }, `default (${setting.default ?? 'required'})`),
        choices.map((c) => el('option', { value: c }, c)))
      : el('input', { placeholder: hint, onchange: (e) => change(e.target.value.trim()) });
    input.value = given === undefined ? '' : String(given);
    return el('label', { title: setting.deprecated ?? setting.about ?? '' },
      setting.name + (setting.required ? ' (required)' : '') + (setting.deprecated ? ' (deprecated)' : '') + ' ', input);
  }

  function paintSide() {
    const blocks = byName();
    const chosenBlock = blocks[board.selected?.block];
    const chosenLink = board.links[board.selected?.link];
    let detail = el('p', { class: 'muted' }, 'Drag a block from the list onto the canvas. To wire, drag from a dot and let go on another block. Delete removes what is selected.');
    if (chosenBlock) {
      const added = !deployed.has(chosenBlock.name);
      detail = el('div', {}, el('strong', {}, chosenBlock.name),
        el('ul', {}, chosenBlock.kind === 'ranking'
          ? el('li', {}, 'Window ranking: observe and rank')
          : chosenBlock.routes.map((r) => el('li', {}, `${r.path} by ${r.key}: ${r.ops.map((op) => op.op).join(', ')}`
            + (r.emit ? ', emits ' + r.emit : '')))),
        el('div', { class: 'row' },
          added ? el('button', { onclick: () => {
            edit();
            board.services = board.services.filter((s) => s !== chosenBlock);
            board.links = board.links.filter((l) => l.source !== chosenBlock.name && l.target !== chosenBlock.name);
            board.selected = null;
            paint();
          } }, 'Remove from draft')
            : el('button', { onclick: () => { selected = chosenBlock.name; draft = null; response = null; go('playground'); } }, 'Try in playground')));
    } else if (chosenLink) {
      const mapping = el('textarea', { 'aria-label': 'Request body of the wire', spellcheck: 'false', value: JSON.stringify(chosenLink.mapping) });
      mapping.style.minHeight = '70px';
      mapping.addEventListener('change', () => {
        try { chosenLink.mapping = JSON.parse(mapping.value); } catch (error) { return notice('Not valid JSON: ' + error.message); }
        edit();
        paintSide();
      });
      detail = el('div', {}, el('strong', {}, `${chosenLink.source} · ${chosenLink.event} → ${chosenLink.target} · ${chosenLink.route}`),
        el('p', { class: 'muted' }, 'Body sent. "$key" is the source record\'s key.'), mapping,
        el('div', { class: 'row' }, el('button', { onclick: () => {
          edit();
          board.links = board.links.filter((l) => l !== chosenLink);
          board.selected = null;
          paint();
        } }, 'Remove wire')));
    }

    const chosenNode = nodeByName(board.selected?.node);
    if (chosenNode) {
      const manifest = manifestOf(chosenNode);
      const options = board.nodes.filter((other) => usable(other, chosenNode));
      const pick = el('select', { 'aria-label': 'Block to use' }, options.map((n, i) => el('option', { value: i }, n.name)));
      detail = el('div', {}, el('strong', {}, `${chosenNode.name} · ${manifest.title}`),
        el('p', { class: 'muted' }, manifest.note),
        el('p', { class: 'muted' }, [manifest.image ?? manifest.binary, manifest.license].filter(Boolean).join(' · ')),
        manifest.protocol && el('p', { class: 'muted' }, [`speaks ${manifest.protocol}`,
          manifest.tenancy === 'none' ? 'no tenant isolation' : manifest.tenancy && `isolates by ${manifest.tenancy}`,
          manifest.guarantees?.durability && `durability: ${manifest.guarantees.durability}`].filter(Boolean).join(' · ')),
        manifest.routes && el('p', { class: 'muted' }, 'Routes: ' + manifest.routes.map((r) => r.path).join(', ')),
        manifest.kind !== 'option' && manifest.kind !== 'data' && el('label', {}, 'Copies ', el('input', { type: 'number', min: 1, max: 16,
          value: chosenNode.count ?? 1, onchange: (e) => {
            edit();
            const copies = Number(e.target.value);
            if (copies > 1) chosenNode.count = copies; else delete chosenNode.count;
            paint();
          } })),
        manifest.kind !== 'option' && manifest.kind !== 'data' && board.hosts.length > 0 && runsOn(chosenNode),
        (manifest.settings ?? []).filter((s) => !s.advanced).map((s) => control(chosenNode, s)),
        (manifest.settings ?? []).some((s) => s.advanced) && el('details', {}, el('summary', {}, 'Advanced'),
          manifest.settings.filter((s) => s.advanced).map((s) => control(chosenNode, s))),
        el('ul', {}, chosenNode.uses.map((name) => el('li', {}, 'uses ' + name + ' ',
          el('button', { onclick: () => { edit(); chosenNode.uses = chosenNode.uses.filter((n) => n !== name); paint(); } },
            'Unwire')))),
        options.length > 0 && el('div', { class: 'row' }, pick,
          el('button', { onclick: () => use(options[Number(pick.value)], chosenNode) }, 'Use')),
        el('div', { class: 'row' }, el('button', { onclick: () => {
          edit();
          board.nodes = board.nodes.filter((n) => n !== chosenNode);
          for (const other of board.nodes) other.uses = other.uses.filter((n) => n !== chosenNode.name);
          board.selected = null;
          paint();
        } }, 'Remove block')));
    }

    const from = board.services.flatMap((d) => events(d).map((e) => [d.name, e]));
    const to = board.services.filter((d) => d.kind !== 'ranking').flatMap((d) => inputs(d).map((p) => [d.name, p]));
    const source = el('select', { id: 'wire-from' }, from.map(([n, e], i) => el('option', { value: i }, n + ' · ' + e)));
    const target = el('select', { id: 'wire-to' }, to.map(([n, p], i) => el('option', { value: i }, n + ' · POST ' + p)));
    const join = el('button', { disabled: !from.length || !to.length,
      onclick: () => connect(...from[Number(source.value)], ...to[Number(target.value)]) }, 'Connect');

    // Where the planned copies land: zone, then host, then the processes on it.
    const zones = (placement) => {
      const by = (rows, key) => Object.entries(rows.reduce((all, row) => {
        (all[row[key] || 'none'] ??= []).push(row);
        return all;
      }, {})).sort();
      return el('div', { class: 'zones' }, by(placement, 'zone').map(([zone, inZone]) => el('div', {},
        el('strong', {}, 'Zone ' + zone),
        el('ul', {}, by(inZone, 'host').map(([host, on]) => el('li', {}, host + ': ' + on.map((p) => p.name).join(', ')))))));
    };
    const plan = board.plan;
    const review = el('div', {},
      stale && el('p', { class: 'bad' }, 'The live graph changed. Discard the draft to continue.'),
      plan && (plan.changes.length
        ? el('ul', {}, plan.changes.map((c) => el('li', { class: c.level === 'compatible' ? 'ok' : 'bad' }, c.level + ': ' + c.text + (c.cost ? ' (' + c.cost + ')' : ''))))
        : el('p', {}, 'No changes.')),
      plan?.placement?.length > 0 && zones(plan.placement),
      plan?.verdict === 'breaking' && el('label', { class: 'inline' },
        el('input', { type: 'checkbox', checked: board.allow, onchange: (e) => { board.allow = e.target.checked; paintSide(); } }),
        ' Allow breaking changes'),
      el('div', { class: 'row' },
        el('button', { class: 'primary', disabled: stale || !board.dirty, onclick: () => act(async () => {
          board.plan = await api('graph-plan', { base_revision: board.revision, services: board.services, links: board.links, infrastructure: board.nodes, hosts: board.hosts });
        }) }, 'Plan'),
        el('button', { class: 'primary',
          disabled: stale || !plan || plan.verdict === 'refused' || (plan.verdict === 'breaking' && !board.allow),
          onclick: () => act(async () => {
            await api('graph-apply', { plan_id: board.plan.plan_id, allow_breaking: board.allow });
            keepLayout(board.places);
            board = null;
          }, 'Graph applied.') }, 'Apply'),
        el('button', { disabled: !board.dirty, onclick: () => { board = null; notice(''); refresh(); } }, 'Discard draft')));

    if (board.selected?.uses) {
      detail = el('div', {}, el('strong', {}, `${board.selected.uses[0]} uses ${board.selected.uses[1]}`),
        el('div', { class: 'row' }, el('button', { onclick: remove }, 'Remove wire')));
    }

    side.replaceChildren(
      panel(board.dirty ? 'Review (draft not applied)' : 'Review', review),
      panel('Selected', detail),
      panel('Hosts and zones', topology()),
      panel('Connect without dragging', el('div', {}, el('label', { for: 'wire-from' }, 'When'), source,
        el('label', { for: 'wire-to' }, 'Call'), target, el('p', {}, join))));
  }

  const point = (event) => { const box = graph.getBoundingClientRect(); return [(event.clientX - box.left) / zoom, (event.clientY - box.top) / zoom]; };
  graph.addEventListener('pointerdown', (event) => {
    if (event.button !== 0) return;
    const hit = event.target;
    if (hit.dataset.out) drag = { wire: true, source: hit.dataset.owner, event: hit.dataset.out, at: point(event) };
    else if (hit.dataset.link !== undefined) board.selected = { link: Number(hit.dataset.link) };
    else if (hit.dataset.uses) board.selected = { uses: hit.dataset.uses.split(' ') };
    else if (hit.dataset.gives) drag = { gives: hit.dataset.gives, at: point(event) };
    else if (hit.dataset.need) drag = { need: hit.dataset.need, owner: hit.dataset.owner, at: point(event) };
    else {
      const group = hit.closest('[data-block], [data-node]');
      const node = group?.dataset.node;
      board.selected = !group ? null : node ? { node } : { block: group.dataset.block };
      if (group) {
        const key = node ? nodeKey(node) : group.dataset.block;
        const [x, y] = point(event);
        const [bx, by] = place(key);
        drag = { name: key, dx: x - bx, dy: y - by };
      } else drag = { pan: [event.clientX, event.clientY] };
    }
    event.preventDefault();
    graph.focus({ preventScroll: true });
    if (drag) graph.setPointerCapture(event.pointerId);
    paint();
  });
  graph.addEventListener('pointermove', (event) => {
    if (!drag) return;
    if (drag.pan) {
      scroller.scrollLeft -= event.clientX - drag.pan[0];
      scrollBy(0, drag.pan[1] - event.clientY);
      drag.pan = [event.clientX, event.clientY];
      return;
    }
    // Near an edge, scroll the canvas so a drag is not limited to what is showing.
    const view = scroller.getBoundingClientRect();
    if (event.clientX > view.right - 30) scroller.scrollLeft += 14;
    if (event.clientX < view.left + 30) scroller.scrollLeft -= 14;
    if (event.clientY > innerHeight - 30) scrollBy(0, 14);
    if (event.clientY < 30) scrollBy(0, -14);
    const [x, y] = point(event);
    if (drag.wire || drag.gives || drag.need) drag.at = [x, y];
    else board.places[drag.name] = [Math.max(0, snap(x - drag.dx)), Math.max(0, snap(y - drag.dy))];
    paint();
  });
  const finish = (event) => {
    if (!drag) return;
    const was = drag;
    drag = null;
    if (event) {
      // Capture sends the event to the canvas, so look up what is under the pointer.
      const under = document.elementFromPoint(event.clientX, event.clientY);
      const node = under?.closest?.('[data-node]')?.dataset.node;
      const block = under?.closest?.('[data-block]')?.dataset.block;
      if (was.wire) {
        // A block with one route takes the wire wherever on it the wire is let go.
        const routes = block ? inputs(byName()[block]) : [];
        const route = under?.dataset.in ?? (routes.length === 1 ? routes[0] : null);
        if (block && route) connect(was.source, was.event, block, route);
      } else if (was.gives && node && node !== was.gives) use(nodeByName(was.gives), nodeByName(node));
      else if (was.need && node && node !== was.owner) use(nodeByName(node), nodeByName(was.owner));
      else if (was.name) keepLayout(board.places);
    }
    paint();
  };
  graph.addEventListener('pointerup', finish);
  graph.addEventListener('pointercancel', () => finish());
  graph.addEventListener('keydown', (event) => {
    if (event.key === 'Delete' || event.key === 'Backspace') { event.preventDefault(); return remove(); }
    if (event.key === 'Escape') { finish(); board.selected = null; return paint(); }
    const group = event.target.closest('[data-block], [data-node]');
    if (!group) return;
    const node = group.dataset.node;
    const name = node ? nodeKey(node) : group.dataset.block;
    const step = { ArrowLeft: [-20, 0], ArrowRight: [20, 0], ArrowUp: [0, -20], ArrowDown: [0, 20] }[event.key];
    if (step) {
      const [x, y] = place(name);
      board.places[name] = [Math.max(0, x + step[0]), Math.max(0, y + step[1])];
      keepLayout(board.places);
    } else if (event.key !== 'Enter') return;
    event.preventDefault();
    board.selected = node ? { node } : { block: name };
    paint();
    graph.querySelector(node ? `[data-node="${node}"]` : `[data-block="${name}"]`).focus();
  });

  // Click adds a block to the first free spot; dragging puts it where it is let go.
  function draggable(button, label, drop) {
    let start = null;
    let ghost = null;
    let moved = false;
    // A finger that rests on a block picks it up; one that moves first is scrolling the list.
    let holding = null;
    let held = false;
    const over = (event) => {
      const view = scroller.getBoundingClientRect();
      return event.clientX >= view.left && event.clientX <= view.right
        && event.clientY >= view.top && event.clientY <= view.bottom;
    };
    const end = () => {
      clearTimeout(holding);
      held = false;
      button.classList.remove('held');
      ghost?.remove();
      ghost = start = null;
      scroller.classList.remove('dropping');
    };
    button.addEventListener('pointerdown', (event) => {
      if (event.button !== 0) return;
      start = [event.clientX, event.clientY];
      moved = false;
      button.setPointerCapture(event.pointerId);
      clearTimeout(holding);
      if (event.pointerType === 'touch') {
        holding = setTimeout(() => { held = true; button.classList.add('held'); }, 300);
      }
    });
    // Only a listener that is not passive can keep a held finger's movement from scrolling.
    button.addEventListener('touchmove', (event) => { if (held) event.preventDefault(); }, { passive: false });
    button.addEventListener('contextmenu', (event) => event.preventDefault());
    button.addEventListener('pointermove', (event) => {
      if (!start) return;
      if (!ghost && Math.hypot(event.clientX - start[0], event.clientY - start[1]) < 6) return;
      if (!ghost) {
        ghost = el('div', { class: 'ghost' }, label);
        document.body.append(ghost);
        moved = true;
      }
      ghost.style.left = event.clientX + 12 + 'px';
      ghost.style.top = event.clientY + 8 + 'px';
      scroller.classList.toggle('dropping', over(event));
    });
    button.addEventListener('pointerup', (event) => {
      if (ghost && over(event)) {
        const [x, y] = point(event);
        const onto = document.elementFromPoint(event.clientX, event.clientY)?.closest?.('[data-node]')?.dataset.node;
        drop([Math.max(0, snap(x - BLOCK.width / 2)), Math.max(0, snap(y - 20))], onto);
      }
      end();
    });
    button.addEventListener('pointercancel', end);
    button.addEventListener('keydown', (event) => { if (event.key === 'Escape') { end(); moved = true; } });
    button.addEventListener('click', () => { if (!moved) drop(); moved = false; });
    button.prepend(el('span', { class: 'grip', 'aria-hidden': 'true' }));
    return button;
  }
  const lego = (template) => draggable(el('button', { class: 'lego' }, template.name,
    el('small', {}, template.kind + ' block')), template.name, (at) => add(template, at));
  const machine = (manifest) => draggable(el('button', { class: 'lego' }, manifest.title,
    el('small', {}, manifest.kind === 'data' ? 'data' : manifest.runnable ? manifest.kind : 'planned only')), manifest.title,
    (at, onto) => addNode(manifest, at, onto));
  const starter = (useCase) => draggable(el('button', { class: 'lego', title: useCase.about }, useCase.title,
    el('small', {}, 'use case')), useCase.title, (at) => addUseCase(useCase, at));
  const pool = el('div', {},
    useCases.length > 0 && el('details', { open: true }, el('summary', {}, `Use cases (${useCases.length})`),
      useCases.map(starter)),
    templates.map(lego),
    el('button', { class: 'lego', onclick: () => go('builder') }, 'Custom block…'),
    el('details', { open: true }, el('summary', {}, `Infrastructure blocks (${catalog.length})`), catalog.map(machine)),
    Object.entries(LATER).map(([kind, list]) => el('details', {}, el('summary', {}, `${kind} (${list.length})`),
      list.map(([name, why]) => el('button', { class: 'lego', disabled: true }, name, el('small', {}, why))))));
  paint();
  new ResizeObserver(() => { if (!drag) paint(); }).observe(scroller);
  return el('div', { class: 'builder' },
    panel('Blocks', pool),
    el('div', {}, el('div', { class: 'panel' }, el('div', { class: 'bar' }, el('h2', {}, 'Canvas'),
      el('div', { class: 'row' },
        !live.links.length && !board.dirty && el('button', { class: 'primary', onclick: () => { loadExample(templates); refresh(); } },
          'Load example graph'),
        !live.infrastructure?.length && !board.nodes.length
          && el('button', { onclick: () => { loadCluster(); refresh(); } }, 'Load example cluster'),
        tidyButton,
        !board.dirty && el('button', { onclick: () => act(showFiles) }, 'Launch and dashboard files'),
        deployed.has('inventory') && el('button', { onclick: () => act(() => sendOrders(5), 'Sent 5 test orders.') },
          'Send 5 test orders'),
        el('button', { onclick: () => refresh() }, 'Reload'))), scroller),
      board.files && !board.dirty && panel('Launch and dashboard files', el('div', {},
        el('p', { class: 'muted' }, 'Written from the applied graph. Studio starts nothing itself.'),
        board.files.skipped.map((s) => el('p', { class: 'bad' }, `${s.name} is left out. ${s.reason}`)),
        Object.entries(board.files.files).map(([path, text]) => el('details', {}, el('summary', {}, path),
          el('a', { download: path.split('/').pop(), href: URL.createObjectURL(new Blob([text])) }, 'Download'),
          el('pre', {}, text)))))),
    side);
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
    const label = time(bucket.minute) + ' · ' + parts.map((p) => p.label + ' ' + (bucket[p.field] ?? 0) + unit).join(', ');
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
    const tiles = [['Health', (health.status === 'ok' ? '✓ ' : '⚠ ') + health.status],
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
        { field: 'failed', label: '✕ failed', class: 'critical' }], ''),
      bars('p99 latency per minute', series, [{ field: 'p99_ms', label: 'p99', class: 'good' }], ' ms'),
      el('details', {}, el('summary', {}, 'Show as a table'),
        tablePanel('By minute', ['Minute', 'Succeeded', 'Failed', 'p99'],
          series.filter((b) => b.ok + b.failed).map((b) => [time(b.minute), String(b.ok), String(b.failed), b.p99_ms + ' ms']), 'No requests.')),
      tablePanel('Links', ['From', 'To', 'Delivered', 'Blocked tries', 'Rejected', 'Last'],
        links.map((l) => [l.source + ' · ' + l.event, l.target + ' · ' + l.route, String(l.delivered),
          String(l.blocked_attempts), String(l.rejected), l.last_status === null ? '—' : statusCell(l.last_status)]), 'No links.'),
      tablePanel('Failures by route', ['Service', 'Route', 'Status', 'Count', 'Example trace'],
        failures.map((f) => [f.service, f.route, statusCell(f.status), String(f.count), traceButton(f.trace_id)]), 'No failures.'),
      tablePanel('Recent requests', ['Time', 'Service', 'Route', 'Tenant', 'Status', 'Trace'],
        recent.map((r) => [time(r.ts), r.service, r.route, r.tenant, statusCell(r.status), traceButton(r.trace_id)]), 'No requests.'),
      spans && tablePanel('Trace ' + form.trace.trace_id, ['At', 'Service', 'Route', 'Via', 'Status', 'Took'],
        spans.map((s) => ['+' + Math.round((s.ts - spans[0].ts) * 1000) + ' ms', s.service, s.route,
          s.link_id ? 'link ' + s.link_id : 'API call', statusCell(s.status), (s.latency_us / 1000).toFixed(2) + ' ms']),
        'No requests for this trace.', el('button', { onclick: () => { form.trace = null; refresh(); } }, 'Close')));
  },

  // The canvas needs graph plan and apply, which only the Rust server has.
  async graph() {
    let live;
    try {
      live = await api('graph-document');
    } catch (error) {
      if (error.message !== 'not found') throw error;
      return views.formGraph();
    }
    const { templates } = await api('templates');
    const { links } = await api('observe');
    const { blocks, use_cases: useCases } = await api('blocks');
    // Where the applied graph's copies run, for the topology panel.
    if (live.hosts) live.running = await api('graph-files');
    return canvasView(live, templates, links, blocks, useCases ?? []);
  },

  async formGraph() {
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
      tablePanel('First request', ['Step', 'Status', 'Open'], [
        ['Configure access', overview.tenants.length + ' tenants - check key scope', 'access'],
        ['Connect a client', routesOf(current.definition).length + ' routes - Python or cURL', 'api'],
        ['Verify a response', rows.some(r => r.status >= 200 && r.status < 300)
          ? 'Recent 2xx response' : 'No recent 2xx response', 'playground'],
        ['Inspect data', 'Look up your tenant and key', 'state'],
      ].map(([step, detail, target]) => [step, detail,
        el('button', { onclick: () => go(target) }, PAGES.find(([id]) => id === target)[1])])),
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
    const paths = routesOf(current.definition);
    const route = el('select', { 'aria-label': 'Endpoint' }, options(paths, paths[0]));
    const language = el('select', { 'aria-label': 'Language' }, options(['cURL', 'Python'], 'cURL'));
    const code = el('pre', {});
    let body;
    function renderCode() {
      const url = location.origin + '/v1/' + current.name + route.value;
      const json = JSON.stringify(body);
      code.textContent = language.value === 'Python' ? [
        'import os, urllib.request',
        'request = urllib.request.Request(' + JSON.stringify(url) + ',',
        '    data=' + JSON.stringify(json) + '.encode("utf-8"),',
        '    headers={"Authorization": "Bearer " + os.environ["TSSTUDIO_KEY"],',
        '             "Content-Type": "application/json"})',
        'with urllib.request.urlopen(request, timeout=10) as result:',
        '    print(result.read().decode())',
      ].join('\n') : 'curl ' + quote(url) +
      ' \\\n  -H "Authorization: Bearer $TSSTUDIO_KEY" \\\n  -H "Content-Type: application/json" \\\n  -d ' +
      quote(json);
    }
    const quote = (text) => "'" + text.replaceAll("'", "'\\''") + "'";
    function newSample() {
      body = sample(current.definition, route.value);
      renderCode();
    }
    route.onchange = newSample;
    language.onchange = renderCode;
    newSample();
    const connect = el('div', {},
      el('div', { class: 'bar' }, route, language, el('button', { onclick: newSample }, 'New sample')),
      el('p', { class: 'muted' }, 'Set TSSTUDIO_KEY to a scoped tenant key. Reusing a request ID replays the receipt.'),
      code, el('div', { class: 'bar' },
        el('button', { onclick: async () => {
          try { await navigator.clipboard.writeText(code.textContent); notice('Example copied.'); }
          catch { notice('Select the example to copy it manually.'); }
        } }, 'Copy example'),
        el('button', { onclick: () => {
          form = { ...form, service: current.name, route: route.value, body: JSON.stringify(body, null, 2) };
          response = null;
          go('playground');
        } }, 'Open in Playground')));
    const download = () => {
      const link = el('a', { href: URL.createObjectURL(new Blob([JSON.stringify(spec, null, 2)])), download: current.name + '.openapi.json' });
      link.click();
      setTimeout(() => URL.revokeObjectURL(link.href), 1000);
    };
    return el('div', {}, panel('Call it', connect),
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
