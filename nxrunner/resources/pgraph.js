/* ProjectGraph (nxrunner.projects.pgraph): erwartet PGRAPH = {nodes, data_url}, vis, optional hljs und marked */

var PG_THEMES = {
  light: {
    tree: '#bbbbbb', srcBg: '#ffffff', srcBorder: '#c8ccd2',
    edge: {dep: '#c97516', call: '#2f6fd8', inherit: '#1e8c4c', ext: '#a21caf', mention: '#0e7490', link: '#475569'},
    node: {
      project:  ['#1f4e79', '#10283f', '#ffffff'], package:  ['#f4d58d', '#b58d2a', '#222222'],
      module:   ['#fbeccb', '#d4a64a', '#222222'], doc:      ['#e7e7e7', '#999999', '#222222'],
      'class':  ['#c9e7c9', '#22a35a', '#1d2b1f'], method:   ['#dbe8fb', '#3b82f6', '#1b2a44'],
      'function': ['#e9ddfb', '#8b5cf6', '#2c2244']
    }
  },
  dark: {
    tree: '#555b66', srcBg: '#1d2027', srcBorder: '#3d434e',
    edge: {dep: '#f0a050', call: '#6aa6ff', inherit: '#4fd08a', ext: '#e879f9', mention: '#22d3ee', link: '#cbd5e1'},
    node: {
      project:  ['#2f6aa3', '#9cc3ea', '#ffffff'], package:  ['#5a4a1c', '#d4a64a', '#f4e3b5'],
      module:   ['#3d3420', '#b58d2a', '#f0e0bb'], doc:      ['#33363d', '#777d88', '#dde1e6'],
      'class':  ['#1f4a2f', '#3fbf73', '#d2f2dc'], method:   ['#1f3354', '#5b9bf8', '#dbe8fb'],
      'function': ['#33264f', '#a37cf7', '#e9ddfb']
    }
  }
};
var PG_SHAPE = {project: ['box', 18], package: ['box', 14], module: ['box', 13], doc: ['box', 12],
                'class': ['box', 14], method: ['ellipse', 12], 'function': ['ellipse', 12]};
var PG_EDGE = {
  dep:     {dashes: true, width: 1.5, smooth: {type: 'curvedCW', roundness: 0.15}},
  call:    {width: 1.5, smooth: {type: 'curvedCW', roundness: 0.2}},
  inherit: {width: 2, smooth: {type: 'curvedCCW', roundness: 0.2}},
  ext:     {dashes: [2, 5], width: 1.5, smooth: {type: 'curvedCCW', roundness: 0.1}},
  mention: {dashes: [8, 4, 2, 4], width: 1.2, smooth: {type: 'curvedCW', roundness: 0.1}},
  link:    {width: 1.8, smooth: {type: 'curvedCW', roundness: 0.25}}
};

var pgTheme = PG_THEMES.light;
var pgInfo = {};       // id -> Knotendaten vom Server inkl. parent, depth, open
var pgOverlays = {};   // id -> {el, w, h} fuer Quellcode-/Doku-Knoten
var pgNodes = new vis.DataSet();
var pgEdges = new vis.DataSet();
var pgNetwork = null;

/* ------------------------------------------------------------------ Theme (hell, dunkel, Dark Reader) */

function pgIsDark() {
  var h = document.documentElement;
  if (h.getAttribute('data-darkreader-scheme') === 'dark' || h.hasAttribute('data-darkreader-mode')) return true;
  if (document.querySelector('style.darkreader, meta[name="darkreader"]')) return true;
  return !!(window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches);
}

function pgNodeStyle(kind) {
  var c = pgTheme.node[kind] || pgTheme.node.doc, s = PG_SHAPE[kind] || PG_SHAPE.doc;
  return {shape: s[0], font: {color: c[2], size: s[1], face: 'sans-serif'},
          color: {background: c[0], border: c[1], highlight: {background: c[0], border: c[2]},
                  hover: {background: c[0], border: c[2]}}};
}

function pgSourceStyle() {
  return {color: {background: pgTheme.srcBg, border: pgTheme.srcBorder,
                  highlight: {background: pgTheme.srcBg, border: pgTheme.srcBorder}}};
}

function pgRefEdgeStyle(kind) {
  return Object.assign({arrows: 'to', color: {color: pgTheme.edge[kind], highlight: pgTheme.edge[kind]}}, PG_EDGE[kind]);
}

function pgApplyTheme() {
  var dark = pgIsDark();
  var theme = dark ? PG_THEMES.dark : PG_THEMES.light;
  document.documentElement.classList.toggle('pg-dark', dark);
  if (theme === pgTheme && pgNodes.length) return;
  pgTheme = theme;
  pgNodes.update(pgNodes.getIds().map(function (id) {
    var n = pgInfo[id];
    return Object.assign({id: id}, n.kind === 'source' ? pgSourceStyle() : pgNodeStyle(n.kind));
  }));
  pgEdges.update(pgEdges.get().map(function (e) {
    return e.kind ? Object.assign({id: e.id}, pgRefEdgeStyle(e.kind)) : {id: e.id, color: {color: pgTheme.tree}};
  }));
}

/* ------------------------------------------------------------------ Quellcode- und Doku-Overlays */

function pgEscape(s) {
  return String(s).replace(/[&<>"]/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; });
}

function pgRenderMarkdown(text) {
  if (!window.marked) return '<pre>' + pgEscape(text) + '</pre>';
  // eingebettetes HTML aus der Doku nur als Text anzeigen
  marked.use({renderer: {html: function (t) { return pgEscape(typeof t === 'string' ? t : t.text); }}});
  return '<div class="pg-md">' + marked.parse(text) + '</div>';
}

function pgRenderCode(text, lang) {
  if (window.hljs && lang && hljs.getLanguage(lang)) {
    return '<pre><code class="hljs">' + hljs.highlight(text, {language: lang}).value + '</code></pre>';
  }
  return '<pre>' + pgEscape(text) + '</pre>';
}

function pgCreateOverlay(n) {
  var el = document.createElement('div');
  el.className = 'pg-src';
  el.innerHTML = '<div class="pg-src-head"><button type="button" class="pg-src-close" title="Zuklappen">✕</button>' +
    pgEscape(n.title || '') + '</div><div class="pg-src-body">' +
    (n.lang === 'markdown' ? pgRenderMarkdown(n.text) : pgRenderCode(n.text, n.lang)) + '</div>';
  var parent = pgInfo[n.id] && pgInfo[n.id].parent;
  el.querySelector('.pg-src-close').onclick = function () { if (parent && pgInfo[parent] && pgInfo[parent].open) pgToggle(parent); };
  if (window.hljs) el.querySelectorAll('.pg-md pre code').forEach(function (c) { hljs.highlightElement(c); });
  el.style.visibility = 'hidden';
  document.getElementById('pgraph-overlays').appendChild(el);
  var o = {el: el, w: el.offsetWidth, h: el.offsetHeight};
  el.style.visibility = '';
  pgOverlays[n.id] = o;
  return o;
}

function pgPlaceOverlays() {
  var scale = pgNetwork.getScale();
  Object.keys(pgOverlays).forEach(function (id) {
    var o = pgOverlays[id], p = pgNetwork.canvasToDOM(pgNetwork.getPosition(id));
    o.el.style.transform = 'translate(' + (p.x - o.w * scale / 2) + 'px,' + (p.y - o.h * scale / 2) + 'px) scale(' + scale + ')';
  });
}

/* ------------------------------------------------------------------ Knoten */

function pgAdd(n, parent, anchor) {
  // anchor: Knoten, neben dem ein neuer Wurzelknoten erscheint (z.B. beim Ermitteln von Verbindungen)
  var depth = parent ? pgInfo[parent].depth + 1 : 0;
  pgInfo[n.id] = Object.assign({}, n, {parent: parent, depth: depth, open: false});
  var ref = parent || (anchor && pgInfo[anchor] ? anchor : null);
  var pos = ref ? pgNetwork.getPosition(ref) : {};
  var dist = parent ? 80 : 250;   // neue Wurzel nicht auf den Ausloeser legen
  var angle = Math.random() * 2 * Math.PI;
  var node = {id: n.id, title: n.title || n.label,
    x: pos.x === undefined ? undefined : pos.x + Math.cos(angle) * dist * (parent ? Math.random() : 1),
    y: pos.y === undefined ? undefined : pos.y + Math.sin(angle) * dist * (parent ? Math.random() : 1)};
  if (n.kind === 'source') {
    var o = pgCreateOverlay(n);
    Object.assign(node, pgSourceStyle(), {shape: 'box', label: ' ', margin: 0, font: {size: 1},
      widthConstraint: {minimum: o.w, maximum: o.w}, heightConstraint: {minimum: o.h}, title: undefined});
  } else {
    Object.assign(node, pgNodeStyle(n.kind), {label: n.label + (n.expandable ? ' ＋' : '')});
  }
  pgNodes.add(node);
  if (parent) {
    pgEdges.add({id: 'tree|' + n.id, from: parent, to: n.id, color: {color: pgTheme.tree}, width: 1,
                 length: n.kind === 'source' ? 250 : 120, smooth: false,
                 title: pgLabel(parent) + ' enthält ' + (n.kind === 'source' ? (n.lang === 'python' ? 'Quellcode' : 'Inhalt') : n.label)});
  }
}

function pgChildren(id) {
  return Object.keys(pgInfo).filter(function (k) { return pgInfo[k].parent === id; });
}

function pgRemove(id) {
  pgChildren(id).forEach(pgRemove);
  if (pgOverlays[id]) { pgOverlays[id].el.remove(); delete pgOverlays[id]; }
  delete pgInfo[id];
  pgNodes.remove(id);
  pgEdges.remove('tree|' + id);
}

function pgSetOpen(id, open) {
  var n = pgInfo[id];
  if (!n) return;
  n.open = open;
  pgNodes.update({id: id, label: n.label + (n.expandable ? (open ? ' －' : ' ＋') : '')});
}

function pgIsAncestor(a, b) {   // a ist Vorfahre von b
  for (var p = pgInfo[b] && pgInfo[b].parent; p; p = pgInfo[p] && pgInfo[p].parent) {
    if (p === a) return true;
  }
  return false;
}

/* ------------------------------------------------------------------ Linien (Abhaengigkeiten, Aufrufe, Basisklassen) */

function pgEdgeKind(n) {
  if (n.kind === 'class') return 'inherit';
  if (n.kind === 'method' || n.kind === 'function') return 'call';
  if (n.kind === 'doc') return 'mention';
  return 'dep';
}

function pgKeyIndex() {
  var idx = {};
  Object.keys(pgInfo).forEach(function (id) {
    (pgInfo[id].keys || []).forEach(function (k) { (idx[k] = idx[k] || []).push(id); });
  });
  return idx;
}

function pgResolve(idx, from, alternatives) {
  for (var i = 0; i < alternatives.length; i++) {
    var ids = (idx[alternatives[i]] || []).filter(function (t) {
      return t !== from && !pgIsAncestor(t, from) && !pgIsAncestor(from, t);
    });
    if (ids.length) {
      return ids.reduce(function (a, b) { return pgInfo[b].depth > pgInfo[a].depth ? b : a; });
    }
  }
  return null;
}

var PG_EDGE_TEXT = {dep: 'importiert / hängt ab von', call: 'ruft auf', inherit: 'erbt von', ext: 'verwendet', mention: 'erwähnt', link: 'verlinkt auf'};

function pgLabel(id) {
  return pgInfo[id] ? pgInfo[id].label : id;
}

function pgEdgeTitle(e) {
  var names = e.names.filter(function (v, i, a) { return v && v !== pgLabel(e.to) && a.indexOf(v) === i; });
  return pgLabel(e.from) + ' ' + PG_EDGE_TEXT[e.kind] + ' ' + pgLabel(e.to) +
    (names.length ? '\n' + names.slice(0, 25).join('\n') + (names.length > 25 ? '\n… (' + names.length + ')' : '') : '');
}

function pgCollectEdges(edges, idx, id, list, names, kind, prefix) {
  (list || []).forEach(function (alts, i) {
    var target = pgResolve(idx, id, alts);
    if (!target || (prefix === 'ref|x|' && edges['ref|' + id + '|' + target])) return;
    var key = prefix + id + '|' + target;
    edges[key] = edges[key] || {from: id, to: target, kind: kind, names: []};
    edges[key].names.push((names || [])[i]);
  });
}

function pgUpdateRefs() {
  var idx = pgKeyIndex();
  var edges = {};
  Object.keys(pgInfo).forEach(function (id) {
    var n = pgInfo[id];
    pgCollectEdges(edges, idx, id, n.refs, n.ref_names, pgEdgeKind(n), 'ref|');
    pgCollectEdges(edges, idx, id, n.ext, n.ext_names, 'ext', 'ref|x|');   // erweiterte Verbindungen
    pgCollectEdges(edges, idx, id, n.links, n.link_names, 'link', 'ref|l|');   // Markdown-Links
  });
  var old = pgEdges.getIds({filter: function (e) { return String(e.id).indexOf('ref|') === 0; }});
  pgEdges.remove(old.filter(function (e) { return !edges[e]; }));
  pgEdges.update(Object.keys(edges).map(function (k) {
    var e = edges[k];
    return Object.assign({id: k, from: e.from, to: e.to, kind: e.kind, title: pgEdgeTitle(e)}, pgRefEdgeStyle(e.kind));
  }));
  if (pgNetwork) pgCalm();   // neue/entfernte Linien stossen die Physik an, nach kurzer Zeit wieder anhalten
}

/* ------------------------------------------------------------------ Aktionen */

function pgToggle(id) {
  var n = pgInfo[id];
  if (!n || !n.expandable) return;
  if (n.open) {
    pgChildren(id).forEach(pgRemove);
    pgSetOpen(id, false);
    pgUpdateRefs();
    return;
  }
  pgNodes.update({id: id, label: n.label + ' …'});
  fetch(PGRAPH.data_url + '&node=' + encodeURIComponent(id)).then(function (r) { return r.json(); })
    .then(function (res) {
      if (!res.success) { alert(res.message); pgSetOpen(id, false); return; }
      if (!pgInfo[id]) return;  // inzwischen entfernt
      var added = res.nodes.filter(function (c) { return !pgInfo[c.id]; });
      added.forEach(function (c) { pgAdd(c, id); });
      pgSettle(added.map(function (c) { return c.id; }));
      pgSetOpen(id, true);
      pgUpdateRefs();
    }).catch(function (e) { alert(e); pgSetOpen(id, false); });
}

function pgHide(id) {
  var parent = pgInfo[id] && pgInfo[id].parent;
  pgRemove(id);
  if (parent && pgChildren(parent).length === 0) pgSetOpen(parent, false);
  pgUpdateRefs();
}

function pgKeepOnly(id) {
  var keep = function (k) { return k === id || pgIsAncestor(k, id) || pgIsAncestor(id, k); };
  Object.keys(pgInfo).filter(function (k) { return !keep(k); })
    .forEach(function (k) { if (pgInfo[k]) pgRemove(k); });
  pgUpdateRefs();
  pgNetwork.fit({animation: true});
}

function pgAddPath(nodes, anchor, added) {
  // nur die Knoten eines Pfads einfuegen, Eltern gelten danach als (teilweise) aufgeklappt
  var prev = null;
  nodes.forEach(function (nd) {
    if (!pgInfo[nd.id]) {
      pgAdd(nd, prev, anchor);
      added.push(nd.id);
    }
    if (prev && !pgInfo[prev].open) pgSetOpen(prev, true);
    prev = nd.id;
  });
}

var PG_CALM_MS = 3000;   // so lange darf sich der Graph nach einer Aenderung bewegen
var pgCalmTimer = null;

function pgCalm() {
  // Physik nach einer Aenderung spaetestens nach PG_CALM_MS anhalten (verhindert langes Drehen/Pendeln)
  if (pgFrozen) return;
  clearTimeout(pgCalmTimer);
  pgCalmTimer = setTimeout(function () { if (!pgFrozen) pgNetwork.stopSimulation(); }, PG_CALM_MS);
}

function pgSettle(added) {
  // neue Knoten erst im Hintergrund vorrechnen; bei Freeze nur sie anordnen, alle anderen bleiben stehen
  if (!added.length) return;
  if (!pgFrozen) {
    pgNetwork.stabilize(60);
    pgCalm();
    return;
  }
  var others = pgNodes.getIds().filter(function (k) { return added.indexOf(k) < 0 && !pgNodes.get(k).fixed; });
  pgNodes.update(others.map(function (k) { return {id: k, fixed: true}; }));
  pgNetwork.setOptions({physics: {enabled: true}});
  setTimeout(function () {
    if (!pgFrozen) return;
    pgNetwork.setOptions({physics: {enabled: false}});
    pgNodes.update(others.filter(function (k) { return pgNodes.get(k); }).map(function (k) { return {id: k, fixed: false}; }));
  }, 1500);
}

function pgFetchPaths(id, mode, emptyMsg) {
  // mode trace: verwendete Elemente aus anderen Paketen, direct: alle direkten Verweise; nur die Pfade dorthin einblenden
  var n = pgInfo[id];
  pgNodes.update({id: id, label: n.label + ' …'});
  fetch(PGRAPH.data_url + '&' + mode + '=1&node=' + encodeURIComponent(id)).then(function (r) { return r.json(); })
    .then(function (res) {
      if (!pgInfo[id]) return;
      pgSetOpen(id, n.open);
      if (!res.success) { alert(res.message); return; }
      var added = [];
      res.paths.forEach(function (p) { pgAddPath(p.nodes, id, added); });
      pgSettle(added);
      if (n.kind === 'function' || n.kind === 'method' || n.kind === 'class' || mode === 'trace') {
        n.ext = res.refs;   // Linien zu den Elementen, die keine normalen Verweise (Aufrufe/Imports) sind
        n.ext_names = res.names;
        pgNodes.update({id: id, title: (n.title || n.label) + '\nVerwendet: ' + (res.names.join(', ') || '-')});
      }
      pgUpdateRefs();
      if (!res.paths.length) alert(emptyMsg);
    }).catch(function (e) { alert(e); if (pgInfo[id]) pgSetOpen(id, n.open); });
}

function pgTrace(id) {
  pgFetchPaths(id, 'trace', 'Keine Elemente aus anderen Paketen gefunden.');
}

function pgDirect(id) {
  pgFetchPaths(id, 'direct', 'Keine Verweise auf bekannte Projekte gefunden.');
}

function pgToggleExt(id) {
  var n = pgInfo[id];
  if (n.ext) {
    delete n.ext;
    pgUpdateRefs();
    return;
  }
  fetch(PGRAPH.data_url + '&ext=1&node=' + encodeURIComponent(id)).then(function (r) { return r.json(); })
    .then(function (res) {
      if (!res.success) { alert(res.message); return; }
      if (!pgInfo[id]) return;
      n.ext = res.refs;
      n.ext_names = res.names;
      pgNodes.update({id: id, title: (n.title || n.label) + '\nVerwendet: ' + (res.names.join(', ') || '-')});
      pgUpdateRefs();
    }).catch(function (e) { alert(e); });
}

function pgTogglePin(id) {
  var fixed = !!(pgNodes.get(id).fixed);
  pgNodes.update({id: id, fixed: !fixed, borderWidth: fixed ? 1 : 3});
}

function pgRestoreRoots() {
  PGRAPH.nodes.forEach(function (n) { if (!pgInfo[n.id]) pgAdd(n, null); });
  pgUpdateRefs();
}

function pgraphCollapseAll() {
  Object.keys(pgInfo).filter(function (k) { return pgInfo[k] && pgInfo[k].depth === 0 && pgInfo[k].open; })
    .forEach(pgToggle);
}

function pgraphFit() { pgNetwork.fit({animation: true}); }

var pgFrozen = false;

function pgraphFreeze() {
  // Physik aus: Knoten bleiben stehen, lassen sich aber weiter ziehen
  pgFrozen = !pgFrozen;
  pgNetwork.setOptions({physics: {enabled: !pgFrozen}});
  var b = document.getElementById('pgraph-freeze');
  if (b) {
    b.textContent = pgFrozen ? 'Weiter' : 'Freeze';
    b.title = pgFrozen ? 'Bewegung des Graphen fortsetzen' : 'Bewegung des Graphen anhalten';
  }
}

/* ------------------------------------------------------------------ Rechtsklick-Menue */

function pgMenuItems(id) {
  if (!id) {
    return [[pgFrozen ? 'Weiter' : 'Freeze', 'Bewegung des Graphen anhalten bzw. fortsetzen', pgraphFreeze],
            ['Einpassen', 'Ganzen Graph ins Fenster einpassen', pgraphFit],
            ['Alles zu', 'Alle aufgeklappten Knoten schliessen', pgraphCollapseAll],
            ['Projekte zurückholen', 'Entfernte Projekte wieder anzeigen', pgRestoreRoots]];
  }
  var n = pgInfo[id], items = [];
  if (n.expandable) items.push([n.open ? 'Zuklappen' : 'Aufklappen', 'Unterknoten ein- oder ausblenden', function () { pgToggle(id); }]);
  items.push(['Direkte Verbindungen anzeigen', 'Alle Verweise dieses Knotens (Abhängigkeiten, Imports, Aufrufe, ' +
    'Verwendungen, Erwähnungen) samt Pfad wieder einblenden, auch wenn sie ausgeblendet waren', function () { pgDirect(id); }]);
  if (['function', 'method', 'class', 'module', 'package'].indexOf(n.kind) >= 0) {
    items.push([n.ext ? 'Erweiterte Verbindungen ausblenden' : 'Erweiterte Verbindungen anzeigen',
      'Linien zu den verwendeten Elementen (Typannotationen, Modul-Attribute, Methoden der Parametertypen), ' +
      'jeweils zum spezifischsten offenen Knoten', function () { pgToggleExt(id); }]);
    items.push(['Erweiterte Verbindungen ermitteln', 'Verwendete Elemente aus anderen Paketen suchen und nur die ' +
      'Pfade dorthin einblenden (Projekt → Package → Modul → Klasse → Methode)', function () { pgTrace(id); }]);
  }
  items.push(['Fokussieren', 'Auf diesen Knoten zoomen', function () { pgNetwork.focus(id, {scale: 1.2, animation: true}); }]);
  items.push([pgNodes.get(id).fixed ? 'Lösen' : 'Fixieren', 'Position festhalten bzw. wieder der Physik überlassen', function () { pgTogglePin(id); }]);
  items.push(['Nur diesen Zweig', 'Alles außer diesem Knoten, seinen Vorfahren und Unterknoten entfernen', function () { pgKeepOnly(id); }]);
  items.push(['Aus Ansicht entfernen', 'Knoten samt Unterknoten ausblenden (Eltern zu- und aufklappen holt ihn zurück)', function () { pgHide(id); }]);
  return items;
}

function pgCloseMenu() {
  var m = document.getElementById('pgraph-menu');
  if (m) m.remove();
}

function pgShowMenu(x, y, id) {
  pgCloseMenu();
  var m = document.createElement('div');
  m.id = 'pgraph-menu';
  if (id) m.innerHTML = '<div class="pg-menu-head">' + pgEscape(pgInfo[id].label) + '</div>';
  pgMenuItems(id).forEach(function (it) {
    var b = document.createElement('button');
    b.textContent = it[0];
    b.title = it[1];
    b.onclick = function () { pgCloseMenu(); it[2](); };
    m.appendChild(b);
  });
  m.style.left = Math.min(x, window.innerWidth - 220) + 'px';
  m.style.top = Math.min(y, window.innerHeight - 220) + 'px';
  document.body.appendChild(m);
}

function pgOnContext(e) {
  e.event.preventDefault();
  var id = pgNetwork.getNodeAt(e.pointer.DOM);
  if (id && pgInfo[id] && pgInfo[id].kind === 'source') id = pgInfo[id].parent;
  var rect = document.getElementById('pgraph').getBoundingClientRect();
  pgShowMenu(rect.left + e.pointer.DOM.x, rect.top + e.pointer.DOM.y, id && pgInfo[id] ? id : null);
}

/* ------------------------------------------------------------------ Start */

(function () {
  pgApplyTheme();
  pgNetwork = new vis.Network(document.getElementById('pgraph'), {nodes: pgNodes, edges: pgEdges}, {
    // starke Daempfung, begrenzte Geschwindigkeit und fruehe Ruhe-Schwelle: der Graph kommt schnell zum Stehen
    physics: {solver: 'forceAtlas2Based',
              forceAtlas2Based: {gravitationalConstant: -60, springLength: 120, avoidOverlap: 0.8, damping: 0.85},
              maxVelocity: 20, minVelocity: 1.5, timestep: 0.4,
              stabilization: {iterations: 150}},
    interaction: {hover: true, tooltipDelay: 300},
    nodes: {font: {face: 'sans-serif'}}
  });
  // Startprojekte auf einem Kreis verteilen, sonst liegen Projekte ohne Verbindung uebereinander
  var radius = 60 * Math.sqrt(PGRAPH.nodes.length) + 60;
  PGRAPH.nodes.forEach(function (n, i) {
    pgAdd(n, null);
    if (PGRAPH.nodes.length > 1) {
      var a = 2 * Math.PI * i / PGRAPH.nodes.length;
      pgNodes.update({id: n.id, x: Math.cos(a) * radius, y: Math.sin(a) * radius});
    }
  });
  pgUpdateRefs();
  pgNetwork.on('click', function (e) { pgCloseMenu(); if (e.nodes.length) pgToggle(e.nodes[0]); });
  pgNetwork.on('oncontext', pgOnContext);
  pgNetwork.on('dragStart', pgCloseMenu);
  pgNetwork.on('dragEnd', pgCalm);
  pgNetwork.on('afterDrawing', pgPlaceOverlays);
  document.addEventListener('keydown', function (e) { if (e.key === 'Escape') pgCloseMenu(); });
  // Dark Reader setzt seine Attribute/Styles erst nach dem Laden, OS-Theme kann wechseln
  new MutationObserver(pgApplyTheme).observe(document.documentElement, {attributes: true});
  new MutationObserver(pgApplyTheme).observe(document.head, {childList: true});
  if (window.matchMedia) window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', pgApplyTheme);
  if (PGRAPH.nodes.length === 1) pgToggle(PGRAPH.nodes[0].id);
})();
