/* Gemeinsamer Graph-Kern (nxrunner.graph.BaseGraph, z.B. ProjectGraph, DbGraph)
   Erwartet GRAPH = {nodes, data_url, config} und vis (vis-network), optional hljs und marked.
   Ein Knoten kann ueber mehrere Elternknoten sichtbar sein (owners), parent ist der erste davon. */

var GC = GRAPH.config;
var gTheme = GC.themes.light;
var gInfo = {};       // id -> Knotendaten vom Server inkl. parent, owners, depth, open, root
var gOverlays = {};   // id -> {el, w, h} fuer Quellcode-/Doku-Knoten
var gNodes = new vis.DataSet();
var gEdges = new vis.DataSet();
var gNetwork = null;
var gFrozen = false;

/* ------------------------------------------------------------------ Theme (hell, dunkel, Dark Reader) */

function gIsDark() {
  var h = document.documentElement;
  if (h.getAttribute('data-darkreader-scheme') === 'dark' || h.hasAttribute('data-darkreader-mode')) return true;
  if (document.querySelector('style.darkreader, meta[name="darkreader"]')) return true;
  return !!(window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches);
}

function gKeyColor(key) {
  // gleicher color_key -> gleicher Farbton, Helligkeit passend zum Theme: [Hintergrund, Rahmen, Schrift]
  var h = 0;
  for (var i = 0; i < key.length; i++) h = (h * 31 + key.charCodeAt(i)) % 360;
  return gTheme === GC.themes.dark ? ['hsl(' + h + ',45%,26%)', 'hsl(' + h + ',60%,60%)', '#eeeeee']
                                   : ['hsl(' + h + ',75%,86%)', 'hsl(' + h + ',55%,42%)', '#222222'];
}

function gNodeStyle(kind, colorKey) {
  var c = colorKey ? gKeyColor(colorKey) : (gTheme.node[kind] || gTheme.node[GC.default_kind] || ['#e7e7e7', '#999999', '#222222']);
  var s = GC.shapes[kind] || GC.shapes[GC.default_kind] || ['box', 13];
  return {shape: s[0], font: {color: c[2], size: s[1], face: 'sans-serif'},
          color: {background: c[0], border: c[1], highlight: {background: c[0], border: c[2]},
                  hover: {background: c[0], border: c[2]}}};
}

function gSourceStyle() {
  return {color: {background: gTheme.src_bg, border: gTheme.src_border,
                  highlight: {background: gTheme.src_bg, border: gTheme.src_border}}};
}

function gRefEdgeStyle(kind) {
  var c = gTheme.edge[kind] || gTheme.tree;
  return Object.assign({arrows: 'to', color: {color: c, highlight: c}}, GC.edges[kind]);
}

function gRenderLegend() {
  var el = document.getElementById('graph-legend');
  if (!el) return;
  el.innerHTML = [gEscape(GC.legend_intro)].concat(GC.legend.map(function (l) {
    return '<span style="color:' + (gTheme.edge[l[0]] || 'inherit') + '">' + gEscape(l[1]) + '</span>';
  })).join(' · ');
}

function gApplyTheme() {
  var dark = gIsDark();
  var theme = dark ? GC.themes.dark : GC.themes.light;
  document.documentElement.classList.toggle('g-dark', dark);
  if (theme === gTheme && gNodes.length) return;
  gTheme = theme;
  gRenderLegend();
  gNodes.update(gNodes.getIds().map(function (id) {
    var n = gInfo[id];
    return Object.assign({id: id}, n.kind === 'source' ? gSourceStyle() : gNodeStyle(n.kind, n.color_key));
  }));
  gEdges.update(gEdges.get().map(function (e) {
    return e.kind ? Object.assign({id: e.id}, gRefEdgeStyle(e.kind)) : {id: e.id, color: {color: gTheme.tree}};
  }));
}

/* ------------------------------------------------------------------ Quellcode- und Doku-Overlays */

function gEscape(s) {
  return String(s).replace(/[&<>"]/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; });
}

function gRenderMarkdown(text) {
  if (!window.marked) return '<pre>' + gEscape(text) + '</pre>';
  // eingebettetes HTML aus der Doku nur als Text anzeigen
  marked.use({renderer: {html: function (t) { return gEscape(typeof t === 'string' ? t : t.text); }}});
  return '<div class="g-md">' + marked.parse(text) + '</div>';
}

function gRenderCode(text, lang) {
  if (window.hljs && lang && hljs.getLanguage(lang)) {
    return '<pre><code class="hljs">' + hljs.highlight(text, {language: lang}).value + '</code></pre>';
  }
  return '<pre>' + gEscape(text) + '</pre>';
}

function gCreateOverlay(n, parent) {
  var el = document.createElement('div');
  el.className = 'g-src';
  el.innerHTML = '<div class="g-src-head"><button type="button" class="g-src-close" title="Zuklappen">✕</button>' +
    gEscape(n.title || '') + '</div><div class="g-src-body">' +
    (n.lang === 'markdown' ? gRenderMarkdown(n.text) : gRenderCode(n.text, n.lang)) + '</div>';
  el.querySelector('.g-src-close').onclick = function () { if (parent && gInfo[parent] && gInfo[parent].open) gToggle(parent); };
  if (window.hljs) el.querySelectorAll('.g-md pre code').forEach(function (c) { hljs.highlightElement(c); });
  el.style.visibility = 'hidden';
  document.getElementById('graph-overlays').appendChild(el);
  var o = {el: el, w: el.offsetWidth, h: el.offsetHeight};
  el.style.visibility = '';
  gOverlays[n.id] = o;
  return o;
}

function gPlaceOverlays() {
  var scale = gNetwork.getScale();
  Object.keys(gOverlays).forEach(function (id) {
    var o = gOverlays[id], p = gNetwork.canvasToDOM(gNetwork.getPosition(id));
    o.el.style.transform = 'translate(' + (p.x - o.w * scale / 2) + 'px,' + (p.y - o.h * scale / 2) + 'px) scale(' + scale + ')';
  });
}

/* ------------------------------------------------------------------ Knoten */

function gAdd(n, parent, anchor) {
  // anchor: Knoten, neben dem ein neuer Wurzelknoten erscheint (z.B. beim Ermitteln von Verbindungen)
  // :return: true, wenn der Knoten neu ist; ein vorhandener bekommt nur den weiteren Elternknoten
  if (gInfo[n.id]) {
    if (parent && !gInfo[n.id].owners[parent]) {
      gInfo[n.id].owners[parent] = true;
      gAddTreeEdge(parent, n);
    }
    return false;
  }
  var owners = {};
  if (parent) owners[parent] = true;
  gInfo[n.id] = Object.assign({}, n, {parent: parent, owners: owners, depth: parent ? gInfo[parent].depth + 1 : 0, open: false});
  var ref = parent || (anchor && gInfo[anchor] ? anchor : null);
  var pos = ref ? gNetwork.getPosition(ref) : {};
  var dist = parent ? 80 : 250;   // neue Wurzel nicht auf den Ausloeser legen
  var angle = Math.random() * 2 * Math.PI;
  var node = {id: n.id, title: n.title || n.label,
    x: pos.x === undefined ? undefined : pos.x + Math.cos(angle) * dist * (parent ? Math.random() : 1),
    y: pos.y === undefined ? undefined : pos.y + Math.sin(angle) * dist * (parent ? Math.random() : 1)};
  if (n.kind === 'source') {
    var o = gCreateOverlay(n, parent);
    Object.assign(node, gSourceStyle(), {shape: 'box', label: ' ', margin: 0, font: {size: 1},
      widthConstraint: {minimum: o.w, maximum: o.w}, heightConstraint: {minimum: o.h}, title: undefined});
  } else {
    Object.assign(node, gNodeStyle(n.kind, n.color_key), {label: n.label + (n.expandable ? ' ＋' : '')});
  }
  gNodes.add(node);
  if (parent) gAddTreeEdge(parent, n);
  return true;
}

function gAddTreeEdge(parent, n) {
  // Kante zum Elternknoten, edge.reverse: vom Kind zum Elternknoten, edge.label: Beschriftung
  var e = n.edge || {}, id = 'tree|' + parent + '|' + n.id;
  if (gEdges.get(id)) return;
  var text = n.kind === 'source' ? (n.lang === 'python' ? 'Quellcode' : 'Inhalt') : n.label;
  gEdges.add({id: id, from: e.reverse ? n.id : parent, to: e.reverse ? parent : n.id, color: {color: gTheme.tree},
              width: 1, length: n.kind === 'source' ? 250 : 120, smooth: false,
              label: e.label || undefined, arrows: e.label ? 'to' : undefined, font: {size: 11, align: 'middle'},
              title: e.label ? e.label : gLabel(parent) + ' enthält ' + text});
}

function gChildren(id) {
  return Object.keys(gInfo).filter(function (k) { return gInfo[k].owners[id]; });
}

function gRemove(id) {
  // Knoten entfernen; Kinder, die dadurch keinen Elternknoten mehr haben, ebenfalls
  if (!gInfo[id]) return;
  delete gInfo[id];
  if (gOverlays[id]) { gOverlays[id].el.remove(); delete gOverlays[id]; }
  gNodes.remove(id);
  gEdges.remove(gEdges.getIds({filter: function (e) { return e.from === id || e.to === id; }}));
  Object.keys(gInfo).forEach(function (k) { gDropOwner(k, id); });
}

function gDropOwner(k, owner) {
  var c = gInfo[k];
  if (!c || !c.owners[owner]) return;
  delete c.owners[owner];
  gEdges.remove('tree|' + owner + '|' + k);
  var rest = Object.keys(c.owners);
  if (!rest.length && !c.root) { gRemove(k); return; }
  if (c.parent === owner) c.parent = rest.length ? rest[0] : null;
}

function gSetOpen(id, open) {
  var n = gInfo[id];
  if (!n) return;
  n.open = open;
  gNodes.update({id: id, label: n.label + (n.expandable ? (open ? ' －' : ' ＋') : '')});
}

function gIsAncestor(a, b) {   // a ist Vorfahre von b (ueber den ersten Elternknoten)
  var seen = {};
  for (var p = gInfo[b] && gInfo[b].parent; p && !seen[p]; p = gInfo[p] && gInfo[p].parent) {
    if (p === a) return true;
    seen[p] = true;
  }
  return false;
}

function gLabel(id) {
  return gInfo[id] ? String(gInfo[id].label).split('\n')[0] : id;
}

/* ------------------------------------------------------------------ Verbindungen zwischen sichtbaren Knoten */

function gEdgeKind(n) {
  return GC.edge_kinds[n.kind] || GC.edge_kinds['*'];
}

function gKeyIndex() {
  var idx = {};
  Object.keys(gInfo).forEach(function (id) {
    (gInfo[id].keys || [id]).forEach(function (k) { (idx[k] = idx[k] || []).push(id); });
  });
  return idx;
}

function gResolve(idx, from, alternatives) {
  // spezifischster (tiefster) sichtbarer Knoten zur ersten passenden Alternative
  for (var i = 0; i < alternatives.length; i++) {
    var ids = (idx[alternatives[i]] || []).filter(function (t) {
      return t !== from && (GC.ref_ancestors || (!gIsAncestor(t, from) && !gIsAncestor(from, t)));
    });
    if (ids.length) {
      return ids.reduce(function (a, b) { return gInfo[b].depth > gInfo[a].depth ? b : a; });
    }
  }
  return null;
}

function gEdgeTitle(e) {
  var names = e.names.filter(function (v, i, a) { return v && v !== gLabel(e.to) && a.indexOf(v) === i; });
  return gLabel(e.from) + ' ' + (GC.edge_text[e.kind] || '→') + ' ' + gLabel(e.to) +
    (names.length ? '\n' + names.slice(0, 25).join('\n') + (names.length > 25 ? '\n… (' + names.length + ')' : '') : '');
}

function gUndirected(kind) {
  // Kantenart ohne Pfeil (arrows: ''): A-B und B-A sind dieselbe Linie
  return !!(GC.edges[kind] && GC.edges[kind].arrows === '');
}

function gCollectEdges(edges, idx, id, list, names, kind, prefix) {
  (list || []).forEach(function (alts, i) {
    var target = gResolve(idx, id, alts);
    if (!target || (prefix === 'ref|x|' && edges['ref|' + id + '|' + target])) return;
    var pair = gUndirected(kind) && target < id ? [target, id] : [id, target];
    var key = prefix + pair[0] + '|' + pair[1];
    edges[key] = edges[key] || {from: id, to: target, kind: kind, names: []};
    edges[key].names.push((names || [])[i]);
  });
}

function gUpdateRefs() {
  var idx = gKeyIndex(), edges = {};
  Object.keys(gInfo).forEach(function (id) {
    var n = gInfo[id];
    gCollectEdges(edges, idx, id, n.refs, n.ref_names, gEdgeKind(n), 'ref|');
    gCollectEdges(edges, idx, id, n.ext, n.ext_names, 'ext', 'ref|x|');     // erweiterte Verbindungen
    gCollectEdges(edges, idx, id, n.links, n.link_names, 'link', 'ref|l|');  // Links (z.B. Markdown)
  });
  var old = gEdges.getIds({filter: function (e) { return String(e.id).indexOf('ref|') === 0; }});
  gEdges.remove(old.filter(function (e) { return !edges[e]; }));
  gEdges.update(Object.keys(edges).map(function (k) {
    var e = edges[k], label = GC.edge_labels ? e.names.filter(function (v, i, a) { return v && a.indexOf(v) === i; }).join(', ') : '';
    return Object.assign({id: k, from: e.from, to: e.to, kind: e.kind, title: gEdgeTitle(e), label: label || undefined},
                         gRefEdgeStyle(e.kind));
  }));
  gHideCoveredTreeEdges(edges);
  if (gNetwork) gCalm();   // neue/entfernte Linien stossen die Physik an, nach kurzer Zeit wieder anhalten
}

function gHideCoveredTreeEdges(edges) {
  // Kante zum Elternknoten ausblenden, wenn eine Verbindung dieselben Knoten verbindet (keine doppelten Linien)
  var pairs = {};
  Object.keys(edges).forEach(function (k) { pairs[edges[k].from + '\n' + edges[k].to] = pairs[edges[k].to + '\n' + edges[k].from] = true; });
  gEdges.update(gEdges.get({filter: function (e) { return String(e.id).indexOf('tree|') === 0; }}).map(function (e) {
    return {id: e.id, hidden: !!pairs[e.from + '\n' + e.to]};
  }));
}

/* ------------------------------------------------------------------ Aktionen */

function gToggle(id) {
  var n = gInfo[id];
  if (!n || !n.expandable) return;
  if (n.open) {
    gChildren(id).forEach(function (k) { gDropOwner(k, id); });
    gSetOpen(id, false);
    gUpdateRefs();
    return;
  }
  gNodes.update({id: id, label: n.label + ' …'});
  fetch(GRAPH.data_url + '&node=' + encodeURIComponent(id)).then(function (r) { return r.json(); })
    .then(function (res) {
      if (!res.success) { alert(res.message); gSetOpen(id, false); return; }
      if (!gInfo[id]) return;  // inzwischen entfernt
      var added = res.nodes.filter(function (c) { return gAdd(c, id); }).map(function (c) { return c.id; });
      gSettle(added);
      gSetOpen(id, true);
      gUpdateRefs();
    }).catch(function (e) { alert(e); gSetOpen(id, false); });
}

function gHide(id) {
  var parent = gInfo[id] && gInfo[id].parent;
  gRemove(id);
  if (parent && gInfo[parent] && gChildren(parent).length === 0) gSetOpen(parent, false);
  gUpdateRefs();
}

function gKeepOnly(id) {
  var keep = function (k) { return k === id || gIsAncestor(k, id) || gIsAncestor(id, k); };
  Object.keys(gInfo).filter(function (k) { return !keep(k); })
    .forEach(function (k) { if (gInfo[k]) gRemove(k); });
  gUpdateRefs();
  gNetwork.fit({animation: true});
}

function gAddPath(nodes, anchor, added) {
  // nur die Knoten eines Pfads einfuegen, Eltern gelten danach als (teilweise) aufgeklappt
  var prev = null;
  nodes.forEach(function (nd) {
    if (gAdd(nd, prev, anchor)) added.push(nd.id);
    if (prev && !gInfo[prev].open) gSetOpen(prev, true);
    prev = nd.id;
  });
}

var G_CALM_MS = 3000;   // so lange darf sich der Graph nach einer Aenderung bewegen
var gCalmTimer = null;

function gCalm() {
  // Physik nach einer Aenderung spaetestens nach G_CALM_MS anhalten (verhindert langes Drehen/Pendeln)
  if (gFrozen) return;
  clearTimeout(gCalmTimer);
  gCalmTimer = setTimeout(function () { if (!gFrozen) gNetwork.stopSimulation(); }, G_CALM_MS);
}

function gSettle(added) {
  // neue Knoten erst im Hintergrund vorrechnen; bei Freeze nur sie anordnen, alle anderen bleiben stehen
  if (!added.length) return;
  if (!gFrozen) {
    gNetwork.stabilize(60);
    gCalm();
    return;
  }
  var others = gNodes.getIds().filter(function (k) { return added.indexOf(k) < 0 && !gNodes.get(k).fixed; });
  gNodes.update(others.map(function (k) { return {id: k, fixed: true}; }));
  gNetwork.setOptions({physics: {enabled: true}});
  setTimeout(function () {
    if (!gFrozen) return;
    gNetwork.setOptions({physics: {enabled: false}});
    gNodes.update(others.filter(function (k) { return gNodes.get(k); }).map(function (k) { return {id: k, fixed: false}; }));
  }, 1500);
}

/* ------------------------------------------------------------------ Aktionen mit Serverabfrage (GC.actions) */

function gSetExt(n, res) {
  n.ext = res.refs;   // Linien zu den Elementen, die keine normalen Verweise sind
  n.ext_names = res.names;
  gNodes.update({id: n.id, title: (n.title || n.label) + '\nVerwendet: ' + (res.names.join(', ') || '-')});
}

function gFetchPaths(id, action) {
  // nur die Pfade zu den gefundenen Elementen einblenden (z.B. mode direct, trace)
  var n = gInfo[id];
  gNodes.update({id: id, label: n.label + ' …'});
  fetch(GRAPH.data_url + '&' + action.mode + '=1&node=' + encodeURIComponent(id)).then(function (r) { return r.json(); })
    .then(function (res) {
      if (!gInfo[id]) return;
      gSetOpen(id, n.open);
      if (!res.success) { alert(res.message); return; }
      var added = [];
      (res.paths || []).forEach(function (p) { gAddPath(p.nodes, id, added); });
      gSettle(added);
      var ext = action.sets_ext;
      if (ext === true || (ext && ext.indexOf(n.kind) >= 0)) gSetExt(n, res);
      gUpdateRefs();
      if (!(res.paths || []).length && action.empty) alert(action.empty);
    }).catch(function (e) { alert(e); if (gInfo[id]) gSetOpen(id, n.open); });
}

function gToggleExt(id) {
  var n = gInfo[id];
  if (n.ext) {
    delete n.ext;
    gUpdateRefs();
    return;
  }
  fetch(GRAPH.data_url + '&ext=1&node=' + encodeURIComponent(id)).then(function (r) { return r.json(); })
    .then(function (res) {
      if (!res.success) { alert(res.message); return; }
      if (!gInfo[id]) return;
      gSetExt(n, res);
      gUpdateRefs();
    }).catch(function (e) { alert(e); });
}

function gRunAction(id, action) {
  if (action.mode === 'ext') gToggleExt(id); else gFetchPaths(id, action);
}

/* ------------------------------------------------------------------ Toolbar */

function gTogglePin(id) {
  var fixed = !!(gNodes.get(id).fixed);
  gNodes.update({id: id, fixed: !fixed, borderWidth: fixed ? 1 : 3});
}

function gRestoreRoots() {
  GRAPH.nodes.forEach(function (n) { if (!gInfo[n.id] && gAdd(n, null)) gInfo[n.id].root = true; });
  gUpdateRefs();
}

function graphCollapseAll() {
  Object.keys(gInfo).filter(function (k) { return gInfo[k] && gInfo[k].root && gInfo[k].open; }).forEach(gToggle);
}

function graphFit() { gNetwork.fit({animation: true}); }

function graphFreeze() {
  // Physik aus: Knoten bleiben stehen, lassen sich aber weiter ziehen
  gFrozen = !gFrozen;
  gNetwork.setOptions({physics: {enabled: !gFrozen}});
  var b = document.getElementById('graph-freeze');
  if (b) {
    b.textContent = gFrozen ? 'Weiter' : 'Freeze';
    b.title = gFrozen ? 'Bewegung des Graphen fortsetzen' : 'Bewegung des Graphen anhalten';
  }
}

/* ------------------------------------------------------------------ Detailansicht (Knoten mit values) */

function gShowDetail(id) {
  var el = document.getElementById('graph-detail'), n = id && gInfo[id];
  if (!el) return;
  if (!n || !n.values) { el.style.display = 'none'; return; }
  var rows = Object.keys(n.values).map(function (k) {
    var v = n.values[k];
    return '<tr><th>' + gEscape(k) + '</th>' + (v === null ? '<td class="g-null">NULL</td>' : '<td>' + gEscape(v) + '</td>') + '</tr>';
  }).join('');
  el.innerHTML = '<div class="g-detail-head">' + gEscape(n.table || gLabel(id)) + '</div><table>' + rows + '</table>';
  el.style.display = 'block';
}

/* ------------------------------------------------------------------ Rechtsklick-Menue */

function gMenuItems(id) {
  if (!id) {
    return [[gFrozen ? 'Weiter' : 'Freeze', 'Bewegung des Graphen anhalten bzw. fortsetzen', graphFreeze],
            ['Einpassen', 'Ganzen Graph ins Fenster einpassen', graphFit],
            ['Alles zu', 'Alle aufgeklappten Knoten schliessen', graphCollapseAll],
            [GC.roots_label, 'Entfernte Startknoten wieder anzeigen', gRestoreRoots]];
  }
  var n = gInfo[id], items = [];
  if (n.expandable) items.push([n.open ? 'Zuklappen' : 'Aufklappen', 'Unterknoten ein- oder ausblenden', function () { gToggle(id); }]);
  GC.actions.forEach(function (a) {
    if (a.kinds && a.kinds.indexOf(n.kind) < 0) return;
    var label = a.mode === 'ext' && n.ext && a.label_on ? a.label_on : a.label;
    items.push([label, a.hint || '', function () { gRunAction(id, a); }]);
  });
  items.push(['Fokussieren', 'Auf diesen Knoten zoomen', function () { gNetwork.focus(id, {scale: 1.2, animation: true}); }]);
  items.push([gNodes.get(id).fixed ? 'Lösen' : 'Fixieren', 'Position festhalten bzw. wieder der Physik überlassen', function () { gTogglePin(id); }]);
  items.push(['Nur diesen Zweig', 'Alles außer diesem Knoten, seinen Vorfahren und Unterknoten entfernen', function () { gKeepOnly(id); }]);
  items.push(['Aus Ansicht entfernen', 'Knoten samt Unterknoten ausblenden (Eltern zu- und aufklappen holt ihn zurück)', function () { gHide(id); }]);
  return items;
}

function gCloseMenu() {
  var m = document.getElementById('graph-menu');
  if (m) m.remove();
}

function gShowMenu(x, y, id) {
  gCloseMenu();
  var m = document.createElement('div');
  m.id = 'graph-menu';
  if (id) m.innerHTML = '<div class="g-menu-head">' + gEscape(gLabel(id)) + '</div>';
  gMenuItems(id).forEach(function (it) {
    var b = document.createElement('button');
    b.textContent = it[0];
    b.title = it[1];
    b.onclick = function () { gCloseMenu(); it[2](); };
    m.appendChild(b);
  });
  m.style.left = Math.min(x, window.innerWidth - 220) + 'px';
  m.style.top = Math.min(y, window.innerHeight - 220) + 'px';
  document.body.appendChild(m);
}

function gOnContext(e) {
  e.event.preventDefault();
  var id = gNetwork.getNodeAt(e.pointer.DOM);
  if (id && gInfo[id] && gInfo[id].kind === 'source') id = gInfo[id].parent;
  var rect = document.getElementById('graph').getBoundingClientRect();
  gShowMenu(rect.left + e.pointer.DOM.x, rect.top + e.pointer.DOM.y, id && gInfo[id] ? id : null);
}

/* ------------------------------------------------------------------ Start */

function gAddRoots() {
  // Startknoten auf einem Kreis verteilen, sonst liegen Knoten ohne Verbindung uebereinander
  var radius = 60 * Math.sqrt(GRAPH.nodes.length) + 60;
  GRAPH.nodes.forEach(function (n, i) {
    if (gAdd(n, null)) gInfo[n.id].root = true;
    if (GRAPH.nodes.length > 1) {
      var a = 2 * Math.PI * i / GRAPH.nodes.length;
      gNodes.update({id: n.id, x: Math.cos(a) * radius, y: Math.sin(a) * radius});
    }
  });
}

(function () {
  gApplyTheme();
  gRenderLegend();
  gNetwork = new vis.Network(document.getElementById('graph'), {nodes: gNodes, edges: gEdges}, {
    // starke Daempfung, begrenzte Geschwindigkeit und fruehe Ruhe-Schwelle: der Graph kommt schnell zum Stehen
    physics: {solver: 'forceAtlas2Based',
              forceAtlas2Based: {gravitationalConstant: -60, springLength: 120, avoidOverlap: 0.8, damping: 0.85},
              maxVelocity: 20, minVelocity: 1.5, timestep: 0.4,
              stabilization: {iterations: 150}},
    interaction: {hover: true, tooltipDelay: 300},
    nodes: {font: {face: 'sans-serif'}}
  });
  gAddRoots();
  gUpdateRefs();
  gNetwork.on('click', function (e) {
    gCloseMenu();
    gShowDetail(e.nodes.length ? e.nodes[0] : null);
    if (e.nodes.length) gToggle(e.nodes[0]);
  });
  gNetwork.on('oncontext', gOnContext);
  gNetwork.on('dragStart', gCloseMenu);
  gNetwork.on('dragEnd', gCalm);
  gNetwork.on('afterDrawing', gPlaceOverlays);
  document.addEventListener('keydown', function (e) { if (e.key === 'Escape') gCloseMenu(); });
  // Dark Reader setzt seine Attribute/Styles erst nach dem Laden, OS-Theme kann wechseln
  new MutationObserver(gApplyTheme).observe(document.documentElement, {attributes: true});
  new MutationObserver(gApplyTheme).observe(document.head, {childList: true});
  if (window.matchMedia) window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', gApplyTheme);
  if (GRAPH.nodes.length === 1) { gShowDetail(GRAPH.nodes[0].id); gToggle(GRAPH.nodes[0].id); }
})();
