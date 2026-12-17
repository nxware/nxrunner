"""
ProjectGraph: aufklappbarer Graph ueber die Projekte aus nweb.json:repos

    Config (runners):
        pgraph: nxrunner.projects:ProjectGraph

Seite graph (?type=pgraph&pgraph=graph, optional &project=<name>, alt: &pgraph=pgraph) zeigt einen Graph ueber das
ganze Browserfenster (nxrunner.graph.BaseGraph, Verhalten in resources/graph.js):

    Projekt  -> Doku (README, docs/*.md) und Python-Packages
    Package  -> direkte Unterpackages und Module (dazu Klassen/Funktionen der __init__.py)
    Modul    -> Klassen und Funktionen
    Klasse   -> Methoden
    Methode  -> Quellcode

Ein Klick klappt einen Knoten auf bzw. zu, Rechtsklick oeffnet ein Menue (u.a. Knoten aus der Ansicht
entfernen, nur einen Zweig behalten, fixieren). Quellcode mit Syntax-Highlighting (highlight.js), Markdown
gerendert (marked). Hell/Dunkel folgt dem System bzw. Dark Reader (resources/graph.js, graph.css). Linien zwischen offenen Knoten zeigen:
    gestrichelt orange: Abhaengigkeiten (pyproject.toml, requirements.txt, nweb.ini depends, imports der Packages)
    blau:               Aufrufe (self.methode(), funktion(), Klasse()) aus dem AST
    gruen:              Basisklassen

Die Kinder eines Knotens liefert die Seite graph_data (&node=<id>) als JSON.
"""
import ast
import builtins
import functools
import os
import posixpath
import re
import sys
import urllib.parse

from nwebclient import base
from nwebclient import util as u
from nwebclient import web as w

from nxrunner.graph import BaseGraph, VIS_NETWORK, HIGHLIGHT_JS, MARKED_JS
from nxrunner.projects import pgraph_refs as refs


SKIP_DIRS = {'build', 'dist', '__pycache__', '.git', '.venv', 'venv', 'node_modules', '.tox', 'tests', 'test'}
MAX_DOCS = 40
DOC_EXTENSIONS = ('.md', '.rst', '.txt')
MAX_SOURCE_LINES = 120
MAX_DOC_LINES = 250

BUILTINS = set(dir(builtins))
STDLIB = set(getattr(sys, 'stdlib_module_names', ())) | {'__future__'}


def read_text(file: str) -> str:
    with open(file, encoding='utf-8', errors='replace') as f:
        return f.read()


def norm(name: str) -> str:
    """ Paketname vergleichbar machen: klein, - und . bleiben, - wird _ """
    return str(name).strip().lower().replace('-', '_')


def req_name(line: str):
    """ Paketname aus einer Anforderung wie 'requests>=2.0; python_version>"3"' """
    m = re.match(r'\s*([A-Za-z0-9][A-Za-z0-9_.\-]*)', line)
    return norm(m.group(1)) if m and not line.strip().startswith('#') else None


def read_toml(path: str) -> dict:
    file = os.path.join(path, 'pyproject.toml')
    if not os.path.isfile(file):
        return {}
    try:
        import tomllib as tl
    except ImportError:
        import tomli as tl
    try:
        with open(file, 'rb') as f:
            return tl.load(f)
    except Exception:
        return {}


def ini_depends(path: str) -> list:
    """ depends = a, b aus der nweb.ini """
    file = os.path.join(path, 'nweb.ini')
    if not os.path.isfile(file):
        return []
    m = re.search(r'^\s*depends\s*[=:]\s*(.*)$', read_text(file), re.MULTILINE)
    return [norm(d) for d in m.group(1).split(',') if d.strip()] if m else []


def project_deps(path: str) -> list:
    """ Abhaengigkeiten eines Projekts aus pyproject.toml, requirements.txt und nweb.ini """
    res = []
    project = read_toml(path).get('project', {})
    for line in project.get('dependencies', []) if isinstance(project, dict) else []:
        res.append(req_name(line))
    req = os.path.join(path, 'requirements.txt')
    if os.path.isfile(req):
        res.extend(req_name(line) for line in read_text(req).splitlines())
    res.extend(ini_depends(path))
    return sorted({d for d in res if d})


def is_package(path: str) -> bool:
    return os.path.isfile(os.path.join(path, '__init__.py'))


def sub_packages(path: str) -> list:
    """ Namen der Unterverzeichnisse mit __init__.py """
    try:
        names = sorted(os.listdir(path))
    except OSError:
        return []
    return [n for n in names if n not in SKIP_DIRS and not n.startswith('.') and is_package(os.path.join(path, n))]


def top_packages(path: str) -> list:
    """ [(name, rel_dir)] der Top-Level-Packages im Projekt oder in src/ """
    res = [(n, n) for n in sub_packages(path)]
    if os.path.isdir(os.path.join(path, 'src')):
        res += [(n, 'src/' + n) for n in sub_packages(os.path.join(path, 'src'))]
    return res


def doc_files(path: str) -> list:
    """ README* und docs/**/*.md relativ zum Projekt """
    res = [n for n in sorted(os.listdir(path)) if n.lower().startswith('readme')] if os.path.isdir(path) else []
    docs = os.path.join(path, 'docs')
    for root, dirs, files in os.walk(docs):
        dirs[:] = [d for d in sorted(dirs) if d not in SKIP_DIRS and not d.startswith('.')]
        for f in sorted(files):
            if f.lower().endswith(DOC_EXTENSIONS):
                res.append(os.path.relpath(os.path.join(root, f), path).replace('\\', '/'))
    return res[:MAX_DOCS]


@functools.lru_cache(maxsize=512)
def _parse(file: str, mtime: float):
    text = read_text(file)
    return text, ast.parse(text, filename=file)


def parse(file: str):
    """ (quelltext, ast.Module) einer Datei, gecacht bis zur naechsten Aenderung, None bei Syntaxfehlern """
    try:
        return _parse(file, os.path.getmtime(file))
    except (OSError, SyntaxError, ValueError, UnicodeDecodeError):
        return None


def imports(tree: ast.Module, package: str) -> set:
    """ importierte Module (absolut, relative Imports gegen package aufgeloest) """
    res = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            res.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                parts = package.split('.')
                module = '.'.join(parts[:len(parts) - node.level + 1]) + ('.' + node.module if node.module else '')
            elif node.module:
                module = node.module
            else:
                continue
            # from a import b: b kann ein Modul sein (a.b), der Graph nimmt den spezifischsten offenen Knoten
            res.update(module + '.' + a.name for a in node.names if a.name != '*')
            if any(a.name == '*' for a in node.names):
                res.add(module)
    return res


def calls(func: ast.AST) -> set:
    """ Aufrufe in einer Funktion: 'name' fuer name(), 'self.name' fuer self.name() / cls.name() """
    res = set()
    for node in ast.walk(func):
        if not isinstance(node, ast.Call):
            continue
        f = node.func
        if isinstance(f, ast.Name):
            if f.id not in BUILTINS:
                res.add(f.id)
        elif isinstance(f, ast.Attribute) and isinstance(f.value, ast.Name) and f.value.id in ('self', 'cls'):
            res.add('self.' + f.attr)
        elif isinstance(f, ast.Attribute) and isinstance(f.value, ast.Call) and getattr(f.value.func, 'id', '') == 'super':
            res.add('self.' + f.attr)
    return res


def base_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ''


def first_doc_line(node: ast.AST) -> str:
    doc = ast.get_docstring(node) or ''
    return doc.strip().splitlines()[0] if doc.strip() else ''


def dotted_refs(name: str) -> list:
    """ 'a.b.c' -> ['pkg:a.b.c', 'pkg:a.b', 'pkg:a'] (spezifischster sichtbarer Knoten gewinnt) """
    parts = norm(name).split('.')
    return ['pkg:' + '.'.join(parts[:i]) for i in range(len(parts), 0, -1)]


# qualifizierte Namen in Doku-Texten: nwebclient.base.Page, nxrunner.projects:Deployments (nicht Teil eines Pfads)
QUAL_RE = re.compile(r'(?<![\w./\\-])([A-Za-z_]\w*(?:[.:][A-Za-z_]\w*)+)')


def doc_mentions(text: str, tops: set) -> list:
    """ qualifizierte Namen im Text, deren erster Teil ein bekanntes Top-Level-Paket ist (':' wird zu '.') """
    res = set()
    for m in QUAL_RE.finditer(text):
        name = m.group(1).replace(':', '.')
        if name.split('.')[0] in tops:
            res.add(name)
    return sorted(res)


# Markdown-Links: [text](ziel "titel") und Referenzen [name]: ziel
MD_LINK_RE = re.compile(r'\[[^\]]*\]\(\s*<?([^)\s>]+)>?(?:\s+["\'][^)]*["\'])?\s*\)|^\s{0,3}\[[^\]]+\]:\s*<?(\S+?)>?\s*$',
                        re.MULTILINE)


def md_link_targets(text: str, rel: str, root: str) -> list:
    """ Ziele der lokalen Links einer Doku-Datei, relativ zum Projekt (nur vorhandene Dateien/Verzeichnisse) """
    base_dir = posixpath.dirname(rel)
    res = set()
    for m in MD_LINK_RE.finditer(text):
        target = m.group(1) or m.group(2) or ''
        if '://' in target or target.startswith(('mailto:', '#')):
            continue
        target = urllib.parse.unquote(target.split('#')[0].split('?')[0])
        if not target:
            continue
        path = posixpath.normpath(target.lstrip('/') if target.startswith('/') else posixpath.join(base_dir, target))
        if path.startswith('..') or path == rel or not os.path.exists(os.path.join(root, path)):
            continue
        # nur Ziele, fuer die es Knoten gibt: Doku-Dateien, Module, Packages (keine Bilder o.ae.)
        if path.lower().endswith(DOC_EXTENSIONS + ('.py',)) or is_package(os.path.join(root, path)):
            res.add(path)
    return sorted(res)


class ProjectGraph(BaseGraph):
    """
    Aufklappbarer Graph ueber Projekte, Packages, Klassen und Methoden (AST) mit Abhaengigkeiten und Aufrufen.
    """

    TITLE = "Project Graph"
    SCRIPTS = (VIS_NETWORK, HIGHLIGHT_JS, MARKED_JS)
    THEMES = {
        'light': {'tree': '#bbbbbb', 'src_bg': '#ffffff', 'src_border': '#c8ccd2',
                  'edge': {'dep': '#c97516', 'call': '#2f6fd8', 'inherit': '#1e8c4c', 'ext': '#a21caf',
                           'mention': '#0e7490', 'link': '#475569'},
                  'node': {'project': ['#1f4e79', '#10283f', '#ffffff'], 'package': ['#f4d58d', '#b58d2a', '#222222'],
                           'module': ['#fbeccb', '#d4a64a', '#222222'], 'doc': ['#e7e7e7', '#999999', '#222222'],
                           'class': ['#c9e7c9', '#22a35a', '#1d2b1f'], 'method': ['#dbe8fb', '#3b82f6', '#1b2a44'],
                           'function': ['#e9ddfb', '#8b5cf6', '#2c2244']}},
        'dark': {'tree': '#555b66', 'src_bg': '#1d2027', 'src_border': '#3d434e',
                 'edge': {'dep': '#f0a050', 'call': '#6aa6ff', 'inherit': '#4fd08a', 'ext': '#e879f9',
                          'mention': '#22d3ee', 'link': '#cbd5e1'},
                 'node': {'project': ['#2f6aa3', '#9cc3ea', '#ffffff'], 'package': ['#5a4a1c', '#d4a64a', '#f4e3b5'],
                          'module': ['#3d3420', '#b58d2a', '#f0e0bb'], 'doc': ['#33363d', '#777d88', '#dde1e6'],
                          'class': ['#1f4a2f', '#3fbf73', '#d2f2dc'], 'method': ['#1f3354', '#5b9bf8', '#dbe8fb'],
                          'function': ['#33264f', '#a37cf7', '#e9ddfb']}}}
    DEFAULT_KIND = 'doc'
    SHAPES = {'project': ['box', 18], 'package': ['box', 14], 'module': ['box', 13], 'doc': ['box', 12],
              'class': ['box', 14], 'method': ['ellipse', 12], 'function': ['ellipse', 12]}
    EDGE_STYLES = {
        'dep': {'dashes': True, 'width': 1.5, 'smooth': {'type': 'curvedCW', 'roundness': 0.15}},
        'call': {'width': 1.5, 'smooth': {'type': 'curvedCW', 'roundness': 0.2}},
        'inherit': {'width': 2, 'smooth': {'type': 'curvedCCW', 'roundness': 0.2}},
        'ext': {'dashes': [2, 5], 'width': 1.5, 'smooth': {'type': 'curvedCCW', 'roundness': 0.1}},
        'mention': {'dashes': [8, 4, 2, 4], 'width': 1.2, 'smooth': {'type': 'curvedCW', 'roundness': 0.1}},
        'link': {'width': 1.8, 'smooth': {'type': 'curvedCW', 'roundness': 0.25}}}
    EDGE_TEXT = {'dep': 'importiert / hängt ab von', 'call': 'ruft auf', 'inherit': 'erbt von', 'ext': 'verwendet',
                 'mention': 'erwähnt', 'link': 'verlinkt auf'}
    EDGE_KINDS = {'class': 'inherit', 'method': 'call', 'function': 'call', 'doc': 'mention', '*': 'dep'}
    LEGEND = (('dep', '- - Abhängigkeit'), ('call', '→ Aufruf'), ('inherit', '→ Basisklasse'),
              ('ext', '··· verwendet'), ('mention', '-·- erwähnt (Doku)'), ('link', '→ Link (Doku)'))
    ROOTS_LABEL = "Projekte zurückholen"
    CODE_KINDS = ['function', 'method', 'class', 'module', 'package']
    ACTIONS = (
        {'mode': 'direct', 'label': "Direkte Verbindungen anzeigen", 'sets_ext': ['function', 'method', 'class'],
         'hint': "Alle Verweise dieses Knotens (Abhängigkeiten, Imports, Aufrufe, Verwendungen, Erwähnungen) samt Pfad "
                 "wieder einblenden, auch wenn sie ausgeblendet waren",
         'empty': "Keine Verweise auf bekannte Projekte gefunden."},
        {'mode': 'ext', 'kinds': CODE_KINDS, 'label': "Erweiterte Verbindungen anzeigen",
         'label_on': "Erweiterte Verbindungen ausblenden",
         'hint': "Linien zu den verwendeten Elementen (Typannotationen, Modul-Attribute, Methoden der Parametertypen), "
                 "jeweils zum spezifischsten offenen Knoten"},
        {'mode': 'trace', 'kinds': CODE_KINDS, 'label': "Erweiterte Verbindungen ermitteln", 'sets_ext': True,
         'hint': "Verwendete Elemente aus anderen Paketen suchen und nur die Pfade dorthin einblenden "
                 "(Projekt → Package → Modul → Klasse → Methode)",
         'empty': "Keine Elemente aus anderen Paketen gefunden."})

    def __init__(self, type='pgraph', args: u.Args = None):
        super().__init__(type)
        self.args = args
        self.adhoc = {}  # ueber "Analyse Project" eingegebene Verzeichnisse, Name -> Pfad (bis zum Neustart)

    def repos(self) -> dict:
        """ nweb.json:repos (eigene Args oder die des Root-Runners) und die eingegebenen Verzeichnisse """
        args = self.args if self.args is not None else getattr(self.getRoot(), 'args', None)
        configured = (args.get('repos', {}) or {}) if args is not None and hasattr(args, 'get') else {}
        return {**configured, **self.adhoc}

    def add_adhoc(self, path: str) -> str:
        """ Verzeichnis als Projekt aufnehmen, :return: Projektname (vorhandener Name, wenn der Pfad schon bekannt ist) """
        path = os.path.abspath(os.path.expanduser(path.strip().strip('"\'')))
        if not os.path.isdir(path):
            raise ValueError(f"Verzeichnis nicht gefunden: {path}")
        for name, known in self.repos().items():
            if os.path.normcase(os.path.abspath(known)) == os.path.normcase(path):
                return name
        base_name = (os.path.basename(path.rstrip('/\\')) or 'project').replace('|', '_')
        name, i = base_name, 2
        while name in self.repos():
            name, i = f'{base_name}-{i}', i + 1
        self.adhoc[name] = path
        return name

    def project_path(self, name: str) -> str:
        path = self.repos().get(name)
        if path is None:
            raise ValueError(f"Unbekanntes Projekt: {name}")
        return os.path.abspath(path)

    def file_path(self, project: str, rel: str) -> str:
        """ absoluter Pfad einer Datei im Projekt, Pfade ausserhalb des Projekts sind nicht erlaubt """
        root = self.project_path(project)
        path = os.path.abspath(os.path.join(root, rel))
        if os.path.commonpath([root, path]) != root:
            raise ValueError(f"Pfad ausserhalb des Projekts: {rel}")
        return path

    # ---------------------------------------------------------------- Seiten

    def part_index(self, p: base.Page, params={}):
        p.h1("Project Graph")
        p.div("Graph ueber die Projekte aus nweb.json:repos. Knoten per Klick auf- und zuklappen: "
              "Projekt → Doku/Packages → Module → Klassen → Methoden → Quellcode.")
        p.ul([w.a("Alle Projekte", self.dispatcher_link(self.page_graph), hint="Graph mit allen Projekten oeffnen")])
        with p.section(h="Projekte"):
            self.part_project_select(p)
        self.part_analyse_form(p)

    def part_project_select(self, p: base.Page):
        """ Projekte mit Checkboxen: mehrere auswaehlen und den Graph nur mit diesen oeffnen, Name = Graph mit einem """
        repos = self.repos()
        if not repos:
            p.div("Keine Projekte in nweb.json:repos definiert.")
            return
        rows = []
        for name, path in repos.items():
            box = w.tag('input', '', type='checkbox', name=w.s('sel_' + name), value='1',
                        title=w.s(f"{name} fuer den Graph auswaehlen"))
            rows.append(w.tag('label', box, title=w.s(path)) + ' ' +
                        w.a(w.s(name), self.dispatcher_link(self.page_graph, project=name),
                            hint=f"Graph nur mit {name} starten ({path})"))
        check = "this.form.querySelectorAll('input[type=checkbox]').forEach(function (c) { c.checked = %s; });"
        buttons = (w.tag('button', "Graph mit Auswahl", type='submit', title="Graph mit den angehakten Projekten oeffnen") +
                   ' ' + self.tool_btn("Alle", check % 'true', "Alle Projekte anhaken") +
                   self.tool_btn("Keine", check % 'false', "Alle Haken entfernen"))
        fields = (w.hidden('type', self.type) + w.hidden(self.type, 'graph') +
                  w.ul(rows) + w.div(buttons))
        p(w.tag('form', fields, method='get', action=self.page_route()))

    def selected_projects(self, params: dict) -> list:
        """ ausgewaehlte Projekte aus den Checkboxen (sel_<name>) oder projects=a,b """
        repos = self.repos()
        names = [k[4:] for k, v in params.items() if k.startswith('sel_') and v not in ('', '0')]
        names += [n.strip() for n in str(params.get('projects', '')).split(',') if n.strip()]
        return [n for n in dict.fromkeys(names) if n in repos]

    def part_analyse_form(self, p: base.Page):
        """ Abschnitt Analyse Project: beliebiges Verzeichnis eingeben und den Graph dafuer oeffnen """
        with p.section(h="Analyse Project"):
            p.div("Beliebiges Verzeichnis analysieren, z.B. ein Projekt, das nicht in nweb.json:repos steht.")
            fields = (w.hidden('type', self.type) + w.hidden(self.type, 'graph') +
                      w.input('path', type='text', size='60', required='required', placeholder='D:/dev/projekt',
                              title="Pfad zum Projektverzeichnis (mit pyproject.toml, Packages oder docs/)") + ' ' +
                      w.tag('button', "Analysieren", type='submit', title="Graph fuer dieses Verzeichnis oeffnen"))
            p(w.tag('form', fields, method='get', action=self.page_route()))

    def start(self, params: dict):
        """ Startknoten: ein Projekt (project), eingegebenes Verzeichnis (path), Auswahl oder alle Projekte """
        name = params.get('project', '')
        if params.get('path', '').strip():
            name = self.add_adhoc(params['path'])
        selected = self.selected_projects(params)
        if name in self.repos():
            names = [name]
        elif selected:
            names, name = selected, ', '.join(selected)
        else:
            names = list(self.repos().keys())
        return self.TITLE + (': ' + name if name else ''), [self.project_node(n) for n in names]

    def page_pgraph(self, params={}):
        """ alte Adresse ?pgraph=pgraph """
        return self.page_graph(params)

    def page_pgraph_data(self, params={}):
        """ alte Adresse ?pgraph=pgraph_data """
        return self.page_graph_data(params)

    def toolbar_links(self) -> str:
        return w.a("Liste", self.dispatcher_link("index"), hint="Zurueck zur Projektliste")

    def data_modes(self) -> dict:
        """
        direct=1: Pfade zu allen direkten Verweise des Knotens (auch eigenes Paket, Projekte, Doku)
        trace=1:  erweiterte Verbindungen und die Pfade zu den Elementen aus anderen Paketen
        ext=1:    die erweiterten Verbindungen: {"refs": [[key, ...], ...], "names": [...]}
        """
        return {'direct': self.data_direct, 'trace': self.data_trace, 'ext': self.data_ext}

    def data_direct(self, node: str) -> dict:
        names = self.direct_names(node)
        paths = self.trace_paths(node, names, other_only=False)
        if node.startswith('d|'):
            paths += self.doc_link_paths(node)
        return {'names': names, 'refs': [dotted_refs(n) for n in names], 'paths': paths}

    def data_ext(self, node: str) -> dict:
        names = self.extended_refs(node)
        return {'names': names, 'refs': [dotted_refs(n) for n in names]}

    def data_trace(self, node: str) -> dict:
        res = self.data_ext(node)
        res['paths'] = self.trace_paths(node, res['names'])
        return res

    def direct_names(self, node_id: str) -> list:
        """ voll qualifizierte Namen aller Verweise eines Knotens (Abhaengigkeiten, Imports, Verwendungen, Erwaehnungen) """
        kind, project, rel, name = (node_id.split('|') + ['', '', '', ''])[:4]
        if kind == 'p':
            return project_deps(self.project_path(project))
        if kind == 'd':
            return doc_mentions(read_text(self.file_path(project, rel)), self.top_names())
        if kind in ('k', 'm'):
            file = os.path.join(rel, '__init__.py') if kind == 'k' else rel
            module = refs.module_of(rel)
            return self.module_imports(self.file_path(project, file), module if kind == 'k' else module.rpartition('.')[0], module)
        names = self.extended_refs(node_id)
        cls = name.rpartition('.')[0] if kind == 'f' else (name if kind == 'c' else '')
        if cls:  # self.methode() innerhalb der Klasse
            target = self.find_function(project, rel, name)[1] if kind == 'f' else self.find_class(project, rel, name)
            own = f'{refs.module_of(rel)}.{cls}'
            names += [f'{own}.{c[5:]}' for c in calls(target) if c.startswith('self.') and f'{own}.{c[5:]}' != f'{refs.module_of(rel)}.{name}']
        return sorted(set(names))

    def extended_refs(self, node_id: str) -> list:
        """ voll qualifizierte Namen der Elemente, die der Code eines Knotens verwendet (siehe pgraph_refs) """
        kind, project, rel, name = (node_id.split('|') + ['', '', '', ''])[:4]
        if kind == 'k':
            rel, name = rel + '/__init__.py', name
        if kind not in ('f', 'c', 'm', 'k'):
            raise ValueError(f"Keine erweiterten Verbindungen fuer {node_id}")
        parsed = parse(self.file_path(project, rel))
        if parsed is None:
            raise ValueError(f"{rel} kann nicht gelesen werden")
        module = refs.module_of(rel)
        aliases = refs.alias_map(parsed[1], module, rel.endswith('__init__.py'))
        if kind == 'f':
            target = self.find_function(project, rel, name)[1]
            cls = name.rpartition('.')[0]
            return refs.used_refs(target, aliases, f'{module}.{cls}' if cls else None, f'{module}.{name}')
        if kind == 'c':
            return refs.used_refs(self.find_class(project, rel, name), aliases, f'{module}.{name}', f'{module}.{name}')
        return refs.used_refs(parsed[1], aliases, None, module)

    # ---------------------------------------------------------------- Definitionen in anderen Paketen finden

    def trace_paths(self, node_id: str, names: list, other_only: bool = True) -> list:
        """ zu jedem verwendeten Element (other_only: nur aus anderen Top-Level-Paketen) der Knotenpfad zur Definition """
        own_top = refs.module_of(node_id.split('|')[2]).split('.')[0] if node_id.count('|') >= 2 else ''
        res = []
        for name in names:
            if other_only and name.split('.')[0] == own_top:
                continue
            path = self.locate(name)
            if path:
                res.append({'name': name, 'nodes': path})
        return res

    def locate(self, qual: str, depth: int = 0):
        """ Knoten vom Projekt bis zur Definition von qual (z.B. nwebclient.base.Page.div), None wenn unbekannt """
        parts = qual.split('.')
        for project in self.repos():
            try:
                packages = top_packages(self.project_path(project))
            except ValueError:
                continue
            for pkg, rel_dir in packages:
                if pkg == parts[0]:
                    path = self.locate_in(project, rel_dir, pkg, parts[1:], depth)
                    if path is not None:
                        return path if path and path[0]['kind'] == 'project' else [self.project_node(project)] + path
        return None

    def locate_in(self, project: str, rel_dir: str, package: str, rest: list, depth: int):
        """ Pfad ab einem Package: Unterpackages, Modul, dann Klasse/Methode/Funktion (siehe locate_members) """
        nodes = [self.package_node(project, package, rel_dir)]
        while rest:
            root = self.file_path(project, rel_dir)
            head = rest[0]
            if is_package(os.path.join(root, head)):
                rel_dir, package, rest = f'{rel_dir}/{head}', f'{package}.{head}', rest[1:]
                nodes.append(self.package_node(project, package, rel_dir))
            elif os.path.isfile(os.path.join(root, head + '.py')):
                rel, module = f'{rel_dir}/{head}.py', f'{package}.{head}'
                nodes.append(self.module_node(project, rel, module))
                return self.join_members(nodes, self.locate_members(project, rel, module, rest[1:], depth))
            else:
                members = self.locate_members(project, rel_dir + '/__init__.py', package, rest, depth)
                return self.join_members(nodes, members)
        return nodes

    @staticmethod
    def join_members(nodes: list, members):
        """ members: Liste der Klassen-/Methodenknoten oder ('redirect', Pfad) bei weitergereichten Imports """
        if isinstance(members, tuple):
            return members[1]
        return nodes + members

    def locate_members(self, project: str, rel: str, module: str, rest: list, depth: int):
        """ Klasse (+ Methode) oder Funktion in einer Datei, bei Re-Exports (from .x import Y) dem Import folgen """
        file = self.file_path(project, rel)
        parsed = parse(file) if rest and os.path.isfile(file) else None
        if parsed is None:
            return []
        for node in parsed[1].body:
            if isinstance(node, ast.ClassDef) and node.name == rest[0]:
                res = [self.class_node(project, rel, module, node)]
                for m in node.body if len(rest) > 1 else []:
                    if isinstance(m, (ast.FunctionDef, ast.AsyncFunctionDef)) and m.name == rest[1]:
                        res.append(self.function_node(project, rel, module, m, cls=node.name))
                return res
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == rest[0]:
                return [self.function_node(project, rel, module, node)]
        target = refs.alias_map(parsed[1], module, rel.endswith('__init__.py')).get(rest[0])
        if depth < 4 and target and target != f'{module}.{rest[0]}':
            path = self.locate('.'.join([target] + rest[1:]), depth + 1)
            if path:
                return 'redirect', path
        return []

    def expand_handlers(self) -> dict:
        return {'p': self.expand_project, 'k': self.expand_package, 'm': self.expand_module, 'c': self.expand_class,
                'f': self.expand_function, 'd': self.expand_doc}

    # ---------------------------------------------------------------- Knoten

    def project_node(self, name: str) -> dict:
        path = self.project_path(name)
        project = read_toml(path).get('project', {})
        keys = {norm(name)} | {norm(n) for n, _ in top_packages(path)}
        if isinstance(project, dict) and project.get('name'):
            keys.add(norm(project['name']))
        deps = [d for d in project_deps(path) if d not in keys]
        return {'id': 'p|' + name, 'label': name, 'kind': 'project', 'expandable': True,
                'keys': ['pkg:' + k for k in sorted(keys)], 'refs': [dotted_refs(d) for d in deps], 'ref_names': deps,
                'title': path + ('\nAbhängigkeiten: ' + ', '.join(deps) if deps else '')}

    def expand_project(self, name: str) -> list:
        path = self.project_path(name)
        res = [self.package_node(name, pkg, rel) for pkg, rel in top_packages(path)]
        tops = self.top_names()
        return res + [self.doc_node(name, rel, tops) for rel in doc_files(path)]

    def top_names(self) -> set:
        """ Namen aller Top-Level-Packages der Projekte aus repos """
        res = set()
        for project in self.repos():
            try:
                res.update(n for n, _ in top_packages(self.project_path(project)))
            except ValueError:
                pass
        return res

    def doc_node(self, project: str, rel: str, tops: set) -> dict:
        """
        Doku-Datei, refs: erwaehnte qualifizierte Namen (Verbindung erst ab Modul-Ebene, nicht zum Paket),
        links: Markdown-Links auf andere Doku-Dateien, Module (.py) und Packages
        """
        text = read_text(self.file_path(project, rel))
        names = doc_mentions(text, tops)
        targets = md_link_targets(text, rel, self.project_path(project))
        return {'id': f'd|{project}|{rel}', 'label': rel, 'kind': 'doc', 'expandable': True,
                'keys': [f'doc:{project}:{rel}'], 'refs': [dotted_refs(n)[:-1] for n in names], 'ref_names': names,
                'links': [self.link_keys(project, t) for t in targets], 'link_names': targets,
                'title': "Doku: " + rel + ("\nErwähnt: " + ', '.join(names[:20]) if names else '') +
                         ("\nLinks: " + ', '.join(targets[:20]) if targets else '')}

    def link_keys(self, project: str, target: str) -> list:
        """ Schluessel des Link-Ziels: Doku-Knoten, Modul (.py) bzw. Package-Verzeichnis """
        if target.endswith('.py') or is_package(self.file_path(project, target)):
            return dotted_refs(refs.module_of(target))[:-1] or ['pkg:' + norm(refs.module_of(target))]
        return [f'doc:{project}:{target}']

    def doc_link_paths(self, node_id: str) -> list:
        """ Pfade zu den Link-Zielen einer Doku-Datei (fuer Direkte Verbindungen anzeigen) """
        _, project, rel = node_id.split('|')[:3]
        tops, res = self.top_names(), []
        for target in md_link_targets(read_text(self.file_path(project, rel)), rel, self.project_path(project)):
            if target.endswith('.py') or is_package(self.file_path(project, target)):
                path = self.locate(refs.module_of(target))
            else:
                path = [self.project_node(project), self.doc_node(project, target, tops)]
            if path:
                res.append({'name': target, 'nodes': path})
        return res

    def package_node(self, project: str, package: str, rel_dir: str) -> dict:
        path = self.file_path(project, rel_dir)
        imported = self.module_imports(os.path.join(path, '__init__.py'), package, package)
        return {'id': f'k|{project}|{rel_dir}|{package}', 'label': package.rpartition('.')[2], 'kind': 'package',
                'expandable': True, 'keys': ['pkg:' + norm(package)], 'refs': [dotted_refs(i) for i in imported],
                'ref_names': imported, 'title': f"Package {package}\nImports (__init__): " + ', '.join(imported)}

    @staticmethod
    def module_imports(file: str, package: str, own: str) -> list:
        """ Imports einer Datei ohne Stdlib und ohne Imports von own (dem Modul/Package selbst) """
        parsed = parse(file) if os.path.isfile(file) else None
        if parsed is None:
            return []
        return sorted(i for i in imports(parsed[1], package) if i.split('.')[0] not in STDLIB
                      and norm(i) != norm(own) and not norm(i).startswith(norm(own) + '.'))

    def module_node(self, project: str, rel: str, module: str) -> dict:
        imported = self.module_imports(self.file_path(project, rel), module.rpartition('.')[0], module)
        return {'id': f'm|{project}|{rel}|{module}', 'label': module.rpartition('.')[2] + '.py', 'kind': 'module',
                'expandable': True, 'keys': ['pkg:' + norm(module)], 'refs': [dotted_refs(i) for i in imported],
                'ref_names': imported, 'title': f"Modul {module}\n{rel}\nImports: " + ', '.join(imported)}

    @staticmethod
    def py_files(path: str) -> list:
        try:
            return [os.path.join(path, f) for f in sorted(os.listdir(path)) if f.endswith('.py')]
        except OSError:
            return []

    def expand_package(self, project: str, rel_dir: str, package: str) -> list:
        """ direkte Unterpackages und Module, dazu Klassen/Funktionen aus der __init__.py """
        path = self.file_path(project, rel_dir)
        res = [self.package_node(project, package + '.' + sub, rel_dir + '/' + sub) for sub in sub_packages(path)]
        for file in self.py_files(path):
            name = os.path.basename(file)[:-3]
            if name != '__init__':
                res.append(self.module_node(project, f'{rel_dir}/{name}.py', f'{package}.{name}'))
        return res + self.expand_module(project, f'{rel_dir}/__init__.py', package)

    def expand_module(self, project: str, rel: str, module: str) -> list:
        """ Klassen und Funktionen auf oberster Ebene einer Datei """
        file = self.file_path(project, rel)
        parsed = parse(file) if os.path.isfile(file) else None
        res = []
        if parsed is not None:
            for node in parsed[1].body:
                if isinstance(node, ast.ClassDef):
                    res.append(self.class_node(project, rel, module, node))
                elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    res.append(self.function_node(project, rel, module, node))
        return res

    def class_node(self, project: str, rel: str, module: str, node: ast.ClassDef) -> dict:
        bases = [b for b in (base_name(x) for x in node.bases) if b and b != 'object']
        keys = [f'cls:{project}:{node.name}', 'pkg:' + norm(f'{refs.module_of(rel)}.{node.name}')]
        return {'id': f'c|{project}|{rel}|{node.name}', 'label': node.name, 'kind': 'class', 'expandable': True,
                'keys': keys, 'refs': [[f'cls:{project}:{b}'] for b in bases], 'ref_names': bases,
                'title': f"class {node.name}({', '.join(bases)})\n{rel}:{node.lineno}\n{first_doc_line(node)}"}

    def function_node(self, project: str, rel: str, module: str, node, cls: str = None) -> dict:
        qual = f'{cls}.{node.name}' if cls else node.name
        call_refs, call_names = [], []
        for c in sorted(calls(node)):
            if c.startswith('self.'):
                if cls:
                    call_refs.append([f'meth:{project}:{rel}:{cls}:{c[5:]}'])
                    call_names.append(c + '()')
            else:
                call_refs.append([f'fn:{project}:{c}', f'cls:{project}:{c}'])
                call_names.append(c + '()')
        key = f'meth:{project}:{rel}:{cls}:{node.name}' if cls else f'fn:{project}:{node.name}'
        label = node.name + '()'
        return {'id': f'f|{project}|{rel}|{qual}', 'label': label, 'kind': 'method' if cls else 'function',
                'expandable': True, 'keys': [key, 'pkg:' + norm(f'{refs.module_of(rel)}.{qual}')], 'refs': call_refs,
                'ref_names': call_names, 'title': f"def {qual}()\n{rel}:{node.lineno}\n{first_doc_line(node)}"}

    def find_class(self, project: str, rel: str, name: str) -> ast.ClassDef:
        parsed = parse(self.file_path(project, rel))
        for node in parsed[1].body if parsed else []:
            if isinstance(node, ast.ClassDef) and node.name == name:
                return node
        raise ValueError(f"Klasse {name} nicht in {rel} gefunden")

    def expand_class(self, project: str, rel: str, name: str) -> list:
        module = os.path.basename(rel)[:-3]
        cls = self.find_class(project, rel, name)
        return [self.function_node(project, rel, module, node, cls=name) for node in cls.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))]

    def find_function(self, project: str, rel: str, qual: str):
        parsed = parse(self.file_path(project, rel))
        if parsed is None:
            raise ValueError(f"{rel} kann nicht gelesen werden")
        cls, _, name = qual.rpartition('.')
        body = self.find_class(project, rel, cls).body if cls else parsed[1].body
        for node in body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
                return parsed[0], node
        raise ValueError(f"{qual} nicht in {rel} gefunden")

    def expand_function(self, project: str, rel: str, qual: str) -> list:
        text, node = self.find_function(project, rel, qual)
        start = min([node.lineno] + [d.lineno for d in node.decorator_list])
        lines = text.splitlines()[start - 1:node.end_lineno]
        return [self.source_node(f'f|{project}|{rel}|{qual}', lines, f"{rel}:{start}", 'python')]

    def expand_doc(self, project: str, rel: str) -> list:
        lines = read_text(self.file_path(project, rel)).splitlines()
        lang = 'markdown' if rel.lower().endswith('.md') else 'plaintext'
        return [self.source_node(f'd|{project}|{rel}', lines, rel, lang, MAX_DOC_LINES)]

    @staticmethod
    def source_node(parent: str, lines: list, title: str, lang: str, max_lines: int = MAX_SOURCE_LINES) -> dict:
        """ Quellcode/Doku, im Browser mit highlight.js bzw. marked gerendert """
        lines = [line.rstrip() for line in lines]
        if len(lines) > max_lines:
            title += f' (erste {max_lines} von {len(lines)} Zeilen)'
            lines = lines[:max_lines]
        return {'id': 's|' + parent, 'label': title, 'kind': 'source', 'expandable': False,
                'title': title, 'text': '\n'.join(lines), 'lang': lang}

