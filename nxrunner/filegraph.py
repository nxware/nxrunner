"""
  FileGraph: Verzeichnisse als aufklappbarer Graph (nxrunner.graph.BaseGraph)

    Config (runners):
        filegraph: nxrunner.filegraph:FileGraph

  Auf der Startseite (part_index) werden Verzeichnisse hinzugefuegt (Op add_dir, bis zum Neustart; Arg/Parameter
  dirs fuer feste Verzeichnisse), die Seite graph zeigt sie als Startknoten:

    Verzeichnis  -> Unterverzeichnisse und Dateien
    Markdown     -> Ueberschriften der obersten Ebene
    Ueberschrift -> Unter-Ueberschriften und der Inhalt bis zur naechsten Ueberschrift (gerendert mit marked)

  Gleich benannte Dateien haben dieselbe Farbe (color_key). Zwischen sichtbaren Dateien aus COMPARE_FILES
  (z.B. AGENTS.md in mehreren Projekten) zeigt eine Linie die Anzahl der gleichen Zeilen (ohne Leerzeilen).
  Verglichen wird mit den Vergleichsdateien, die schon einmal im Graph waren (kein Durchsuchen der Verzeichnisse).
  Rechtsklick auf ein Verzeichnis -> "Vergleichsdateien einblenden" zeigt die Pfade zu allen COMPARE_FILES darin.
"""
import collections
import os
import re

from nwebclient import base as b
from nwebclient import util as u
from nwebclient import web as w
from nwebclient.runner import op

from nxrunner.graph import BaseGraph, VIS_NETWORK, HIGHLIGHT_JS, MARKED_JS

SKIP_DIRS = {'.git', '__pycache__', 'node_modules', '.venv', 'venv', '.tox', '.idea', '.mypy_cache', 'build', 'dist'}
MAX_ENTRIES = 150
MAX_CONTENT_LINES = 250
MAX_SCAN_DEPTH = 5
MAX_SCAN_DIRS = 2000  # Obergrenze fuer "Vergleichsdateien einblenden" (z.B. bei ~/dev mit vielen Projekten)
MD_EXTENSIONS = ('.md', '.markdown')
HEADING_RE = re.compile(r'^(#{1,6})\s+(.*?)\s*#*\s*$')
FENCE_RE = re.compile(r'^\s*(```|~~~)')


def read_lines(path: str) -> list:
    """ Zeilen einer Textdatei: UTF-8, sonst cp1252 (aeltere Windows-Dateien) """
    with open(path, 'rb') as f:
        data = f.read()
    try:
        text = data.decode('utf-8')
    except UnicodeDecodeError:
        text = data.decode('cp1252', errors='replace')
    return text.lstrip('﻿').splitlines()


def headings(lines: list) -> list:
    """ Ueberschriften [(zeile, ebene, text)] einer Markdown-Datei, ohne Zeilen in Code-Bloecken """
    res, fence = [], False
    for i, line in enumerate(lines):
        if FENCE_RE.match(line):
            fence = not fence
            continue
        m = None if fence else HEADING_RE.match(line)
        if m:
            res.append((i, len(m.group(1)), m.group(2)))
    return res


def same_lines(a: list, b: list) -> int:
    """ Anzahl gleicher Zeilen (ohne Leerzeilen, Leerraum am Rand ignoriert, mehrfache Zeilen mehrfach) """
    count = lambda lines: collections.Counter(line.strip() for line in lines if line.strip())
    return sum((count(a) & count(b)).values())


class FileGraph(BaseGraph):
    """
      Graph ueber Verzeichnisse und Dateien, Markdown nach Ueberschriften aufklappbar, Vergleich von COMPARE_FILES.
      :param dirs: Verzeichnisse, die immer angezeigt werden (Liste oder durch ; getrennt), auch per Arg filegraph_dirs
    """

    TITLE = "File Graph"
    SCRIPTS = (VIS_NETWORK, HIGHLIGHT_JS, MARKED_JS)
    JSON_IDS = True  # Pfade koennen | enthalten
    COMPARE_FILES = ['AGENTS.md']
    THEMES = {
        'light': {'tree': '#bbbbbb', 'src_bg': '#ffffff', 'src_border': '#c8ccd2', 'edge': {'same': '#c2410c'},
                  'node': {'dir': ['#f4d58d', '#b58d2a', '#222222'], 'file': ['#e7e7e7', '#999999', '#222222'],
                           'md': ['#e7e7e7', '#999999', '#222222'], 'heading': ['#dbe8fb', '#3b82f6', '#1b2a44']}},
        'dark': {'tree': '#555b66', 'src_bg': '#1d2027', 'src_border': '#3d434e', 'edge': {'same': '#fb923c'},
                 'node': {'dir': ['#5a4a1c', '#d4a64a', '#f4e3b5'], 'file': ['#33363d', '#777d88', '#dde1e6'],
                          'md': ['#33363d', '#777d88', '#dde1e6'], 'heading': ['#1f3354', '#5b9bf8', '#dbe8fb']}}}
    DEFAULT_KIND = 'file'
    SHAPES = {'dir': ['box', 15], 'file': ['box', 12], 'md': ['box', 12], 'heading': ['ellipse', 12]}
    EDGE_STYLES = {'same': {'arrows': '', 'width': 2, 'dashes': [6, 4], 'font': {'size': 11, 'align': 'middle'},
                            'smooth': {'type': 'curvedCW', 'roundness': 0.15}}}
    EDGE_TEXT = {'same': 'hat gleiche Zeilen wie'}
    EDGE_KINDS = {'*': 'same'}
    EDGE_LABELS = True
    LEGEND_INTRO = "Klick: auf-/zuklappen · Rechtsklick: Menü · gleiche Farbe = gleicher Dateiname"
    LEGEND = (('same', '- - gleiche Zeilen (Vergleichsdateien)'),)
    ROOTS_LABEL = "Verzeichnisse zurückholen"
    ACTIONS = ({'mode': 'compare', 'kinds': ['dir'], 'label': "Vergleichsdateien einblenden",
                'hint': "Pfade zu allen Vergleichsdateien (COMPARE_FILES) in diesem Verzeichnis einblenden",
                'empty': "Keine Vergleichsdateien gefunden."},)

    def __init__(self, type='filegraph', args: u.Args = None, dirs=None):
        super().__init__(type)
        dirs = dirs if dirs is not None else (args.get('filegraph_dirs', []) if args is not None else [])
        if isinstance(dirs, str):
            dirs = [d for d in dirs.split(';') if d.strip()]
        self.dirs = []
        self.seen_compare = []  # Vergleichsdateien, die schon im Graph waren (Ziele der Vergleichslinien)
        for d in dirs:
            self.add_directory(d)

    # --- Verzeichnisse -------------------------------------------------------------------------------

    @staticmethod
    def norm(path: str) -> str:
        return os.path.abspath(os.path.expanduser(str(path).strip().strip('"\'')))

    def add_directory(self, path: str) -> str:
        path = self.norm(path)
        if not os.path.isdir(path):
            raise ValueError(f"Verzeichnis nicht gefunden: {path}")
        if not any(os.path.normcase(d) == os.path.normcase(path) for d in self.dirs):
            self.dirs.append(path)
        return path

    def check_path(self, path: str) -> str:
        """ nur Pfade innerhalb der hinzugefuegten Verzeichnisse """
        path = self.norm(path)
        for d in self.dirs:
            try:
                if os.path.commonpath([os.path.normcase(d), os.path.normcase(path)]) == os.path.normcase(d):
                    return path
            except ValueError:  # anderes Laufwerk
                continue
        raise ValueError(f"Pfad ausserhalb der Verzeichnisse: {path}")

    @staticmethod
    def entries(path: str) -> list:
        """ (Name, ist_verzeichnis) sortiert, Verzeichnisse zuerst, ohne versteckte und SKIP_DIRS """
        try:
            names = os.listdir(path)
        except OSError:
            return []
        res = [(n, os.path.isdir(os.path.join(path, n))) for n in names if not n.startswith('.') and n not in SKIP_DIRS]
        return sorted(res, key=lambda e: (not e[1], e[0].lower()))

    def compare_files(self, root: str) -> list:
        """ Pfade aller COMPARE_FILES unter root (Breitensuche bis MAX_SCAN_DEPTH, hoechstens MAX_SCAN_DIRS Verzeichnisse) """
        res, queue, visited = [], [(root, 0)], 0
        while queue and visited < MAX_SCAN_DIRS:
            current, depth = queue.pop(0)
            visited += 1
            for name, is_dir in self.entries(current):
                path = os.path.join(current, name)
                if is_dir and depth < MAX_SCAN_DEPTH:
                    queue.append((path, depth + 1))
                elif not is_dir and name in self.COMPARE_FILES:
                    res.append(path)
        return res

    # --- Knoten --------------------------------------------------------------------------------------

    def dir_node(self, path: str) -> dict:
        label = os.path.basename(path.rstrip('/\\')) or path
        return self.node(self.json_id('d', path), label + '/', 'dir', title=path)

    def file_node(self, path: str) -> dict:
        name = os.path.basename(path)
        md = name.lower().endswith(MD_EXTENSIONS)
        try:
            size = os.path.getsize(path)
        except OSError:
            size = 0
        node = self.node(self.json_id('f', path), name, 'md' if md else 'file', expandable=md,
                         title=f"{path}\n{size} Bytes", color_key=name.lower())
        if name in self.COMPARE_FILES:
            self.add_compare_refs(node, path)
        return node

    def add_compare_refs(self, node: dict, path: str):
        """
          Linien zu den gleich benannten Vergleichsdateien, die schon im Graph waren (die Linie ist ungerichtet,
          graph.js zeichnet A-B und B-A nur einmal); merkt sich path fuer spaetere Vergleichsdateien
        """
        lines = read_lines(path)
        refs, names = [], []
        for other in self.seen_compare:
            if os.path.basename(other) != os.path.basename(path) or other == path or not os.path.isfile(other):
                continue
            refs.append([self.json_id('f', other)])
            names.append(f"{same_lines(lines, read_lines(other))} gleiche Zeilen")
        node['refs'], node['ref_names'] = refs, names
        if path not in self.seen_compare:
            self.seen_compare.append(path)

    def heading_node(self, path: str, index: int, level: int, text: str) -> dict:
        return self.node(self.json_id('h', path, index), ('#' * level) + ' ' + text, 'heading',
                         title=f"{os.path.basename(path)}: {text}")

    # --- Aufklappen ----------------------------------------------------------------------------------

    def expand_handlers(self) -> dict:
        return {'d': self.expand_dir, 'f': self.expand_file, 'h': self.expand_heading}

    def expand_dir(self, path: str) -> list:
        path = self.check_path(path)
        entries = self.entries(path)
        res = []
        for name, is_dir in entries[:MAX_ENTRIES]:
            full = os.path.join(path, name)
            res.append(self.dir_node(full) if is_dir else self.file_node(full))
        if len(entries) > MAX_ENTRIES:
            res.append(self.node(self.json_id('x', path), f"… {len(entries) - MAX_ENTRIES} weitere", 'file',
                                 expandable=False))
        return res

    def expand_file(self, path: str) -> list:
        """ Markdown: Ueberschriften der obersten Ebene, Text vor der ersten Ueberschrift als Inhalt """
        path = self.check_path(path)
        lines = read_lines(path)
        hs = headings(lines)
        if not hs:
            return [self.content_node(path, -1, lines)]
        top = min(level for _, level, _ in hs)
        res = [self.content_node(path, -1, lines[:hs[0][0]])] if any(x.strip() for x in lines[:hs[0][0]]) else []
        return res + [self.heading_node(path, i, level, text) for i, (_, level, text) in enumerate(hs) if level == top]

    def expand_heading(self, path: str, index: int) -> list:
        """ Inhalt bis zur naechsten Ueberschrift und die direkten Unter-Ueberschriften """
        path = self.check_path(path)
        lines = read_lines(path)
        hs = headings(lines)
        if not 0 <= int(index) < len(hs):
            raise ValueError(f"Ueberschrift {index} nicht gefunden")
        index = int(index)
        line, level, _ = hs[index]
        end = hs[index + 1][0] if index + 1 < len(hs) else len(lines)
        res = [self.content_node(path, index, lines[line + 1:end])] if any(x.strip() for x in lines[line + 1:end]) else []
        sub_level = None
        for i in range(index + 1, len(hs)):
            if hs[i][1] <= level:
                break
            sub_level = sub_level or hs[i][1]
            if hs[i][1] == sub_level:
                res.append(self.heading_node(path, i, hs[i][1], hs[i][2]))
        return res

    def content_node(self, path: str, index: int, lines: list) -> dict:
        """ Inhalt als Markdown-Knoten (source), gekuerzt auf MAX_CONTENT_LINES """
        lines = [x.rstrip() for x in lines]
        while lines and not lines[0].strip():
            lines = lines[1:]
        while lines and not lines[-1].strip():
            lines = lines[:-1]
        title = os.path.basename(path)
        if len(lines) > MAX_CONTENT_LINES:
            title += f' (erste {MAX_CONTENT_LINES} von {len(lines)} Zeilen)'
            lines = lines[:MAX_CONTENT_LINES]
        return self.node(self.json_id('s', path, index), title, 'source', expandable=False, text='\n'.join(lines),
                         lang='markdown')

    # --- Vergleichsdateien einblenden ----------------------------------------------------------------

    def data_modes(self) -> dict:
        return {'compare': self.data_compare}

    def data_compare(self, node: str) -> dict:
        """ Pfade (Verzeichnis -> ... -> Datei) zu allen COMPARE_FILES unter dem Verzeichnis """
        kind, parts = self.parse_id(node)
        if kind != 'd':
            raise ValueError("Nur fuer Verzeichnisse")
        root = self.check_path(parts[0])
        files = self.compare_files(root)
        self.seen_compare += [f for f in files if f not in self.seen_compare]  # Linien zwischen allen gefundenen
        paths = []
        for file in files:
            chain, current = [], os.path.dirname(file)
            while os.path.normcase(current) != os.path.normcase(root) and len(chain) <= MAX_SCAN_DEPTH:
                chain.insert(0, self.dir_node(current))
                current = os.path.dirname(current)
            paths.append({'name': file, 'nodes': [self.dir_node(root)] + chain + [self.file_node(file)]})
        return {'paths': paths, 'names': [], 'refs': []}

    # --- Ops -----------------------------------------------------------------------------------------

    @op("Verzeichnis zum Graph hinzufuegen (bis zum Neustart)",
        result={'success': 'bool', 'message': 'str', 'dirs': 'list'})
    def add_dir(self, path: str = ''):
        try:
            path = self.add_directory(path)
            return self.success(f"{path} hinzugefuegt", dirs=self.dirs, ui_reload=True)
        except ValueError as e:
            return self.fail(str(e))

    @op("Verzeichnis aus dem Graph entfernen", result={'success': 'bool', 'message': 'str', 'dirs': 'list'})
    def remove_dir(self, path: str = ''):
        before = len(self.dirs)
        self.dirs = [d for d in self.dirs if os.path.normcase(d) != os.path.normcase(self.norm(path))]
        if len(self.dirs) == before:
            return self.fail(f"Nicht vorhanden: {path}")
        return self.success(f"{path} entfernt", dirs=self.dirs, ui_reload=True)

    # --- Seiten --------------------------------------------------------------------------------------

    def start(self, params: dict):
        if params.get('dir'):
            path = self.check_path(params['dir'])
            return self.TITLE + ': ' + path, [self.dir_node(path)]
        if not self.dirs:
            raise ValueError("Noch keine Verzeichnisse hinzugefuegt")
        return self.TITLE, [self.dir_node(d) for d in self.dirs]

    def toolbar_links(self) -> str:
        return w.a("Verzeichnisse", self.dispatcher_link('index'), hint="Zurück zur Verzeichnisliste")

    def nav(self, p: b.Page, active=None):
        """ obere Navigation, active = Titel der aktuellen Seite """
        p.nav(("Verzeichnisse", self.link(self.part_index), "Verzeichnisse hinzufuegen und entfernen"),
              ("Graph", self.dispatcher_link(self.page_graph), "Graph mit allen Verzeichnissen oeffnen"),
              active=active)

    def part_index(self, p: b.Page, params={}):
        self.nav(p, "Verzeichnisse")
        with p.section(h="Verzeichnis hinzufügen"):
            p(w.input('fg_path', id='fg_path', type='text', size='60', placeholder='C:/dev/projekt',
                      title="Pfad zum Verzeichnis, das im Graph angezeigt werden soll"))
            p(self.action_btn_parametric("Hinzufügen", dict(type=self.type, op='add_dir', path='#fg_path'),
                                         hint="Verzeichnis zum Graph hinzufuegen"))
            p.pre('', id='result')
        with p.section(h="Verzeichnisse"):
            self.ui_dirs(p)
        p.div("Vergleichsdateien: " + w.escape(', '.join(self.COMPARE_FILES)) +
              " (Linie mit der Anzahl gleicher Zeilen, sobald zwei davon im Graph sichtbar sind)")

    def ui_dirs(self, p: b.Page):
        if not self.dirs:
            p.div("Noch keine Verzeichnisse.")
            return
        rows = [dict(path=d) for d in self.dirs]
        graph = lambda r: w.a("Graph", self.dispatcher_link(self.page_graph, dir=r['path']),
                              hint="Graph nur mit diesem Verzeichnis oeffnen")
        remove = lambda r: self.action_btn(dict(type=self.type, op='remove_dir', path=r['path']), label="Entfernen",
                                           hint="Verzeichnis aus dem Graph entfernen")
        p.grid(rows, [w.Grid.col('path', title="Verzeichnis"), w.Grid.col(None, title='', html=True, value=graph),
                      w.Grid.col(None, title='', html=True, value=remove)])
