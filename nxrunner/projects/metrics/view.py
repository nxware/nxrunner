"""
Darstellung der Code-Metriken als Seite mit Reitern und Drill-down durch die Verzeichnisse

Der Besitzer (z.B. nxrunner.projects.dev:ProjectDir) stellt link(), link_file(), part_metrics und part_tasks bereit.
Request-Parameter: dir = aktuelles Verzeichnis (relativ), tab = Reiter, refresh = neu berechnen
"""
import time

from nwebclient import base
from nwebclient import web as w

from nxrunner.projects.metrics.model import (MAX_COMPLEXITY, MAX_DEPTH, MAX_FILE_LINES, MAX_FUNCTION_LINES, MAX_PARAMS,
                                             FunctionMetrics, ProjectMetrics)
from nxrunner.projects.metrics.git import SINCE
from nxrunner.projects.metrics.tree import children

Grid = w.Grid


def analyzed_languages() -> list:
    """ Sprachen, deren Funktionen analysiert werden """
    from nxrunner.projects.metrics import FUNCTION_EXTS, language_for
    return list(dict.fromkeys(language_for(ext).name for ext in FUNCTION_EXTS))


def clean_dir(directory: str) -> str:
    parts = [p for p in str(directory).replace('\\', '/').split('/') if p not in ('', '.', '..')]
    return '/'.join(parts)


def pct(value: float) -> str:
    return f'{value:.0%}' if value >= 0.01 or value == 0 else '<1%'


def bar(value: float, title: str = '') -> str:
    """ Balken 0..1 fuer Tabellenzellen """
    width = max(0.0, min(1.0, value)) * 100
    return (f'<div title="{w.s(title)}" style="background: rgba(128,128,128,.2); width: 120px; height: 9px;">'
            f'<div style="background: #4a90d9; width: {width:.1f}%; height: 9px;"></div></div>')


def limit_badge(count: int, hint: str) -> str:
    return w.badge(str(count), 'warn' if count else 'success', hint=hint)


def problems(f: FunctionMetrics) -> list:
    res = [("lang", f.too_long), ("komplex", f.too_complex), ("viele Parameter", f.too_many_params),
           ("tief geschachtelt", f.too_deep)]
    return [title for title, active in res if active]


class MetricsView:

    def __init__(self, owner, params: dict):
        self.owner = owner
        self.params = {k: v for k, v in params.items() if k != 'refresh'}
        self.directory = clean_dir(self.params.get('dir', ''))

    # --- Links ---

    def url(self, directory: str, **kwargs) -> str:
        return self.owner.link(self.owner.part_metrics, dir=directory, **kwargs)

    def dir_link(self, directory: str, title: str = None, tab: str = None) -> str:
        tab = tab or self.params.get('tab', 'tree')
        return w.a(w.s(title or directory or '/'), self.url(directory, tab=tab),
                   hint=f"Metriken für {directory or 'das ganze Projekt'} anzeigen")

    def file_link(self, path: str, line: int = None) -> str:
        return self.owner.link_file(path) + (f':{line}' if line else '')

    # --- Seite ---

    def render(self, p: base.Page, metrics: ProjectMetrics, computed_at: float = None):
        m = metrics.subset(self.directory)
        p.h1("Metrics: " + w.s(self.owner.type))
        self.part_header(p, computed_at)
        with p.tabs(link=self.url(self.directory), params=self.params) as t:
            with t("Übersicht", id='overview'):
                self.part_overview(p, m)
            with t("Verzeichnisse", id='tree'):
                self.part_tree(p, m)
            with t("Funktionen", id='functions'):
                self.part_functions(p, m)
            with t("Dateien", id='files'):
                self.part_files(p, m)
            with t("Hotspots", id='hotspots'):
                self.part_hotspots(p, m)
            with t("Sprachen", id='languages'):
                self.part_languages(p, m)

    def part_header(self, p: base.Page, computed_at: float = None):
        crumbs = [self.dir_link('', self.owner.type)]
        parts = self.directory.split('/') if self.directory else []
        for i, part in enumerate(parts):
            crumbs.append(self.dir_link('/'.join(parts[:i + 1]), part))
        p.div("Verzeichnis: " + ' / '.join(crumbs))
        age = f"berechnet vor {int(time.time() - computed_at)} s · " if computed_at else ''
        history = ''
        if hasattr(self.owner, 'part_metrics_history'):
            history = ' · ' + w.a("Verlauf", self.owner.link(self.owner.part_metrics_history),
                                  hint="Entwicklung der Metriken je Monat (nweb-Persistence)")
        p.div(age + w.a("Neu berechnen", self.url(self.directory, tab=self.params.get('tab', 'overview'), refresh=1),
                        hint="Metriken neu berechnen (sonst werden sie einige Minuten zwischengespeichert)") + history,
              style='font-size: 0.85em; opacity: 0.8; margin-bottom: 8px;')

    # --- Übersicht ---

    def part_overview(self, p: base.Page, m: ProjectMetrics):
        if not m.files:
            p.div("Keine Quelltextdateien in diesem Verzeichnis.")
            return
        with p.section(h="Umfang"):
            p.prop("Dateien", f"{len(m.files)} (davon {sum(1 for f in m.files if f.is_test)} Test-Dateien)")
            p.prop("Lines of Code", m.total('code'))
            p.prop("Kommentarzeilen", f"{m.total('comment')} ({pct(m.comment_ratio())})")
            p.prop("Leerzeilen / gesamt", f"{m.total('blank')} / {m.total('lines')}")
            p.prop("Klassen / Funktionen", f"{m.classes} / {len(m.functions)} (inkl. Lambdas, analysiert für "
                                           f"{', '.join(analyzed_languages())})")
            p.prop("TODOs", w.a(str(m.total('todos')), self.owner.link(self.owner.part_tasks),
                                hint="TODO-Liste anzeigen"))
        with p.section(h="Funktionen"):
            p.prop("Länge Ø / Median", f"{m.avg('lines'):.1f} / {m.median('lines'):g} Zeilen")
            p.prop("Komplexität Ø / Median", f"{m.avg('complexity'):.2f} / {m.median('complexity'):g}")
            p.prop("Parameter Ø", f"{m.avg('params'):.2f}")
            p.prop("Schachtelung max.", max((f.depth for f in m.functions), default=0))
        self.part_quality(p, m)
        self.part_distribution(p, m)
        if m.parse_errors:
            with p.section(h="Nicht analysierbar"):
                p.ul(m.parse_errors, escape=True)

    def part_quality(self, p: base.Page, m: ProjectMetrics):
        c = m.counts()
        with p.section(h="Qualität"):
            p.prop("Lange Funktionen", limit_badge(c['long_functions'], f"mehr als {MAX_FUNCTION_LINES} Zeilen"))
            p.prop("Komplexe Funktionen", limit_badge(c['complex_functions'], f"Komplexität über {MAX_COMPLEXITY}"))
            p.prop("Viele Parameter", limit_badge(c['many_params'], f"mehr als {MAX_PARAMS} Parameter"))
            p.prop("Tief geschachtelt", limit_badge(c['deep_functions'], f"Schachtelung über {MAX_DEPTH}"))
            p.prop("Große Dateien", limit_badge(c['large_files'], f"mehr als {MAX_FILE_LINES} Zeilen"))
            dup = m.duplication_ratio()
            p.prop("Duplizierter Code", w.badge(pct(dup), 'warn' if dup > 0.05 else 'success',
                                                hint="Anteil der Code-Zeilen in mehrfach vorkommenden Blöcken "
                                                     "(6 Zeilen)"))
            p.prop("Test-Anteil", w.badge(pct(m.test_ratio()), 'info',
                                          hint="Anteil Code in Test-Dateien (tests/, test_*.py, *Test.java, ...)"))

    def part_distribution(self, p: base.Page, m: ProjectMetrics):
        dist = m.complexity_distribution()
        total = sum(dist.values()) or 1
        rows = [[w.s(title), count, pct(count / total), bar(count / total, f"{count} Funktionen")]
                for title, count in dist.items()]
        with p.section(h="Verteilung der Komplexität"):
            p(w.table(rows))

    # --- Verzeichnisse ---

    def part_tree(self, p: base.Page, m: ProjectMetrics):
        if self.directory:
            parent = self.directory.rpartition('/')[0]
            p.div(self.dir_link(parent, ".. (übergeordnetes Verzeichnis)", 'tree'))
        rows = children(m, self.directory)
        total = m.total('code') or 1
        for row in rows:
            row['share'] = row['code'] / total
        cols = [
            Grid.col('name', "Name", html=True, value=self.tree_name),
            Grid.col('files', "Dateien"),
            Grid.col('code', "Code"),
            Grid.col('share', "Anteil", html=True, value=lambda r: bar(r['share'], pct(r['share']))),
            Grid.col('functions', "Funktionen"),
            Grid.col('complexity', "Komplexität Σ"),
            Grid.col('max_complexity', "Max."),
            Grid.col('long_functions', "Lange F."),
            Grid.col('complex_functions', "Komplexe F."),
            Grid.col('duplication', "Duplikate", value=lambda r: pct(r['duplication'])),
            Grid.col('test_code', "Test-Code"),
        ]
        if m.has_git:
            cols.append(Grid.col('commits', "Commits"))
        p.grid(rows, cols, self.params, empty="Keine Quelltextdateien", prefix='t_')

    def tree_name(self, row: dict) -> str:
        if row['is_dir']:
            return '📁 ' + self.dir_link(row['path'], row['name'] + '/', 'tree')
        return self.file_link(row['path'])

    # --- Funktionen, Dateien, Hotspots, Sprachen ---

    def part_functions(self, p: base.Page, m: ProjectMetrics):
        p.div(f"Grenzwerte: Länge > {MAX_FUNCTION_LINES}, Komplexität > {MAX_COMPLEXITY}, "
              f"Parameter > {MAX_PARAMS}, Schachtelung > {MAX_DEPTH}", style='font-size: 0.85em; opacity: 0.8;')
        p.grid(sorted(m.functions, key=lambda f: -f.complexity), [
            Grid.col('name', "Funktion"),
            Grid.col('language', "Sprache"),
            Grid.col('path', "Datei", html=True, value=lambda f: self.file_link(f.path, f.line),
                     sort=lambda f: (f.path, f.line)),
            Grid.col('lines', "Zeilen"),
            Grid.col('complexity', "Komplexität"),
            Grid.col('params', "Parameter"),
            Grid.col('depth', "Schachtelung"),
            Grid.col('problems', "Auffällig", sortable=False, value=lambda f: ', '.join(problems(f))),
        ], self.params, page_size=25, search=True, empty="Keine Funktionen", prefix='f_',
            filters={'lang': ("Sprache", lambda f: f.language), 'problem': ("Auffällig", problems)},
            count="{shown} / {total} Funktionen")

    def part_files(self, p: base.Page, m: ProjectMetrics):
        cols = [
            Grid.col('path', "Datei", html=True, value=lambda f: self.file_link(f.path)),
            Grid.col('language', "Sprache"),
            Grid.col('code', "Code"),
            Grid.col('comment', "Kommentar"),
            Grid.col('functions', "Funktionen"),
            Grid.col('max_complexity', "Max. Komplexität"),
            Grid.col('duplicated', "Duplikate", value=lambda f: pct(f.duplicated / f.code) if f.code else '0%',
                     sort=lambda f: f.duplicated / f.code if f.code else 0),
            Grid.col('todos', "TODOs"),
        ]
        if m.has_git:
            cols.append(Grid.col('commits', "Commits"))
        p.grid(sorted(m.files, key=lambda f: -f.code), cols, self.params, page_size=25, search=True, prefix='d_',
               filters={'lang': ("Sprache", lambda f: f.language),
                        'kind': ("Art", lambda f: "Test" if f.is_test else "Code")},
               count="{shown} / {total} Dateien")

    def part_hotspots(self, p: base.Page, m: ProjectMetrics):
        if not m.has_git:
            p.div("Kein git-Repository – Hotspots brauchen die Änderungshistorie.")
            return
        p.div(f"Hotspot = Commits seit {SINCE} × Summe der Komplexität. Oft geänderter, komplexer Code ist am "
              f"ehesten fehleranfällig und lohnt sich zum Refactoring.", style='font-size: 0.85em; opacity: 0.8;')
        p.grid(m.hotspots(), [
            Grid.col('path', "Datei", html=True, value=lambda f: self.file_link(f.path)),
            Grid.col('commits', "Commits"),
            Grid.col('complexity', "Komplexität Σ"),
            Grid.col('hotspot', "Hotspot"),
            Grid.col('code', "Code"),
        ], self.params, empty="Keine geänderten Dateien mit Funktionen", prefix='h_')

    def part_languages(self, p: base.Page, m: ProjectMetrics):
        p.grid(m.by_language(), [Grid.col('language', "Sprache"), Grid.col('files', "Dateien"),
                                 Grid.col('code', "Code"), Grid.col('comment', "Kommentar"),
                                 Grid.col('blank', "Leer"), Grid.col('lines', "Gesamt"),
                                 Grid.col('functions', "Funktionen")], self.params, prefix='l_')
