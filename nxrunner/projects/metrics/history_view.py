"""
Auswertung des Metrik-Verlaufs: Diagramme je Kennzahl, Tabelle je Monat, Nachtragen aus git

Der Besitzer (z.B. nxrunner.projects.dev:ProjectDir) stellt type, link(), part_metrics, part_metrics_history und
action_btn_parametric() bereit.
"""
import time
from datetime import datetime
from typing import List, Optional

from nwebclient import base
from nwebclient import web as w

from nxrunner.projects.metrics.history import SOURCE_LIVE, months_between
from nxrunner.projects.metrics.view import pct

Grid = w.Grid

# (Schluessel in summary, Titel, Format, mehr ist besser)
METRICS = [
    ('code', "Lines of Code", '{:,.0f}', None),
    ('files', "Dateien", '{:,.0f}', None),
    ('functions', "Funktionen", '{:,.0f}', None),
    ('avg_complexity', "Ø Komplexität", '{:.2f}', False),
    ('complex_functions', "Komplexe Funktionen", '{:,.0f}', False),
    ('long_functions', "Lange Funktionen", '{:,.0f}', False),
    ('duplication_ratio', "Duplizierter Code", 'pct', False),
    ('test_ratio', "Test-Anteil", 'pct', True),
    ('comment_ratio', "Kommentaranteil", 'pct', True),
    ('todos', "TODOs", '{:,.0f}', False),
]
MONTHS_HINT = ("Anzahl Monate vor dem aktuellen, die geprüft werden (1–240). "
               "-1 = alle Monate seit dem ersten Commit")

CHART_KEYS = ['code', 'avg_complexity', 'complex_functions', 'duplication_ratio', 'test_ratio', 'todos']


def fmt(value, spec: str) -> str:
    if value is None:
        return '–'
    return pct(value) if spec == 'pct' else spec.format(value).replace(',', '.')


def values(rows: List[dict], key: str) -> list:
    """ (Monat, Wert, Quelle, Hinweis fuer den Tooltip) """
    return [(r['month'], r['summary'].get(key), r['source'], r.get('note', ''))
            for r in rows if r['summary'].get(key) is not None]


def chart(rows: List[dict], key: str, title: str, spec: str, width=300, height=90) -> str:
    """ Liniendiagramm als SVG; ausgefuellte Punkte = live gemessen, hohle = aus git ermittelt """
    pts = values(rows, key)
    if len(pts) < 2:
        return ''
    lo, hi = min(p[1] for p in pts), max(p[1] for p in pts)
    span = (hi - lo) or 1
    pad, top = 6, 18

    def xy(i, v):
        return pad + i * (width - 2 * pad) / (len(pts) - 1), top + (1 - (v - lo) / span) * (height - top - pad - 12)
    coords = [xy(i, p[1]) for i, p in enumerate(pts)]
    line = ' '.join(f'{x:.1f},{y:.1f}' for x, y in coords)
    dots = ''.join(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3" stroke="#4a90d9" stroke-width="1.5" '
                   f'fill="{"#4a90d9" if src == SOURCE_LIVE else "white"}"><title>{w.s(m)}: {w.s(fmt(v, spec))}'
                   f'{" (git)" if src != SOURCE_LIVE else ""}{" – " + w.s(note) if note else ""}</title></circle>'
                   for (x, y), (m, v, src, note) in zip(coords, pts))
    return (f'<svg width="{width}" height="{height}" style="margin: 4px 12px 8px 0; font: 11px sans-serif;">'
            f'<text x="{pad}" y="12" font-weight="bold" fill="currentColor">{w.s(title)}</text>'
            f'<text x="{width - pad}" y="12" text-anchor="end" fill="currentColor" opacity=".7">'
            f'{w.s(fmt(lo, spec))} – {w.s(fmt(hi, spec))}</text>'
            f'<polyline points="{line}" fill="none" stroke="#4a90d9" stroke-width="2"/>{dots}'
            f'<text x="{pad}" y="{height - 1}" fill="currentColor" opacity=".7">{w.s(pts[0][0])}</text>'
            f'<text x="{width - pad}" y="{height - 1}" text-anchor="end" fill="currentColor" opacity=".7">'
            f'{w.s(pts[-1][0])}</text></svg>')


def total_rows(rows: List[dict], key: str = 'code') -> List[dict]:
    """
    Summe von key ueber alle Projekte je Monat (Zeilen aus MetricsHistory.all_rows()). Fehlt einem Projekt ein
    Monat, zaehlt sein letzter bekannter Stand (fortgeschrieben); vor seinem ersten Eintrag zaehlt es nicht.
    Quelle der Summe: live nur, wenn alle beteiligten Werte in diesem Monat live gemessen wurden.
    """
    if not rows:
        return []
    by_project = {}
    for r in rows:
        if r['summary'].get(key) is not None:
            by_project.setdefault(r['project'], {})[r['month']] = r
    months = months_between(min(r['month'] for r in rows), max(r['month'] for r in rows))
    res, last = [], {}
    for month in months:
        exact = 0
        for project, entries in by_project.items():
            if month in entries:
                last[project] = entries[month]
                exact += 1
        total = sum(r['summary'][key] for r in last.values())
        live = exact == len(last) and all(r['source'] == SOURCE_LIVE for r in last.values())
        note = f"{len(last)} Projekte" + (f", {len(last) - exact} fortgeschrieben" if exact < len(last) else '')
        res.append(dict(month=month, summary={key: total}, source=SOURCE_LIVE if live else 'git', note=note))
    return res


def delta(prev, cur, spec: str, better_up: Optional[bool]) -> str:
    if prev is None or cur is None or prev == cur:
        return '±0'
    diff = cur - prev
    text = ('+' if diff > 0 else '−') + fmt(abs(diff), spec)
    if better_up is None:
        return text
    return w.badge(text, 'success' if (diff > 0) == better_up else 'warn')


class HistoryView:

    def __init__(self, owner, params: dict):
        self.owner = owner
        self.params = params

    def render(self, p: base.Page, rows: Optional[List[dict]], status: Optional[dict]):
        p.h1("Metrik-Verlauf: " + w.s(self.owner.type))
        p.div(w.a("← Aktuelle Metriken", self.owner.link(self.owner.part_metrics), hint="Zur Metrik-Übersicht"))
        if rows is None:
            p.div("Keine nweb-Persistence verfügbar (Arg DB setzen) – der Verlauf kann nicht gespeichert werden.")
            return
        self.part_backfill(p, status)
        if not rows:
            p.div("Noch keine Einträge. Beim Anzeigen der Metriken wird je Monat ein Eintrag gespeichert, "
                  "frühere Monate lassen sich aus der git-Historie ermitteln.")
            return
        self.part_changes(p, rows)
        with p.section(h="Entwicklung"):
            p.div("Ausgefüllte Punkte: beim Anzeigen gemessen, hohle Punkte: aus der git-Historie ermittelt.",
                  style='font-size: 0.85em; opacity: 0.8;')
            p(''.join(chart(rows, key, title, spec) for key, title, spec, _ in METRICS if key in CHART_KEYS))
        with p.section(h="Je Monat"):
            self.part_table(p, rows)

    def part_changes(self, p: base.Page, rows: List[dict]):
        cur = rows[-1]
        prev = rows[-2] if len(rows) > 1 else None
        title = f"Stand {cur['month']}" + (f" im Vergleich zu {prev['month']}" if prev else '')
        with p.section(h=title):
            for key, name, spec, better_up in METRICS:
                value = fmt(cur['summary'].get(key), spec)
                if prev is not None:
                    value += ' ' + delta(prev['summary'].get(key), cur['summary'].get(key), spec, better_up)
                p.prop(name, value)

    def part_table(self, p: base.Page, rows: List[dict]):
        cols = [Grid.col('month', "Monat"),
                Grid.col('source', "Quelle", html=True, value=self.source_badge)]
        for key, title, spec, _ in METRICS:
            cols.append(Grid.col(key, title, value=lambda r, k=key, s=spec: fmt(r['summary'].get(k), s),
                                 sort=lambda r, k=key: r['summary'].get(k) or 0))
        p.grid(list(reversed(rows)), cols, self.params, prefix='m_')

    @staticmethod
    def source_badge(row: dict) -> str:
        if row['source'] == SOURCE_LIVE:
            created = datetime.fromtimestamp(row['created']).strftime('%d.%m.%Y %H:%M') if row['created'] else ''
            return w.badge("live", 'info', hint=f"beim Anzeigen gemessen am {created}")
        when = datetime.fromtimestamp(row['commit_date']).strftime('%d.%m.%Y') if row['commit_date'] else ''
        return w.badge("git", 'default', hint=f"aus Commit {row['commit'][:10]} vom {when}")

    def part_backfill(self, p: base.Page, status: Optional[dict]):
        with p.section(h="Fehlende Monate aus git ermitteln"):
            if status and status.get('running'):
                p.div(f"Läuft: {status['done']} von {status['total']} Monaten, aktuell {status['current']} – "
                      + w.a("aktualisieren", self.owner.link(self.owner.part_metrics_history),
                            hint="Seite neu laden, um den Fortschritt zu sehen"))
                return
            p('<label title="' + w.s(MONTHS_HINT) + '">Monate zurück: <input type="number" id="metrics_months" '
              'value="12" min="-1" max="240" style="width: 5em;" title="' + w.s(MONTHS_HINT) + '"></label> ')
            p(self.owner.action_btn_parametric(
                "Ermitteln", {'type': self.owner.type, 'op': 'metrics_backfill', 'months': '#metrics_months'},
                hint="Für jeden fehlenden Monat den letzten Commit vor Monatsende analysieren "
                     "(läuft im Hintergrund, vorhandene Einträge bleiben). -1 = alle Monate seit dem ersten Commit"))
            if status and status.get('finished'):
                self.part_backfill_result(p, status)

    @staticmethod
    def part_backfill_result(p: base.Page, status: dict):
        ago = int(time.time() - status['finished'])
        p.div(f"Letzter Lauf vor {ago} s: {len(status['saved'])} Monate gespeichert"
              + (f", {len(status['skipped'])} ohne Commit" if status['skipped'] else '')
              + (f", {len(status['errors'])} Fehler" if status['errors'] else ''),
              style='font-size: 0.85em; opacity: 0.8;')
        if status['errors']:
            p.ul(status['errors'], escape=True)
