"""
Aggregation der Metriken je Verzeichnis fuer die Drill-down-Ansicht
"""
from typing import Dict, List

from nxrunner.projects.metrics.model import ProjectMetrics, in_dir

_SUM_KEYS = ('files', 'code', 'comment', 'functions', 'complexity', 'duplicated', 'commits', 'hotspot', 'test_code',
             'long_functions', 'complex_functions')


def _child(path: str, directory: str):
    """ :return: (Name des direkten Kindes, ist Verzeichnis) """
    rest = path[len(directory.rstrip('/')) + 1:] if directory else path
    name, _, tail = rest.partition('/')
    return name, tail != ''


def _new_row(directory: str, name: str, is_dir: bool) -> dict:
    path = f'{directory.rstrip("/")}/{name}' if directory else name
    return dict(name=name, path=path, is_dir=is_dir, max_complexity=0, **{k: 0 for k in _SUM_KEYS})


def children(metrics: ProjectMetrics, directory: str = '') -> List[dict]:
    """
    Direkte Unterverzeichnisse und Dateien von directory mit summierten Kennzahlen,
    Verzeichnisse zuerst, dann nach Code-Zeilen absteigend
    """
    rows: Dict[str, dict] = {}
    for f in metrics.files:
        if not in_dir(f.path, directory):
            continue
        name, is_dir = _child(f.path, directory)
        row = rows.setdefault(name, _new_row(directory, name, is_dir))
        row['files'] += 1
        for key in ('code', 'comment', 'functions', 'complexity', 'duplicated', 'commits', 'hotspot'):
            row[key] += getattr(f, key)
        row['test_code'] += f.code if f.is_test else 0
        row['max_complexity'] = max(row['max_complexity'], f.max_complexity)
    for fn in metrics.functions:
        if in_dir(fn.path, directory):
            row = rows.get(_child(fn.path, directory)[0])
            if row is not None:
                row['long_functions'] += 1 if fn.too_long else 0
                row['complex_functions'] += 1 if fn.too_complex else 0
    for row in rows.values():
        row['duplication'] = row['duplicated'] / row['code'] if row['code'] else 0.0
    return sorted(rows.values(), key=lambda r: (not r['is_dir'], -r['code']))
