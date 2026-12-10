"""
Verlauf der Projekt-Metriken in der nweb-Persistence

Tabelle project_metrics: hoechstens ein Eintrag je Projekt und Monat (Primaerschluessel project, month).
data enthaelt ProjectMetrics.summary() als JSON, source sagt, woher der Eintrag stammt:
  live = beim Anzeigen der Metriken berechnet, git = nachtraeglich aus dem Commit am Monatsende ermittelt
"""
import json
import time
from datetime import datetime, timedelta
from typing import List

from nxrunner.projects.metrics.git import month_start, next_month

TABLE = 'project_metrics'
SOURCE_LIVE = 'live'
SOURCE_GIT = 'git'


def month_of(ts: float = None) -> str:
    return datetime.fromtimestamp(time.time() if ts is None else ts).strftime('%Y-%m')


def months_between(first: str, last: str) -> List[str]:
    """ Monate von first bis last (jeweils inkl.) """
    res, month = [], first
    while month <= last:
        res.append(month)
        month = next_month(month)
    return res


def previous_months(count: int, before: str = None) -> List[str]:
    """ die count Monate vor before (Standard: aktueller Monat), aufsteigend """
    res, month = [], before or month_of()
    for _ in range(count):
        month = (month_start(month) - timedelta(days=1)).strftime('%Y-%m')
        res.append(month)
    return list(reversed(res))


class MetricsHistory:
    """ Zugriff auf project_metrics fuer ein Projekt; nw = nweb-Persistence mit dml/select """

    _CREATED_FLAG = '_project_metrics_table'

    def __init__(self, nw, project: str):
        self.nw = nw
        self.project = project
        self.create_table()

    def create_table(self):
        """ CREATE TABLE IF NOT EXISTS, je Persistence-Objekt nur einmal (Merker am Objekt) """
        if getattr(self.nw, self._CREATED_FLAG, False):
            return
        self.nw.dml(f"""CREATE TABLE IF NOT EXISTS {TABLE} (
            project varchar(255) NOT NULL,
            month varchar(7) NOT NULL,
            path varchar(1024),
            source varchar(16) NOT NULL,
            commit_hash varchar(64),
            commit_date INTEGER,
            created INTEGER NOT NULL,
            data TEXT NOT NULL,
            PRIMARY KEY (project, month)
        )""")
        try:
            setattr(self.nw, self._CREATED_FLAG, True)
        except AttributeError:
            pass  # Objekt ohne eigene Attribute: dann jedes Mal CREATE TABLE IF NOT EXISTS

    def months(self) -> set:
        return {r[0] for r in self.nw.select(f"SELECT month FROM {TABLE} WHERE project = ?", [self.project])}

    def has(self, month: str) -> bool:
        return month in self.months()

    def save(self, month: str, summary: dict, source: str, path: str = '', commit: str = None,
             commit_date: int = None):
        """ Eintrag des Monats anlegen bzw. ersetzen """
        self.nw.dml(f"DELETE FROM {TABLE} WHERE project = ? AND month = ?", [self.project, month])
        self.nw.dml(f"INSERT INTO {TABLE} (project, month, path, source, commit_hash, commit_date, created, data) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [self.project, month, path, source, commit, commit_date, int(time.time()),
                     json.dumps(summary, default=str)])

    def save_if_missing(self, month: str, summary: dict, source: str, **kwargs) -> bool:
        if self.has(month):
            return False
        self.save(month, summary, source, **kwargs)
        return True

    def delete(self, month: str):
        self.nw.dml(f"DELETE FROM {TABLE} WHERE project = ? AND month = ?", [self.project, month])

    def rows(self) -> List[dict]:
        """ alle Eintraege des Projekts, nach Monat aufsteigend """
        rows = self.nw.select(f"SELECT month, source, commit_hash, commit_date, created, data FROM {TABLE} "
                              "WHERE project = ? ORDER BY month", [self.project])
        return [row_dict(self.project, *r) for r in rows]

    @staticmethod
    def all_rows(nw) -> List[dict]:
        """ alle Eintraege aller Projekte, nach Monat und Projekt sortiert """
        MetricsHistory(nw, '')
        rows = nw.select(f"SELECT project, month, source, commit_hash, commit_date, created, data FROM {TABLE} "
                         "ORDER BY month, project")
        return [row_dict(*r) for r in rows]

    @staticmethod
    def latest_all(nw) -> List[dict]:
        """ juengster Eintrag je Projekt (fuer die Projekt-Uebersicht) """
        MetricsHistory(nw, '')
        rows = nw.select(f"SELECT t.project, t.month, t.source, t.commit_hash, t.commit_date, t.created, t.data "
                         f"FROM {TABLE} t JOIN (SELECT project, MAX(month) AS m FROM {TABLE} GROUP BY project) l "
                         "ON t.project = l.project AND t.month = l.m ORDER BY t.project")
        return [row_dict(*r) for r in rows]


def row_dict(project, month, source, commit, commit_date, created, data) -> dict:
    try:
        summary = json.loads(data)
    except (TypeError, ValueError):
        summary = {}
    return dict(project=project, month=month, source=source, commit=commit or '', commit_date=commit_date,
                created=created, summary=summary)
