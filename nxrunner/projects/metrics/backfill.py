"""
Fehlende Monate des Metrik-Verlaufs aus der git-Historie ermitteln

Fuer jeden fehlenden Monat wird der letzte Commit vor Monatsende genommen, dessen Dateien per git archive
im Speicher gelesen (kein Checkout) und wie gewohnt analysiert. Laeuft in einem Hintergrund-Thread,
der Fortschritt steht in status.
"""
import threading
import time
from typing import Callable, List

from nxrunner.projects.metrics.git import (commit_at_month_end, commit_counts_before, first_commit_month,
                                           snapshot)
from nxrunner.projects.metrics.history import SOURCE_GIT, MetricsHistory, months_between, previous_months


ALL_MONTHS = -1


def missing_months(history: MetricsHistory, path: str, count: int) -> List[str]:
    """
    fehlende Monate unter den count Monaten vor dem aktuellen, nicht vor dem ersten Commit;
    count < 0 (ALL_MONTHS): alle Monate seit dem ersten Commit
    """
    first = first_commit_month(path)
    if first is None:
        return []
    existing = history.months()
    if count < 0:
        last = previous_months(1)[0]
        candidates = months_between(first, last) if first <= last else []
    else:
        candidates = previous_months(count)
    return [m for m in candidates if m >= first and m not in existing]


class Backfill:
    """
    :param accept: Filter fuer relative Pfade (Quelltext, nicht ausgeschlossen)
    """

    def __init__(self, path: str, history: MetricsHistory, accept: Callable[[str], bool], months: List[str]):
        self.path = path
        self.history = history
        self.accept = accept
        self.months = list(months)
        self.thread = None
        self.status = dict(running=False, total=len(self.months), done=0, current='', saved=[], skipped=[],
                           errors=[], started=None, finished=None)

    def start(self) -> 'Backfill':
        self.status.update(running=True, started=time.time())
        self.thread = threading.Thread(target=self.run, name='metrics-backfill', daemon=True)
        self.thread.start()
        return self

    def run(self):
        try:
            for month in self.months:
                self.status['current'] = month
                try:
                    self.process(month)
                except Exception as e:  # ein defekter Monat soll die uebrigen nicht verhindern
                    self.status['errors'].append(f'{month}: {type(e).__name__}: {e}')
                self.status['done'] += 1
        finally:
            self.status.update(running=False, current='', finished=time.time())

    def process(self, month: str):
        found = commit_at_month_end(self.path, month)
        if found is None:
            self.status['skipped'].append(month)
            return
        commit, ts = found
        from nxrunner.projects.metrics import analyze_texts  # zyklischen Import vermeiden
        items = ((rel, data) for rel, data in snapshot(self.path, commit) if self.accept(rel))
        m = analyze_texts(items, commit_counts_before(self.path, ts))
        self.history.save(month, m.summary(), SOURCE_GIT, path=self.path, commit=commit, commit_date=ts)
        self.status['saved'].append(month)
