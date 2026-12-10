"""
git-Anbindung der Metriken:
  - Aenderungshaeufigkeit (Churn) je Datei fuer Hotspots
  - Commit am Ende eines Monats und dessen Dateien, um Metriken nachtraeglich aus der Historie zu ermitteln
"""
import io
import os.path
import subprocess
import tarfile
from collections import Counter
from datetime import datetime, timedelta
from typing import Dict, Iterator, Optional, Tuple

SINCE = '12 months ago'
CHURN_DAYS = 365


def run_git(path: str, *args: str, binary: bool = False, timeout: int = 120):
    """ :return: stdout (str bzw. bytes bei binary) oder None bei Fehler/kein Repository """
    if not os.path.isdir(path):
        return None
    try:
        res = subprocess.run(['git', *args], cwd=path, capture_output=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError):
        return None
    if res.returncode != 0:
        return None
    return res.stdout if binary else res.stdout.decode('utf-8', errors='replace')


def git_date(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M:%S')


def commit_counts(path: str, since: str = SINCE, until: str = None) -> Optional[Dict[str, int]]:
    """
    :return: {Pfad relativ zu path: Anzahl Commits seit since (bis until)}, None wenn kein git-Repository
    """
    args = ['log', f'--since={since}', '--format=', '--name-only', '--no-renames', '--relative']
    if until:
        args.insert(2, f'--until={until}')
    out = run_git(path, *args, timeout=60)
    if out is None:
        return None
    return dict(Counter(line.strip() for line in out.splitlines() if line.strip()))


def commit_counts_before(path: str, ts: float) -> Optional[Dict[str, int]]:
    """ Churn der CHURN_DAYS Tage vor dem Zeitpunkt ts (fuer historische Staende) """
    return commit_counts(path, git_date(ts - CHURN_DAYS * 86400), git_date(ts))


def month_start(month: str) -> datetime:
    return datetime.strptime(month + '-01', '%Y-%m-%d')


def next_month(month: str) -> str:
    d = month_start(month) + timedelta(days=32)
    return d.strftime('%Y-%m')


def commit_at_month_end(path: str, month: str) -> Optional[Tuple[str, int]]:
    """ :return: (Hash, Zeitpunkt) des letzten Commits von HEAD vor Ende von month, None wenn keiner """
    end = month_start(next_month(month)).strftime('%Y-%m-%d 00:00:00')
    out = run_git(path, 'log', '-1', f'--before={end}', '--format=%H %ct', 'HEAD')
    if not out or not out.strip():
        return None
    commit, ts = out.split()
    return commit, int(ts)


def first_commit_month(path: str) -> Optional[str]:
    out = run_git(path, 'log', '--reverse', '--format=%ct', 'HEAD')
    if not out or not out.strip():
        return None
    return datetime.fromtimestamp(int(out.split()[0])).strftime('%Y-%m')


def snapshot(path: str, commit: str) -> Iterator[Tuple[str, bytes]]:
    """
    Dateien des Projektverzeichnisses path im Stand commit als (relativer Pfad, Inhalt),
    per git archive im Speicher (kein Checkout, das Arbeitsverzeichnis bleibt unveraendert)
    """
    prefix = (run_git(path, 'rev-parse', '--show-prefix') or '').strip()
    data = run_git(path, 'archive', '--format=tar', f'{commit}:{prefix}', binary=True, timeout=300)
    if data is None:
        return
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        for member in tar:
            if member.isfile():
                f = tar.extractfile(member)
                if f is not None:
                    yield member.name, f.read()
