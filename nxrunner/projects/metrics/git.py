"""
Aenderungshaeufigkeit (Churn) aus der git-Historie
"""
import os.path
import subprocess
from collections import Counter
from typing import Dict, Optional

SINCE = '12 months ago'


def commit_counts(path: str, since: str = SINCE) -> Optional[Dict[str, int]]:
    """
    :return: {Pfad relativ zu path: Anzahl Commits seit since}, None wenn kein git-Repository
    """
    if not os.path.isdir(path):
        return None
    try:
        res = subprocess.run(['git', 'log', f'--since={since}', '--format=', '--name-only', '--no-renames',
                              '--relative'], cwd=path, capture_output=True, text=True, encoding='utf-8',
                             errors='replace', timeout=60)
    except (OSError, subprocess.SubprocessError):
        return None
    if res.returncode != 0:
        return None
    return dict(Counter(line.strip() for line in res.stdout.splitlines() if line.strip()))
