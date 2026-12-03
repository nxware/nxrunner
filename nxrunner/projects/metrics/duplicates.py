"""
Erkennung duplizierter Code-Bloecke ueber alle Dateien

Verglichen werden Fenster aus WINDOW aufeinanderfolgenden, normalisierten Code-Zeilen (ohne Leer-, Kommentar-,
Import- und reine Klammerzeilen). Kommt ein Fenster mehrfach vor, zaehlen alle seine Zeilen als dupliziert.
"""
import re
from collections import defaultdict
from typing import Dict, List, Set, Tuple

from nxrunner.projects.metrics.language import Language
from nxrunner.projects.metrics.model import FileMetrics

WINDOW = 6

_TRIVIAL = re.compile(r'^[\W_]*$')
_IMPORT = re.compile(r'^(?:import|from|#include|using|use|package|require|namespace)\b')
_SPACE = re.compile(r'\s+')


def normalized_lines(text: str, lang: Language) -> List[str]:
    res = []
    comments = lang.line_comments()
    for line in text.splitlines():
        s = line.strip()
        if s == '' or _TRIVIAL.match(s) or _IMPORT.match(s) or (comments and s.startswith(comments)):
            continue
        res.append(_SPACE.sub(' ', s))
    return res


class DuplicateFinder:

    def __init__(self, window: int = WINDOW):
        self.window = window
        self.files: List[FileMetrics] = []
        self.windows: Dict[int, List[Tuple[int, int]]] = defaultdict(list)

    def add(self, file: FileMetrics, text: str, lang: Language):
        lines = normalized_lines(text, lang)
        idx = len(self.files)
        self.files.append(file)
        for start in range(len(lines) - self.window + 1):
            self.windows[hash(tuple(lines[start:start + self.window]))].append((idx, start))

    def apply(self):
        """ Setzt FileMetrics.duplicated """
        covered: Dict[int, Set[int]] = defaultdict(set)
        for occurrences in self.windows.values():
            if len(occurrences) > 1:
                for idx, start in occurrences:
                    covered[idx].update(range(start, start + self.window))
        for idx, lines in covered.items():
            self.files[idx].duplicated = len(lines)
