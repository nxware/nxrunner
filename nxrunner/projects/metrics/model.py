"""
Datenmodell der Code-Metriken: Datei, Funktion und Projekt (bzw. Ausschnitt eines Verzeichnisses)
"""
import re
from dataclasses import dataclass, field, asdict
from statistics import median
from typing import Dict, List

# Grenzwerte, ab denen etwas auffaellig ist (Funktionslaenge siehe AGENTS.md)
MAX_FUNCTION_LINES = 50
MAX_COMPLEXITY = 10
MAX_PARAMS = 5
MAX_DEPTH = 4
MAX_FILE_LINES = 500

# Klassen der Komplexitaetsverteilung: (Titel, obere Grenze inkl.)
COMPLEXITY_BUCKETS = [("1–5 einfach", 5), ("6–10 mittel", 10), ("11–20 komplex", 20), ("> 20 sehr komplex", None)]

_TEST_PATH = re.compile(r'(^|/)(tests?|spec|specs|__tests__)/|(^|/)test_[^/]*$|_test\.\w+$|Tests?\.\w+$'
                        r'|\.(test|spec)\.\w+$')


def is_test_path(path: str) -> bool:
    return _TEST_PATH.search(path.replace('\\', '/')) is not None


@dataclass
class FileMetrics:
    path: str
    ext: str
    language: str = ''
    lines: int = 0
    code: int = 0
    comment: int = 0
    blank: int = 0
    todos: int = 0
    classes: int = 0
    functions: int = 0
    complexity: int = 0      # Summe der Funktionen
    max_complexity: int = 0
    duplicated: int = 0      # Code-Zeilen in duplizierten Bloecken
    commits: int = 0         # Commits im Betrachtungszeitraum (git)
    is_test: bool = False

    @property
    def hotspot(self) -> int:
        """ Aenderungshaeufigkeit x Komplexitaet: oft geaenderter, komplexer Code ist riskant """
        return self.commits * self.complexity


@dataclass
class FunctionMetrics:
    """ Funktion, Methode oder Lambda; lines inkl. Kopfzeile, complexity nach McCabe, depth = max. Schachtelung """
    path: str
    name: str
    line: int
    lines: int
    complexity: int
    language: str = ''
    params: int = 0
    depth: int = 0

    @property
    def too_long(self) -> bool:
        return self.lines > MAX_FUNCTION_LINES

    @property
    def too_complex(self) -> bool:
        return self.complexity > MAX_COMPLEXITY

    @property
    def too_many_params(self) -> bool:
        return self.params > MAX_PARAMS

    @property
    def too_deep(self) -> bool:
        return self.depth > MAX_DEPTH


def in_dir(path: str, directory: str) -> bool:
    return directory == '' or path.startswith(directory.rstrip('/') + '/')


@dataclass
class ProjectMetrics:
    files: List[FileMetrics] = field(default_factory=list)
    functions: List[FunctionMetrics] = field(default_factory=list)
    parse_errors: List[str] = field(default_factory=list)
    has_git: bool = False

    @property
    def classes(self) -> int:
        return self.total('classes')

    def total(self, key: str) -> int:
        return sum(getattr(f, key) for f in self.files)

    def subset(self, directory: str) -> 'ProjectMetrics':
        """ Metriken nur fuer Dateien unterhalb von directory (relativer Pfad, '' = alles) """
        if directory == '':
            return self
        return ProjectMetrics([f for f in self.files if in_dir(f.path, directory)],
                              [f for f in self.functions if in_dir(f.path, directory)],
                              [e for e in self.parse_errors if in_dir(e, directory)], self.has_git)

    def by_language(self) -> List[dict]:
        res = {}
        for f in self.files:
            row = res.setdefault(f.language, dict(language=f.language, files=0, lines=0, code=0, comment=0,
                                                  blank=0, functions=0))
            row['files'] += 1
            for key in ('lines', 'code', 'comment', 'blank', 'functions'):
                row[key] += getattr(f, key)
        return sorted(res.values(), key=lambda r: -r['code'])

    # --- Listen ---

    def largest_files(self, n=15) -> List[FileMetrics]:
        return sorted(self.files, key=lambda f: -f.code)[:n]

    def large_files(self) -> List[FileMetrics]:
        return sorted([f for f in self.files if f.lines > MAX_FILE_LINES], key=lambda f: -f.lines)

    def hotspots(self, n=20) -> List[FileMetrics]:
        return sorted([f for f in self.files if f.hotspot > 0], key=lambda f: -f.hotspot)[:n]

    def long_functions(self) -> List[FunctionMetrics]:
        return sorted([f for f in self.functions if f.too_long], key=lambda f: -f.lines)

    def complex_functions(self) -> List[FunctionMetrics]:
        return sorted([f for f in self.functions if f.too_complex], key=lambda f: -f.complexity)

    def conspicuous_functions(self) -> List[FunctionMetrics]:
        """ Funktionen, die mindestens einen Grenzwert ueberschreiten """
        res = [f for f in self.functions if f.too_long or f.too_complex or f.too_many_params or f.too_deep]
        return sorted(res, key=lambda f: -f.complexity)

    # --- Kennzahlen ---

    def avg(self, key: str) -> float:
        return sum(getattr(f, key) for f in self.functions) / len(self.functions) if self.functions else 0.0

    def median(self, key: str) -> float:
        return float(median(getattr(f, key) for f in self.functions)) if self.functions else 0.0

    def avg_function_lines(self) -> float:
        return self.avg('lines')

    def avg_complexity(self) -> float:
        return self.avg('complexity')

    def ratio(self, part: int, whole: int) -> float:
        return part / whole if whole else 0.0

    def comment_ratio(self) -> float:
        return self.ratio(self.total('comment'), self.total('code') + self.total('comment'))

    def duplication_ratio(self) -> float:
        return self.ratio(self.total('duplicated'), self.total('code'))

    def test_ratio(self) -> float:
        """ Anteil Test-Code am Code """
        return self.ratio(sum(f.code for f in self.files if f.is_test), self.total('code'))

    def complexity_distribution(self) -> Dict[str, int]:
        res = {title: 0 for title, _ in COMPLEXITY_BUCKETS}
        for fn in self.functions:
            for title, limit in COMPLEXITY_BUCKETS:
                if limit is None or fn.complexity <= limit:
                    res[title] += 1
                    break
        return res

    def counts(self) -> Dict[str, int]:
        """ Anzahl Funktionen/Dateien ueber den Grenzwerten """
        return dict(long_functions=len(self.long_functions()), complex_functions=len(self.complex_functions()),
                    many_params=sum(1 for f in self.functions if f.too_many_params),
                    deep_functions=sum(1 for f in self.functions if f.too_deep),
                    large_files=len(self.large_files()))

    def summary(self) -> dict:
        return dict(files=len(self.files), lines=self.total('lines'), code=self.total('code'),
                    comment=self.total('comment'), blank=self.total('blank'), todos=self.total('todos'),
                    classes=self.classes, functions=len(self.functions), **self.counts(),
                    avg_function_lines=round(self.avg('lines'), 1), median_function_lines=self.median('lines'),
                    avg_complexity=round(self.avg('complexity'), 2), median_complexity=self.median('complexity'),
                    avg_params=round(self.avg('params'), 2), max_depth=max((f.depth for f in self.functions), default=0),
                    comment_ratio=round(self.comment_ratio(), 3), duplication_ratio=round(self.duplication_ratio(), 3),
                    test_ratio=round(self.test_ratio(), 3), complexity_distribution=self.complexity_distribution(),
                    languages=self.by_language())

    def to_dict(self) -> dict:
        return dict(summary=self.summary(), files=[asdict(f) for f in self.files],
                    functions=[asdict(f) for f in self.functions], parse_errors=self.parse_errors)
