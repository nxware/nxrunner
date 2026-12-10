"""
Code-Metriken fuer Projektverzeichnisse (genutzt von nxrunner.projects.dev:ProjectDir.part_metrics)

  - Zeilen je Datei: gesamt, Code, Kommentar, Leerzeilen, TODOs
  - Zusammenfassung je Sprache
  - Funktionen/Methoden/Lambdas mit Laenge, zyklomatischer Komplexitaet, Parametern und Schachtelungstiefe
  - Duplikate, Test-Anteil, Hotspots (Aenderungshaeufigkeit x Komplexitaet), Kennzahlen je Verzeichnis

Module:
  model       Datenklassen FileMetrics, FunctionMetrics, ProjectMetrics
  language    Basisklasse Language (Kommentarsyntax, Zeilenzaehlung)
  python      Python per ast
  braces      gemeinsamer Klammer-Parser (Maskieren von Strings/Kommentaren, Bloecke, Komplexitaet)
  java        Java
  c           C und C++
  rust        Rust
  javascript  JavaScript und TypeScript
  php         PHP
  duplicates  duplizierte Code-Bloecke
  git         Aenderungshaeufigkeit (Commits je Datei) fuer Hotspots, Staende frueherer Monate
  history     Verlauf je Projekt und Monat in der nweb-Persistence (Tabelle project_metrics)
  tree        Kennzahlen je Verzeichnis (Drill-down)
  view        Darstellung als Seite (nwebclient)
  history_view  Auswertung des Verlaufs

Neue Sprache: Unterklasse von Language bzw. BraceLanguage anlegen und in LANGUAGES eintragen.
"""
import os.path
from typing import Dict, Optional

from nxrunner.projects.metrics.model import (MAX_COMPLEXITY, MAX_DEPTH, MAX_FILE_LINES, MAX_FUNCTION_LINES, MAX_PARAMS,
                                             FileMetrics, FunctionMetrics, ProjectMetrics, is_test_path)
from nxrunner.projects.metrics.duplicates import DuplicateFinder
from nxrunner.projects.metrics.git import commit_counts
from nxrunner.projects.metrics.tree import children
from nxrunner.projects.metrics.language import Language
from nxrunner.projects.metrics.python import PythonLanguage
from nxrunner.projects.metrics.java import JavaLanguage
from nxrunner.projects.metrics.c import CLanguage, CppLanguage
from nxrunner.projects.metrics.rust import RustLanguage
from nxrunner.projects.metrics.javascript import JavaScriptLanguage, TypeScriptLanguage
from nxrunner.projects.metrics.php import PhpLanguage

LANGUAGES = [
    PythonLanguage(),
    JavaLanguage(),
    CLanguage(),
    CppLanguage(),
    RustLanguage(),
    JavaScriptLanguage(),
    TypeScriptLanguage(),
    Language('Kotlin', ['kt'], '//', ('/*', '*/')),
    PhpLanguage(),
    Language('CSS', ['css'], None, ('/*', '*/')),
    Language('HTML', ['html'], None, ('<!--', '-->')),
    Language('Shell', ['sh'], '#'),
]

_BY_EXT = {ext: lang for lang in LANGUAGES for ext in lang.exts}

# Dateiendungen, fuer die Funktionen analysiert werden
FUNCTION_EXTS = [ext for ext, lang in _BY_EXT.items() if type(lang).functions is not Language.functions]


def file_ext(path: str) -> str:
    return os.path.splitext(path)[1].lower().lstrip('.')


def language_for(ext: str) -> Language:
    return _BY_EXT.get(ext) or Language(ext, [ext])


def count_lines(text: str, ext: str, rel_path: str = '') -> FileMetrics:
    return language_for(ext).count_lines(text, rel_path, ext)


def read_text(path: str) -> str:
    with open(path, encoding='utf-8', errors='replace') as f:
        return f.read()


def analyze_file(metrics: ProjectMetrics, path: str, rel_path: str, text: Optional[str] = None,
                 duplicates: Optional[DuplicateFinder] = None) -> FileMetrics:
    """
    Fuegt die Metriken einer Datei zu metrics hinzu
    """
    text = read_text(path) if text is None else text
    ext = file_ext(path)
    lang = language_for(ext)
    file = lang.count_lines(text, rel_path, ext)
    file.is_test = is_test_path(rel_path)
    metrics.files.append(file)
    if duplicates is not None:
        duplicates.add(file, text, lang)
    try:
        functions, file.classes = lang.functions(text, rel_path)
    except SyntaxError as e:
        metrics.parse_errors.append(f'{rel_path}: {e}')
        return file
    except Exception as e:  # die heuristischen Parser sollen die Gesamtanalyse nicht abbrechen
        metrics.parse_errors.append(f'{rel_path}: {type(e).__name__}: {e}')
        return file
    metrics.functions.extend(functions)
    file.functions = len(functions)
    file.complexity = sum(f.complexity for f in functions)
    file.max_complexity = max((f.complexity for f in functions), default=0)
    return file


def analyze(files, commits: Optional[Dict[str, int]] = None) -> ProjectMetrics:
    """
    :param files: Iterable von (absoluter Pfad, relativer Pfad)
    :param commits: {relativer Pfad: Anzahl Commits}, siehe git.commit_counts(), None = kein git
    """
    metrics = ProjectMetrics(has_git=commits is not None)
    duplicates = DuplicateFinder()
    for path, rel_path in files:
        try:
            file = analyze_file(metrics, path, rel_path, duplicates=duplicates)
            file.commits = (commits or {}).get(rel_path, 0)
        except OSError as e:
            metrics.parse_errors.append(f'{rel_path}: {e}')
    duplicates.apply()
    return metrics


def analyze_texts(items, commits: Optional[Dict[str, int]] = None) -> ProjectMetrics:
    """
    :param items: Iterable von (relativer Pfad, Inhalt als str oder bytes), z.B. aus git.snapshot()
    """
    metrics = ProjectMetrics(has_git=commits is not None)
    duplicates = DuplicateFinder()
    for rel_path, text in items:
        if isinstance(text, bytes):
            text = text.decode('utf-8', errors='replace')
        file = analyze_file(metrics, rel_path, rel_path, text=text, duplicates=duplicates)
        file.commits = (commits or {}).get(rel_path, 0)
    duplicates.apply()
    return metrics


def analyze_dir(path: str, files) -> ProjectMetrics:
    """ Wie analyze(), mit Aenderungshaeufigkeit aus git, falls path ein git-Repository ist """
    return analyze(files, commit_counts(path))
