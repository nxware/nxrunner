"""
Basisklasse fuer Sprachen: Zeilenzaehlung, Funktionen werden von Unterklassen ermittelt
"""
from typing import List, Optional, Tuple

from nxrunner.projects.metrics.model import FileMetrics, FunctionMetrics


class Language:
    """
    Sprache mit Kommentarsyntax. Unterklassen ueberschreiben functions() fuer Funktions-/Klassenmetriken.
    """
    NAME = ''
    EXTS: List[str] = []
    LINE_COMMENT: Optional[str] = None
    BLOCK_COMMENT: Optional[Tuple[str, str]] = None

    def __init__(self, name: str = None, exts: List[str] = None, line_comment: str = None,
                 block_comment: Tuple[str, str] = None):
        self.name = name or self.NAME
        self.exts = list(exts or self.EXTS)
        self.line_comment = line_comment or self.LINE_COMMENT
        self.block_comment = block_comment or self.BLOCK_COMMENT

    def __repr__(self):
        return f'{type(self).__name__}({self.name!r})'

    def line_comments(self) -> Tuple[str, ...]:
        """ line_comment darf ein String oder ein Tupel sein (z.B. PHP: // und #) """
        if not self.line_comment:
            return ()
        return self.line_comment if isinstance(self.line_comment, tuple) else (self.line_comment,)

    def count_lines(self, text: str, rel_path: str = '', ext: str = '') -> FileMetrics:
        """
        Zaehlt Code-, Kommentar- und Leerzeilen. Blockkommentare werden nur erkannt, wenn sie am Zeilenanfang beginnen.
        """
        m = FileMetrics(rel_path, ext or (self.exts[0] if self.exts else ''), self.name)
        block, in_block = self.block_comment, False
        for line in text.splitlines():
            s = line.strip()
            m.lines += 1
            if 'TO' + 'DO' in line:
                m.todos += 1
            if in_block:
                m.comment += 1
                in_block = block[1] not in s
            elif s == '':
                m.blank += 1
            elif self.line_comment and s.startswith(self.line_comments()):
                m.comment += 1
            elif block and s.startswith(block[0]):
                m.comment += 1
                in_block = block[1] not in s[len(block[0]):]
            else:
                m.code += 1
        return m

    def functions(self, text: str, rel_path: str = '') -> Tuple[List[FunctionMetrics], int]:
        """
        :return: (Funktionen, Anzahl Klassen); Standard: keine Analyse
        """
        return [], 0

    def function(self, rel_path: str, name: str, line: int, lines: int, complexity: int, params: int = 0,
                 depth: int = 0) -> FunctionMetrics:
        return FunctionMetrics(rel_path, name, line, lines, complexity, self.name, params, depth)
