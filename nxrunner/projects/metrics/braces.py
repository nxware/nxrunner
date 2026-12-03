"""
Gemeinsame Analyse fuer Sprachen mit geschweiften Klammern (Java, C/C++, Rust, JavaScript)

Ablauf:
  1. mask(): Kommentare und String-Literale durch Leerzeichen ersetzen (Zeilenumbrueche bleiben erhalten)
  2. scan(): Bloecke ueber { und } verfolgen; der Text seit dem letzten ; { oder } ist der Kopf des Blocks
  3. classify() der Sprache entscheidet anhand des Kopfes: Klasse, Bereich (Namespace/impl), Funktion oder Block
  4. Komplexitaet: 1 + Treffer von COMPLEXITY im Rumpf, ohne verschachtelte Funktionen

Das ist eine Heuristik ohne vollstaendigen Parser, Makros und exotische Syntax koennen falsch erkannt werden.
"""
import re
from bisect import bisect_right
from dataclasses import dataclass, field
from typing import List, NamedTuple, Optional, Tuple

from nxrunner.projects.metrics.language import Language

FUNCTION, CLASS, SCOPE, BLOCK = 'function', 'class', 'scope', 'block'

_BRACES = re.compile(r'[{};]')
_NOT_NEWLINE = re.compile(r'[^\n]')
_CALL_NAME = re.compile(r'(operator\s*(?:\(\)|[^\s\w(]+)|[A-Za-z_$~][\w$:~]*)\s*$')

# Ergebnis von classify(): (Art, Name, Position des Namens im Kopf)
Classified = Tuple[str, str, int]


class Call(NamedTuple):
    """ Kopf der Form ``... name(params)`` """
    name: str
    pos: int
    before: str  # Text vor dem Namen in derselben Zeile


@dataclass
class Block:
    kind: str
    name: str
    start: int
    body: int
    prefix: str = ''
    end: int = -1
    nested: List[Tuple[int, int]] = field(default_factory=list)
    depth: int = 0  # bei Funktionen: maximale Schachtelung der Bloecke im Rumpf


def blank(text: str) -> str:
    """ Ersetzt alles ausser Zeilenumbruechen durch Leerzeichen """
    return _NOT_NEWLINE.sub(' ', text)


def end_of_line(text: str, i: int) -> int:
    end = text.find('\n', i)
    return len(text) if end < 0 else end


def find_end(text: str, token: str, i: int) -> int:
    """ Position hinter token ab i, Textende wenn nicht gefunden """
    end = text.find(token, i)
    return len(text) if end < 0 else end + len(token)


def split_call(header: str) -> Optional[Call]:
    """
    Zerlegt einen Kopf, der mit einer Parameterliste endet, z.B. ``public int foo(int a)``
    """
    h = header.rstrip()
    if not h.endswith(')'):
        return None
    depth = 0
    for i in range(len(h) - 1, -1, -1):
        if h[i] == ')':
            depth += 1
        elif h[i] == '(':
            depth -= 1
            if depth == 0:
                m = _CALL_NAME.search(h, 0, i)
                if m is None:
                    return None
                return Call(m.group(1), m.start(), h[:m.start()].rsplit('\n', 1)[-1])
    return None


_OPEN = {'(': ')', '[': ']', '{': '}', '<': '>'}


def param_list(header: str) -> Optional[str]:
    """
    Inhalt der ersten Parameterliste im Kopf (Generics <...> davor werden uebersprungen),
    bei Closures |a, b| der Text zwischen den Strichen; None = keine Liste
    """
    angle = 0
    for i, c in enumerate(header):
        if c == '<':
            angle += 1
        elif c == '>' and header[i - 1:i] != '-':
            angle = max(0, angle - 1)
        elif c == '(' and angle == 0:
            return _balanced(header, i)
        elif c == '|' and angle == 0:
            end = header.find('|', i + 1)
            return header[i + 1:end] if end > i else None
    return None


def _balanced(text: str, i: int) -> str:
    depth = 0
    for j in range(i, len(text)):
        if text[j] == '(':
            depth += 1
        elif text[j] == ')':
            depth -= 1
            if depth == 0:
                return text[i + 1:j]
    return text[i + 1:]


def split_params(params: str) -> List[str]:
    """ Teilt an Kommas auf oberster Ebene (nicht in Klammern oder Generics) """
    res, depth, current = [], 0, ''
    for c in params:
        if c in _OPEN:
            depth += 1
        elif c in _OPEN.values() and depth > 0:
            depth -= 1
        if c == ',' and depth == 0:
            res.append(current)
            current = ''
        else:
            current += c
    res.append(current)
    return [p.strip() for p in res if p.strip() not in ('', 'void')]


class LineIndex:
    """ Zeilennummer (ab 1) zu einer Position im Text """

    def __init__(self, text: str):
        self.newlines = [m.start() for m in re.finditer('\n', text)]

    def line(self, pos: int) -> int:
        return bisect_right(self.newlines, pos - 1) + 1


class BraceLanguage(Language):
    LINE_COMMENT = '//'
    BLOCK_COMMENT = ('/*', '*/')
    QUOTES = ('"', "'")
    # zusaetzliche Regex fuer Literale, die vor den Standard-Literalen geprueft werden, siehe skip_literal()
    EXTRA_LITERALS: List[str] = []
    # Namen, die vor "(" keine Funktion sind
    KEYWORDS = {'if', 'for', 'while', 'switch', 'catch', 'try', 'else', 'do', 'return', 'case', 'throw', 'new'}
    COMPLEXITY = re.compile(r'\b(?:if|for|while|case|catch)\b|&&|\|\|')
    # Regex fuer einen ersten Parameter, der nicht mitzaehlt (Rust: self, &mut self)
    SELF_PARAM: Optional[str] = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        literals = list(self.EXTRA_LITERALS)
        literals += [re.escape(c) for c in self.line_comments()]
        if self.block_comment:
            literals.append(re.escape(self.block_comment[0]))
        literals += [re.escape(q) for q in self.QUOTES]
        self.literal_re = re.compile('|'.join(literals), re.M)

    # --- 1. Maskieren ---------------------------------------------------------------------------------------

    def mask(self, text: str) -> str:
        parts, i = [], 0
        while True:
            m = self.literal_re.search(text, i)
            if m is None:
                parts.append(text[i:])
                return ''.join(parts)
            start = m.start()
            end = self.skip_literal(text, start, m.group())
            if end is None or end <= start:
                parts.append(text[i:start + 1])
                i = start + 1
            else:
                parts.append(text[i:start])
                parts.append(blank(text[start:end]))
                i = end

    def skip_literal(self, text: str, i: int, token: str) -> Optional[int]:
        """
        :return: Ende des Literals/Kommentars, das bei i beginnt, None = kein Literal
        """
        if token in self.line_comments():
            return end_of_line(text, i)
        if self.block_comment and token == self.block_comment[0]:
            return find_end(text, self.block_comment[1], i + len(token))
        if token in self.QUOTES:
            return self.skip_string(text, i, token)
        return None

    @staticmethod
    def skip_string(text: str, i: int, quote: str) -> int:
        j, n = i + 1, len(text)
        while j < n:
            c = text[j]
            if c == '\\':
                j += 2
            elif c == quote:
                return j + 1
            elif c == '\n' and quote != '`':
                return j
            else:
                j += 1
        return n

    # --- 2./3. Bloecke --------------------------------------------------------------------------------------

    def scan(self, masked: str) -> List[Block]:
        """ :return: abgeschlossene Funktions- und Klassenbloecke """
        stack, done, last = [], [], 0
        for m in _BRACES.finditer(masked):
            pos, ch = m.start(), m.group()
            if ch == '{':
                stack.append(self.open_block(masked[last:pos], last, pos, stack))
            elif ch == '}' and stack:
                self.close_block(stack.pop(), pos, stack, done)
            last = pos + 1
        return done

    def open_block(self, header: str, header_pos: int, pos: int, stack: List[Block]) -> Block:
        # fuehrende Leerzeichen (oft maskierte Kommentare) abschneiden, sonst werden die Regex langsam
        stripped = header.lstrip()
        header_pos += len(header) - len(stripped)
        kind, name, offset = self.classify(stripped, stack) or (BLOCK, '', 0)
        prefix = ''.join(b.name + '.' for b in stack if b.kind != BLOCK and b.name)
        if kind == BLOCK:
            self.update_depth(stack)
        return Block(kind, name, header_pos + offset, pos, prefix)

    @staticmethod
    def update_depth(stack: List[Block]):
        """ Ein neuer einfacher Block: Schachtelung bis zur umgebenden Funktion """
        depth = 1
        for b in reversed(stack):
            if b.kind == FUNCTION:
                b.depth = max(b.depth, depth)
                return
            depth += 1 if b.kind == BLOCK else 0

    @staticmethod
    def close_block(block: Block, pos: int, stack: List[Block], done: List[Block]):
        block.end = pos
        if block.kind in (FUNCTION, CLASS):
            done.append(block)
        if block.kind == FUNCTION:
            parent = next((b for b in reversed(stack) if b.kind == FUNCTION), None)
            if parent is not None:
                parent.nested.append((block.body, pos))

    def classify(self, header: str, stack: List[Block]) -> Optional[Classified]:
        """
        :param header: Text vor "{" seit dem letzten ; { oder } (maskiert, mit Zeilenumbruechen)
        :return: (Art, Name, Position im Kopf) oder None fuer einen einfachen Block
        """
        return self.call_function(split_call(header))

    def call_function(self, call: Optional[Call]) -> Optional[Classified]:
        if call is None or call.name in self.KEYWORDS or '=' in call.before.replace('==', ''):
            return None
        return FUNCTION, call.name, call.pos

    # --- 4. Funktionen --------------------------------------------------------------------------------------

    def functions(self, text: str, rel_path: str = ''):
        masked = self.mask(text)
        lines = LineIndex(masked)
        blocks = self.scan(masked)
        res = [self.block_metrics(b, masked, lines, rel_path) for b in blocks if b.kind == FUNCTION]
        res.sort(key=lambda f: f.line)
        return res, sum(1 for b in blocks if b.kind == CLASS)

    def block_metrics(self, block: Block, masked: str, lines: LineIndex, rel_path: str):
        start = lines.line(block.start)
        return self.function(rel_path, block.prefix + block.name, start, lines.line(block.end) - start + 1,
                             self.complexity(masked, block), self.param_count(masked[block.start:block.body]),
                             block.depth)

    def param_count(self, header: str) -> int:
        """ Anzahl Parameter, ohne self/this (SELF_PARAM); Kopf ohne Liste (z.B. ``x ->``) = 1 Parameter """
        params = param_list(header)
        if params is None:
            return 1 if re.search(r'[\w$]+\s*(?:->|=>)\s*$', header) else 0
        res = split_params(params)
        return len(res) - 1 if res and self.SELF_PARAM and re.match(self.SELF_PARAM, res[0]) else len(res)

    def complexity(self, masked: str, block: Block) -> int:
        """ 1 + Verzweigungen im Rumpf, verschachtelte Funktionen zaehlen nicht mit """
        res, pos = 1, block.body
        for start, end in sorted(block.nested) + [(block.end, block.end)]:
            res += len(self.COMPLEXITY.findall(masked, pos, start))
            pos = max(pos, end)
        return res
