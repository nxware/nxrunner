"""
PHP: Funktionen, Methoden, Closures, class/interface/trait/enum und Namespaces

HTML ausserhalb von <?php ... ?> wird wie ein Kommentar ausgeblendet, damit Klammern in CSS/JS nicht stoeren.
Arrow-Functions (fn() => ...) haben keinen Block und zaehlen zur umgebenden Funktion.
"""
import re

from nxrunner.projects.metrics.braces import BraceLanguage, CLASS, FUNCTION, SCOPE, blank

_OPEN_TAG = re.compile(r'<\?(?:php\b|=)?')
_CLOSE_TAG = r'\?>'
_HEREDOC = r'<<<[ \t]*([\'"]?)([A-Za-z_]\w*)\1'

_CLASS = re.compile(r'\b(?:class|interface|trait|enum)\s+(\w+)')
_ANONYMOUS_CLASS = re.compile(r'\bnew\s+class\b')
_FUNCTION = re.compile(r'\bfunction\s*&?\s*(\w*)\s*\(')
_NAMESPACE = re.compile(r'\bnamespace\b\s*([\w\\]*)\s*$')


class PhpLanguage(BraceLanguage):
    NAME = 'PHP'
    EXTS = ['php']
    LINE_COMMENT = ('//', '#')
    QUOTES = ('"', "'", '`')
    EXTRA_LITERALS = [_CLOSE_TAG, _HEREDOC]
    # ? ohne Nullable-Typen (?int) und Nullsafe (?->), ?? als eigene Verzweigung
    COMPLEXITY = re.compile(r'\b(?:if|elseif|for|foreach|while|case|catch|and|or)\b|&&|\|\||\?\?|\?(?![->?\w\\])',
                            re.I)

    def mask(self, text: str) -> str:
        """ HTML vor dem ersten <?php ausblenden, der Rest ueber skip_literal() (?> ... <?php) """
        m = _OPEN_TAG.search(text)
        if m is None:
            return blank(text)
        return blank(text[:m.end()]) + super().mask(text[m.end():])

    def skip_literal(self, text, i, token):
        if token == '?>':
            m = _OPEN_TAG.search(text, i + 2)
            return m.end() if m else len(text)
        if token.startswith('<<<'):
            name = re.match(_HEREDOC, token).group(2)
            m = re.compile(r'^[ \t]*' + name + r'\b', re.M).search(text, i + len(token))
            return m.end() if m else len(text)
        if token == '#' and text.startswith('#[', i):  # Attribut, kein Kommentar
            return None
        return super().skip_literal(text, i, token)

    def classify(self, header, stack):
        m = _CLASS.search(header)
        if m:
            return CLASS, m.group(1), m.start()
        m = _ANONYMOUS_CLASS.search(header)
        if m:
            return CLASS, '<anonymous>', m.start()
        m = _FUNCTION.search(header)
        if m:
            return FUNCTION, m.group(1) or '<closure>', m.start()
        m = _NAMESPACE.search(header)
        if m:
            return SCOPE, m.group(1), m.start()
        return None
