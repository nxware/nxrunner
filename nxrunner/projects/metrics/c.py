"""
C und C++: Funktionen, Methoden, Lambdas, class/struct/union/enum und Namespaces
"""
import re

from nxrunner.projects.metrics.braces import BraceLanguage, CLASS, FUNCTION, SCOPE, end_of_line, find_end, split_call

_PREPROCESSOR = r'^[ \t]*#'
_RAW_STRING = r'(?<![\w])(?:u8|u|U|L)?R"[^(\s]*\('

_LAMBDA = re.compile(r'\[[^\[\]]*\]\s*(?:\([^()]*\))?\s*(?:\b(?:mutable|constexpr|noexcept)\b\s*)*(?:->\s*[^{;=]*)?$')
_NAMESPACE = re.compile(r'\bnamespace\b\s*([\w:]*)\s*$')
_CLASS = re.compile(r'\b(?:class|struct|union)\b(?:\s+(?:\w+\s+)*?([\w:]+))?\s*(?:\bfinal\b\s*)?(?::(?!:)[^{;=()]*)?$')
_ENUM = re.compile(r'\benum\b(?:\s+(?:class|struct)\b)?(?:\s+(\w+))?\s*(?::\s*[\w:\s]+)?$')
_INIT_LIST = re.compile(r'\)\s*:(?!:)')
_NOEXCEPT = re.compile(r'\bnoexcept\s*\([^()]*\)')
# disjunkte Ein-Token-Alternativen, damit fullmatch() linear bleibt
_QUALIFIERS = re.compile(r'(?:\s|&|\b(?:const|noexcept|override|final|volatile|mutable)\b)*')
_TEMPLATE = re.compile(r'^\s*template\s*<[^>]*>')


def strip_qualifiers(header: str) -> str:
    """ Entfernt Initialisierungsliste, const/override/noexcept und nachgestellten Rueckgabetyp """
    m = _INIT_LIST.search(header)
    h = _NOEXCEPT.sub('noexcept', header[:m.start() + 1] if m else header)
    i = h.rfind(')')
    if i < 0:
        return h
    tail = h[i + 1:].split('->', 1)[0]  # nachgestellter Rueckgabetyp
    return h[:i + 1] if _QUALIFIERS.fullmatch(tail) else h


class CLanguage(BraceLanguage):
    NAME = 'C'
    EXTS = ['c', 'h']
    EXTRA_LITERALS = [_PREPROCESSOR, _RAW_STRING]
    KEYWORDS = BraceLanguage.KEYWORDS | {'sizeof', 'alignof', 'decltype', 'static_assert', 'defined',
                                         '__attribute__', 'delete', 'operator'}
    COMPLEXITY = re.compile(r'\b(?:if|for|while|case|catch)\b|&&|\|\||\?')

    def skip_literal(self, text, i, token):
        if token.lstrip(' \t').startswith('#'):
            return self.skip_preprocessor(text, i)
        if token.endswith('(') and 'R"' in token:  # C++ Raw-String R"delim( ... )delim"
            delim = token[token.index('"') + 1:-1]
            return find_end(text, ')' + delim + '"', i + len(token))
        return super().skip_literal(text, i, token)

    @staticmethod
    def skip_preprocessor(text, i):
        """ Praeprozessor-Zeile inkl. Fortsetzungen mit Backslash """
        while True:
            end = end_of_line(text, i)
            if end >= len(text) or not text[:end].rstrip('\r').endswith('\\'):
                return end
            i = end + 1

    def classify(self, header, stack):
        for regex, kind in ((_LAMBDA, FUNCTION), (_NAMESPACE, SCOPE), (_ENUM, CLASS), (_CLASS, CLASS)):
            m = regex.search(header)
            if m:
                name = '<lambda>' if regex is _LAMBDA else (m.group(1) or ('' if kind == SCOPE else '<anonymous>'))
                return kind, name, m.start()
        h = _TEMPLATE.sub(lambda m: ' ' * len(m.group()), header)
        return self.call_function(split_call(strip_qualifiers(h)))


class CppLanguage(CLanguage):
    NAME = 'C++'
    EXTS = ['cpp', 'cc', 'cxx', 'hpp', 'hh']
