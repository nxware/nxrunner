"""
JavaScript und TypeScript: function, Arrow-Functions, Methoden und Klassen
"""
import re

from nxrunner.projects.metrics.braces import BraceLanguage, CLASS, FUNCTION, split_call

_CLASS = re.compile(r'\bclass\b(?:\s+(?!extends\b|implements\b)([\w$]+))?[^{;=]*$')
_FUNCTION = re.compile(r'\bfunction\b\s*\*?\s*([\w$]*)\s*\([\s\S]*\)\s*(?::[^{]*)?$')
_ASSIGNED = re.compile(r'([\w$.]+)\s*[=:]\s*(?:async\s+)?$')
_ARROW = re.compile(r'(?:([\w$.]+)\s*[=:]\s*)?(?:async\s*)?(?:\([^()]*(?:\([^()]*\)[^()]*)*\)|[\w$]+)'
                    r'\s*(?::\s*[^=;]+?)?\s*=>\s*$')
_RETURN_TYPE = re.compile(r'\)\s*:\s*[^()]*$')
# vor einem / steht bei einem Regex-Literal ein Operator oder eines dieser Woerter
_REGEX_PREFIX_CHARS = set('(,=:[!&|?{};+-*%<>~^')
_REGEX_PREFIX_WORDS = {'return', 'typeof', 'case', 'do', 'else', 'in', 'of', 'new', 'delete', 'void', 'throw',
                       'yield', 'await'}


class JavaScriptLanguage(BraceLanguage):
    NAME = 'JavaScript'
    EXTS = ['js', 'mjs', 'cjs', 'jsx']
    QUOTES = ('"', "'", '`')
    EXTRA_LITERALS = [r'/(?![/*])']
    KEYWORDS = BraceLanguage.KEYWORDS | {'with', 'finally', 'typeof', 'await', 'yield', 'function'}
    COMPLEXITY = re.compile(r'\b(?:if|for|while|case|catch)\b|&&|\|\||\?\?|\?(?![.?:),=])')

    def skip_literal(self, text, i, token):
        if token == '/':
            return self.skip_regex(text, i) if self.regex_allowed(text, i) else None
        return super().skip_literal(text, i, token)

    @staticmethod
    def regex_allowed(text, i) -> bool:
        k = i - 1
        while k >= 0 and text[k] in ' \t\r\n':
            k -= 1
        if k < 0 or text[k] in _REGEX_PREFIX_CHARS:
            return True
        m = re.search(r'[\w$]+$', text[max(0, k - 20):k + 1])
        return m is not None and m.group() in _REGEX_PREFIX_WORDS

    @staticmethod
    def skip_regex(text, i):
        j, n, in_class = i + 1, len(text), False
        while j < n:
            c = text[j]
            if c == '\\':
                j += 2
                continue
            if c == '\n':
                return None
            if in_class:
                in_class = c != ']'
            elif c == '[':
                in_class = True
            elif c == '/':
                return re.compile(r'[\w$]*').match(text, j + 1).end()
            j += 1
        return None

    def classify(self, header, stack):
        m = _CLASS.search(header)
        if m:
            return CLASS, m.group(1) or '<anonymous>', m.start()
        m = _FUNCTION.search(header)
        if m:
            return FUNCTION, m.group(1) or self.assigned_name(header[:m.start()]), m.start()
        m = _ARROW.search(header)
        if m:
            return FUNCTION, m.group(1) or '<arrow>', m.start()
        return self.call_function(split_call(_RETURN_TYPE.sub(')', header)))

    @staticmethod
    def assigned_name(before: str) -> str:
        """ Name bei ``const f = function () {`` bzw. ``f: function () {`` """
        m = _ASSIGNED.search(before)
        return m.group(1) if m else '<anonymous>'


class TypeScriptLanguage(JavaScriptLanguage):
    NAME = 'TypeScript'
    EXTS = ['ts', 'tsx']
