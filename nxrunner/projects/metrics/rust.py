"""
Rust: fn, Closures, struct/enum/trait/union als Klassen, impl und mod als Bereiche
"""
import re

from nxrunner.projects.metrics.braces import BraceLanguage, CLASS, FUNCTION, SCOPE, find_end

_RAW_STRING = r'(?<![\w])b?r#*"'
_CHAR = re.compile(r"'(?:[^\\'\n]|\\(?:u\{[0-9a-fA-F]+\}|x[0-9a-fA-F]{2}|.))'")

_FN = re.compile(r'\bfn\s+(\w+)')
_TYPE = re.compile(r'\b(?:struct|enum|trait|union)\s+(\w+)')
_IMPL = re.compile(r'\bimpl\b')
_MOD = re.compile(r'\bmod\s+(\w+)')
_CLOSURE = re.compile(r'(?:\bmove\s*)?\|[^|]*\|\s*(?:->\s*[^{|]*)?$')
_GENERICS = re.compile(r'<[^<>]*>')
_CONTROL = re.compile(r'^\s*(?:if|else|while|for|loop|match)\b', re.M)


def impl_name(text: str) -> str:
    """ Typname aus ``impl<T> Trait for Typ<T> where ...`` """
    while True:
        stripped = _GENERICS.sub('', text)
        if stripped == text:
            break
        text = stripped
    m = re.search(r'\bfor\s+([\w:]+)', text) or re.search(r'([\w:]+)', text)
    return m.group(1) if m else ''


class RustLanguage(BraceLanguage):
    NAME = 'Rust'
    EXTS = ['rs']
    QUOTES = ('"',)
    EXTRA_LITERALS = [_RAW_STRING, "'"]
    # match-Arme (=>) zaehlen als Verzweigung, der ?-Operator nicht
    COMPLEXITY = re.compile(r'\b(?:if|while|for)\b|=>|&&|\|\|')
    SELF_PARAM = r'&?\s*(?:\'\w+\s+)?(?:mut\s+)?self\b'

    def skip_literal(self, text, i, token):
        if token == "'":
            m = _CHAR.match(text, i)  # sonst Lifetime wie 'a
            return m.end() if m else None
        if token.endswith('"') and 'r' in token:
            hashes = token.count('#')
            return find_end(text, '"' + '#' * hashes, i + len(token))
        if token == '/*':
            return self.skip_nested_comment(text, i)
        return super().skip_literal(text, i, token)

    @staticmethod
    def skip_nested_comment(text, i):
        depth = 0
        for m in re.compile(r'/\*|\*/').finditer(text, i):
            depth += 1 if m.group() == '/*' else -1
            if depth == 0:
                return m.end()
        return len(text)

    def classify(self, header, stack):
        m = _FN.search(header)
        if m:
            return FUNCTION, m.group(1), m.start()
        m = _TYPE.search(header)
        if m:
            return CLASS, m.group(1), m.start()
        m = _IMPL.search(header)
        if m:
            return SCOPE, impl_name(header[m.end():]), m.start()
        m = _MOD.search(header)
        if m:
            return SCOPE, m.group(1), m.start()
        last_line = header.rstrip().rsplit('\n', 1)[-1]
        m = _CLOSURE.search(header)
        if m and not _CONTROL.search(last_line):
            return FUNCTION, '<closure>', m.start()
        return None
