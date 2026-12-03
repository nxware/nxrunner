"""
Java: Klassen, Methoden, Konstruktoren und Lambdas
"""
import re

from nxrunner.projects.metrics.braces import BraceLanguage, CLASS, FUNCTION, SCOPE, blank, find_end, split_call

_ANNOTATION = re.compile(r'@(?!interface\b)[\w.]+(?:\s*\([^()]*\))?')
_CLASS = re.compile(r'\b(?:class|interface|enum|record)\s+(\w+)')
_LAMBDA = re.compile(r'(\([^()]*\)|\w+)\s*->\s*$')
_ANONYMOUS = re.compile(r'\bnew\s+[\w.<>\[\], ?]+\s*\([\s\S]*\)\s*$')
_SWITCH_LABEL = re.compile(r'^\s*(?:case\b|default\b)')
_THROWS = re.compile(r'\s*\bthrows\b[\w.,\s<>]*$')


class JavaLanguage(BraceLanguage):
    NAME = 'Java'
    EXTS = ['java']
    EXTRA_LITERALS = ['"""']
    KEYWORDS = BraceLanguage.KEYWORDS | {'synchronized', 'finally', 'assert'}
    # ? ohne Generics-Wildcard (<?>, <? extends X>)
    COMPLEXITY = re.compile(r'\b(?:if|for|while|case|catch)\b|&&|\|\||\?(?!\s*(?:>|,|extends\b|super\b))')

    def skip_literal(self, text, i, token):
        if token == '"""':
            return find_end(text, '"""', i + 3)
        return super().skip_literal(text, i, token)

    def classify(self, header, stack):
        h = _ANNOTATION.sub(lambda m: blank(m.group()), header)  # Positionen bleiben erhalten
        if _SWITCH_LABEL.search(h):
            return None
        m = _CLASS.search(h)
        if m:
            return CLASS, m.group(1), m.start()
        m = _LAMBDA.search(h)
        if m:
            return FUNCTION, '<lambda>', m.start()
        m = _ANONYMOUS.search(h)
        if m:
            return SCOPE, '', m.start()
        return self.call_function(split_call(_THROWS.sub('', h)))
