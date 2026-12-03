"""
Python: Funktionen, Methoden und Klassen per ast
"""
import ast

from nxrunner.projects.metrics.language import Language

_MATCH_CASE = (ast.match_case,) if hasattr(ast, 'match_case') else ()

_BRANCH_NODES = (ast.If, ast.For, ast.AsyncFor, ast.While, ast.ExceptHandler, ast.IfExp, ast.comprehension,
                 *_MATCH_CASE)

_NESTED_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)

_CONTAINER_NODES = (ast.stmt, ast.ExceptHandler, *_MATCH_CASE)


def complexity(node: ast.AST) -> int:
    """
    Zyklomatische Komplexitaet nach McCabe (vereinfacht): 1 + Verzweigungen + boolesche Operatoren,
    verschachtelte Funktionen/Klassen werden nicht mitgezaehlt
    """
    res = 1
    stack = list(ast.iter_child_nodes(node))
    while stack:
        child = stack.pop()
        if isinstance(child, _NESTED_NODES):
            continue
        if isinstance(child, _BRANCH_NODES):
            res += 1
        elif isinstance(child, ast.BoolOp):
            res += len(child.values) - 1
        stack.extend(ast.iter_child_nodes(child))
    return res


_NESTING_NODES = (ast.If, ast.For, ast.AsyncFor, ast.While, ast.With, ast.AsyncWith, ast.Try,
                  *((ast.TryStar,) if hasattr(ast, 'TryStar') else ()), *((ast.Match,) if hasattr(ast, 'Match') else ()))


def _is_elif(parent: ast.AST, child: ast.AST) -> bool:
    return isinstance(parent, ast.If) and isinstance(child, ast.If) and parent.orelse == [child]


def nesting_depth(node: ast.AST, depth: int = 0) -> int:
    """ Maximale Schachtelung von if/for/while/with/try/match, elif zaehlt wie if, verschachtelte defs nicht """
    res = depth
    for child in _containers(node):
        if isinstance(child, _NESTED_NODES):
            continue
        nested = isinstance(child, _NESTING_NODES) and not _is_elif(node, child)
        res = max(res, nesting_depth(child, depth + 1 if nested else depth))
    return res


def param_count(node) -> int:
    """ Anzahl Parameter ohne self/cls """
    a = node.args
    names = [x.arg for x in [*getattr(a, 'posonlyargs', []), *a.args]]
    res = len(names) + len(a.kwonlyargs) + (a.vararg is not None) + (a.kwarg is not None)
    return res - 1 if names and names[0] in ('self', 'cls') else res


def _containers(node: ast.AST):
    """ Kindknoten, die Statements enthalten koennen (Ausdruecke werden uebersprungen) """
    return [c for c in ast.iter_child_nodes(node) if isinstance(c, _CONTAINER_NODES)]


class PythonLanguage(Language):
    NAME = 'Python'
    EXTS = ['py']
    LINE_COMMENT = '#'
    BLOCK_COMMENT = ('"""', '"""')

    def functions(self, text: str, rel_path: str = ''):
        """ SyntaxError wird weitergereicht """
        tree = ast.parse(text)
        functions, classes = [], 0
        stack = [(tree, '')]
        while stack:
            node, prefix = stack.pop()
            for child in _containers(node):
                if isinstance(child, ast.ClassDef):
                    classes += 1
                    stack.append((child, prefix + child.name + '.'))
                elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    functions.append(self.function_metrics(child, prefix, rel_path))
                    stack.append((child, prefix + child.name + '.'))
                else:
                    stack.append((child, prefix))
        functions.sort(key=lambda f: f.line)
        return functions, classes

    def function_metrics(self, node, prefix: str, rel_path: str):
        end = getattr(node, 'end_lineno', node.lineno)
        start = node.decorator_list[0].lineno if node.decorator_list else node.lineno
        return self.function(rel_path, prefix + node.name, node.lineno, end - start + 1, complexity(node),
                             param_count(node), nesting_depth(node))
