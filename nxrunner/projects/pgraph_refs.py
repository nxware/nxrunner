"""
Erweiterte Verbindungen fuer ProjectGraph: welche Elemente (Module, Klassen, Funktionen, Methoden) ein Stueck
Code verwendet, als voll qualifizierte Namen.

    from nwebclient import base, web as w

    def part_index(self, p: base.Page, params={}):    ->  nwebclient.base.Page        (Typannotation)
        p.div(w.a("x", "y"))                          ->  nwebclient.base.Page.div    (Methode des Parametertyps)
                                                          nwebclient.web.a            (Attribut eines Moduls)

Aufgeloest wird ueber die Imports der Datei (auch lokale Imports in Funktionen), Definitionen auf oberster Ebene,
Typannotationen von Parametern und einfache Zuweisungen x = Klasse(...).
"""
import ast
import builtins
import sys


STDLIB = set(getattr(sys, 'stdlib_module_names', ())) | {'__future__', 'typing'}
BUILTINS = set(dir(builtins))


def module_of(rel: str) -> str:
    """ 'src/pkg/sub/x.py' -> 'pkg.sub.x', 'pkg/__init__.py' -> 'pkg' """
    path = rel[:-3] if rel.endswith('.py') else rel
    if path.startswith('src/'):
        path = path[4:]
    if path.endswith('/__init__') or path == '__init__':
        path = path[:-len('/__init__')] if '/' in path else ''
    return path.replace('/', '.')


def import_base(node: ast.ImportFrom, package: str) -> str:
    if node.level == 0:
        return node.module or ''
    parts = package.split('.')
    base = '.'.join(parts[:len(parts) - node.level + 1])
    return base + ('.' + node.module if node.module else '')


def alias_map(tree: ast.Module, module: str, is_package: bool) -> dict:
    """ lokaler Name -> voll qualifizierter Name (Imports und Definitionen auf oberster Ebene) """
    package = module if is_package else module.rpartition('.')[0]
    res = {}
    for node in tree.body:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            res[node.name] = f'{module}.{node.name}'
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.asname:
                    res[a.asname] = a.name
                else:
                    res[a.name.split('.')[0]] = a.name.split('.')[0]
        elif isinstance(node, ast.ImportFrom):
            base = import_base(node, package)
            for a in node.names:
                if a.name != '*':
                    res[a.asname or a.name] = f'{base}.{a.name}'
    return res


def chain(node: ast.AST):
    """ a.b.c -> ['a', 'b', 'c'], None wenn kein reiner Namens-/Attributausdruck """
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    return parts[::-1]


def resolve(parts, aliases: dict, types: dict):
    if not parts:
        return None
    root, rest = parts[0], parts[1:]
    base = types.get(root) or aliases.get(root)
    if base is None:
        return None
    return '.'.join([base] + rest)


def annotation_type(ann: ast.AST, aliases: dict):
    """ erster aufloesbarer Name in einer Annotation, z.B. Optional[base.Page] -> nwebclient.base.Page """
    if ann is None:
        return None
    if isinstance(ann, ast.Constant) and isinstance(ann.value, str):
        try:
            ann = ast.parse(ann.value, mode='eval').body
        except SyntaxError:
            return None
    for node in ast.walk(ann):
        if isinstance(node, (ast.Name, ast.Attribute)):
            name = resolve(chain(node), aliases, {})
            if name and name.split('.')[0] not in STDLIB:
                return name
    return None


def variable_types(target: ast.AST, aliases: dict, cls_qual: str = None) -> dict:
    """ Variable -> Typ aus Parameter-Annotationen und Zuweisungen x = Klasse(...) """
    types = {'self': cls_qual, 'cls': cls_qual} if cls_qual else {}
    for node in ast.walk(target):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            a = node.args
            for arg in a.posonlyargs + a.args + a.kwonlyargs:
                t = annotation_type(arg.annotation, aliases)
                if t:
                    types[arg.arg] = t
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            t = annotation_type(node.annotation, aliases)
            if t:
                types[node.target.id] = t
        elif isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and len(node.targets) == 1:
            t = resolve(chain(node.value.func), aliases, {})
            if t and isinstance(node.targets[0], ast.Name) and t.rpartition('.')[2][:1].isupper():
                types[node.targets[0].id] = t
    return types


def used_refs(target: ast.AST, aliases: dict, cls_qual: str = None, own: str = '') -> list:
    """ voll qualifizierte Namen, die target verwendet (ohne Stdlib, Builtins und Elemente von own selbst) """
    types = variable_types(target, aliases, cls_qual)
    inner = {id(n.value) for n in ast.walk(target) if isinstance(n, ast.Attribute)}  # nur aeussere Ketten
    res = set()
    for node in ast.walk(target):
        if id(node) in inner or not isinstance(node, (ast.Name, ast.Attribute)):
            continue
        parts = chain(node)
        if not parts or parts[0] in ('self', 'cls') or (len(parts) == 1 and parts[0] in BUILTINS):
            continue
        name = resolve(parts, aliases, types)
        if name and name.split('.')[0] not in STDLIB and not (own and (name == own or name.startswith(own + '.'))):
            res.add(name)
    return sorted(res)
