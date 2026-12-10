"""
Unittests fuer nxrunner.projects.metrics und ProjectDir.part_metrics

    python -m unittest tests.test_metrics
"""
import os
import shutil
import subprocess
import tempfile
import unittest

from nwebclient import base
from nxrunner.projects import metrics as pm
from nxrunner.projects.dev import ProjectDir, Projects
from nxrunner.projects.metrics.history import MetricsHistory, month_of, previous_months
from nxrunner.projects.metrics.history_view import total_rows
from tests.test_fs import FakeNWeb

PY_SRC = '''"""
Doc
"""
# Kommentar
import os


class A:
    def f(self, x):
        if x and x > 1:
            return 1
        for i in range(3):
            pass
        return 0


def g():
    return [i for i in range(3) if i]
'''


class CountLinesTest(unittest.TestCase):

    def test_python(self):
        m = pm.count_lines(PY_SRC, 'py')
        self.assertEqual(18, m.lines)
        self.assertEqual(4, m.comment)
        self.assertEqual(4, m.blank)
        self.assertEqual(10, m.code)

    def test_block_comment(self):
        m = pm.count_lines('/*\n * x\n */\nint a;\n// b\n', 'c')
        self.assertEqual((1, 4, 0), (m.code, m.comment, m.blank))


class PythonFunctionsTest(unittest.TestCase):

    def test_functions(self):
        functions, classes = pm.language_for('py').functions(PY_SRC)
        self.assertEqual(1, classes)
        by_name = {f.name: f for f in functions}
        self.assertEqual({'A.f', 'g'}, set(by_name))
        self.assertEqual(6, by_name['A.f'].lines)
        self.assertEqual(4, by_name['A.f'].complexity)  # 1 + if + and + for
        self.assertEqual(2, by_name['g'].complexity)

    def test_syntax_error(self):
        m = pm.ProjectMetrics()
        pm.analyze_file(m, 'x.py', 'x.py', text='def (')
        self.assertEqual(1, len(m.parse_errors))


def functions(ext: str, src: str):
    """ :return: ({Name: FunctionMetrics}, Anzahl Klassen) """
    fs, classes = pm.language_for(ext).functions(src)
    return {f.name: f for f in fs}, classes


JAVA_SRC = '''package x;
@SuppressWarnings({"a"})
public class A<T> extends B {
    private String s = "{ kein Block";
    @Override
    public <R> List<R> foo(int a, Map<String, ?> m) throws IOException {
        if (a > 1 && a < 3) { return null; }
        list.forEach(x -> {
            if (x) y();
        });
        return a > 0 ? x : y;
    }
    A() { }
    static { init(); }
    enum E { X, Y; int v() { switch (1) { case 1: return 1; case 2 -> { } default: return 0; } } }
}
'''

CPP_SRC = '''#include <vector>
#define MAX(a, b) ((a) > (b) ? \\
   (a) : (b))
namespace ns {
template <typename T = int>
class Foo : public Bar<T> {
public:
    Foo(int a) : x(a), y(b) {}
    int get() const override { return x ? 1 : 2; }
    bool operator==(const Foo& o) const { return x == o.x && y == o.y; }
};
}
auto ns::Foo::run(int a) -> std::vector<int> {
    auto f = [&](int x) { return x > 1 || x < 0; };
    const char* s = R"(raw { string)";
    for (int i = 0; i < 3; i++) { if (i) continue; }
    return {};
}
typedef struct { int a; } S;
struct point p = {1, 2};
'''

RUST_SRC = '''/* aussen /* verschachtelt */ noch Kommentar { */
struct P<'a> { s: &'a str }
impl<'a, T: Display> fmt::Display for P<'a> {
    fn fmt(&self, f: &mut Formatter) -> Result {
        let c = '{';
        let r = r#"raw { "#;
        match self.s { "a" => 1, _ => 2 };
        let g = |x: i32| { if x > 0 && x < 9 { 1 } else { 2 } };
        Ok(())
    }
}
mod tests { #[test] fn t() { assert!(true); } }
'''

JS_SRC = '''const re = /[{]+\\//g;
class A extends B {
  static async foo(a, b = f()) { if (a ?? b) { return a?.x; } }
  get bar() { return 1; }
}
function top(x) { return x.map(y => { return y > 1 ? y : 0; }); }
const h = async (a) => { for (const k of a) {} };
module.exports = { m: function () { while (1) {} }, n(x) { return `${x}{`; } };
if (x) { y = a / b; }
'''

TS_SRC = '''export class S implements I {
  private f(a: number, b?: string): Promise<Map<string, number>> {
    return a > 1 ? x : y;
  }
}
'''


PHP_SRC = '''<html><style>body { color: red; }</style>
<?php
namespace App\\Models;

#[Attribute]
abstract class User extends Model implements I {
    # Kommentar mit {
    public function name(?string $a, int $b = 0): ?string {
        if ($a ?? $b and $c) { return $a?->x; }
        $f = function ($x) use ($a) {
            return $x > 1 ? 'a{' : "b}";
        };
        $s = <<<EOT
            Text { mit Klammer
            EOT;
        foreach ($list as $k => $v) {}
        return null;
    }
    private static function &ref() { return $this->x; }
}
$o = new class { function m() { } };
?>
<script>function js() { }</script>
<?php function tail() { while (true) {} } ?>
'''


class BraceLanguagesTest(unittest.TestCase):

    def test_php(self):
        fs, classes = functions('php', PHP_SRC)
        self.assertEqual(2, classes)
        self.assertEqual({'User.name', 'User.name.<closure>', 'User.ref', '<anonymous>.m', 'tail'}, set(fs))
        # 1 + if + ?? + and + foreach; ?string und ?-> zaehlen nicht
        self.assertEqual((8, 11, 5), (fs['User.name'].line, fs['User.name'].lines, fs['User.name'].complexity))
        self.assertEqual(2, fs['User.name.<closure>'].complexity)
        self.assertEqual(2, fs['tail'].complexity)
        m = pm.count_lines('<?php\n# a\n// b\n$x = 1;\n', 'php')
        self.assertEqual(('PHP', 2, 2), (m.language, m.code, m.comment))

    def test_java(self):
        fs, classes = functions('java', JAVA_SRC)
        self.assertEqual(2, classes)
        self.assertEqual({'A.foo', 'A.foo.<lambda>', 'A.A', 'A.E.v'}, set(fs))
        self.assertEqual((6, 7, 4), (fs['A.foo'].line, fs['A.foo'].lines, fs['A.foo'].complexity))
        self.assertEqual(2, fs['A.foo.<lambda>'].complexity)
        self.assertEqual(3, fs['A.E.v'].complexity)

    def test_cpp(self):
        fs, classes = functions('cpp', CPP_SRC)
        self.assertEqual(2, classes)
        self.assertEqual({'ns.Foo.Foo', 'ns.Foo.get', 'ns.Foo.operator==', 'ns::Foo::run', 'ns::Foo::run.<lambda>'},
                         set(fs))
        self.assertEqual((13, 6, 3), (fs['ns::Foo::run'].line, fs['ns::Foo::run'].lines,
                                      fs['ns::Foo::run'].complexity))
        self.assertEqual(2, fs['ns::Foo::run.<lambda>'].complexity)
        self.assertEqual('C++', fs['ns.Foo.get'].language)

    def test_c(self):
        fs, _ = functions('c', 'int main(int argc) {\n  switch (argc) { case 1: break; }\n  return 0;\n}\n')
        self.assertEqual((1, 4, 2), (fs['main'].line, fs['main'].lines, fs['main'].complexity))

    def test_rust(self):
        fs, classes = functions('rs', RUST_SRC)
        self.assertEqual(1, classes)
        self.assertEqual({'P.fmt', 'P.fmt.<closure>', 'tests.t'}, set(fs))
        self.assertEqual((4, 7, 3), (fs['P.fmt'].line, fs['P.fmt'].lines, fs['P.fmt'].complexity))
        self.assertEqual(3, fs['P.fmt.<closure>'].complexity)

    def test_javascript(self):
        fs, classes = functions('js', JS_SRC)
        self.assertEqual(1, classes)
        self.assertEqual({'A.foo', 'A.bar', 'top', 'top.<arrow>', 'h', 'm', 'n'}, set(fs))
        self.assertEqual(3, fs['A.foo'].complexity)  # if + ??, ?. zaehlt nicht
        self.assertEqual(1, fs['top'].complexity)
        self.assertEqual(2, fs['top.<arrow>'].complexity)

    def test_typescript(self):
        fs, classes = functions('ts', TS_SRC)
        self.assertEqual(1, classes)
        self.assertEqual((2, 3, 2), (fs['S.f'].line, fs['S.f'].lines, fs['S.f'].complexity))
        self.assertEqual('TypeScript', fs['S.f'].language)

    def test_count_lines(self):
        m = pm.count_lines('// a\nint x;\n\n/* b\n c */\n', 'java')
        self.assertEqual(('Java', 1, 3, 1), (m.language, m.code, m.comment, m.blank))


class ParamsDepthTest(unittest.TestCase):

    def test_python(self):
        fs, _ = functions('py', 'class A:\n    def f(self, a, *b, c=1, **d):\n        if a:\n            for x in b:\n'
                                '                pass\n        elif c:\n            pass\n')
        self.assertEqual((4, 2), (fs['A.f'].params, fs['A.f'].depth))  # elif zaehlt wie if

    def test_braces(self):
        fs, _ = functions('java', 'class A { int f(Map<String, Integer> m, int b) { if (b) { while (x) { } } '
                                  'else { } list.forEach(x -> { if (x) { } }); } }')
        self.assertEqual((2, 2), (fs['A.f'].params, fs['A.f'].depth))
        self.assertEqual((1, 1), (fs['A.f.<lambda>'].params, fs['A.f.<lambda>'].depth))
        fs, _ = functions('rs', 'impl A { fn f<T: Fn(i32)>(&mut self, a: T, b: (i32, i32)) { } }')
        self.assertEqual(2, fs['A.f'].params)
        fs, _ = functions('c', 'int main(void) { return 0; }')
        self.assertEqual(0, fs['main'].params)
        fs, _ = functions('js', 'const f = x => { };')
        self.assertEqual(1, fs['f'].params)


def analyze_texts(files: dict):
    m = pm.ProjectMetrics()
    dup = pm.DuplicateFinder()
    for path, text in files.items():
        pm.analyze_file(m, path, path, text=text, duplicates=dup)
    dup.apply()
    return m


class ProjectKennzahlenTest(unittest.TestCase):

    BLOCK = ''.join(f'x{i} = compute({i})\n' for i in range(8))

    def setUp(self):
        self.m = analyze_texts({
            'src/a.py': 'import os\n' + self.BLOCK + 'def f(a):\n    return a\n',
            'src/sub/b.py': self.BLOCK,
            'tests/test_a.py': 'def test_x():\n    assert True\n',
            'main.py': 'print(1)\n',
        })

    def test_duplicates(self):
        files = {f.path: f for f in self.m.files}
        self.assertEqual(8, files['src/a.py'].duplicated)
        self.assertEqual(8, files['src/sub/b.py'].duplicated)
        self.assertEqual(0, files['main.py'].duplicated)

    def test_test_ratio(self):
        self.assertTrue(pm.is_test_path('tests/test_a.py'))
        self.assertTrue(pm.is_test_path('src/FooTest.java'))
        self.assertTrue(pm.is_test_path('web/x.spec.ts'))
        self.assertFalse(pm.is_test_path('src/contest.py'))
        self.assertAlmostEqual(2 / 22, self.m.test_ratio())

    def test_subset_and_children(self):
        sub = self.m.subset('src')
        self.assertEqual({'src/a.py', 'src/sub/b.py'}, {f.path for f in sub.files})
        self.assertEqual(['f'], [f.name for f in sub.functions])
        rows = {r['name']: r for r in pm.children(self.m, '')}
        self.assertEqual({'src', 'tests', 'main.py'}, set(rows))
        self.assertTrue(rows['src']['is_dir'])
        self.assertEqual((2, 19), (rows['src']['files'], rows['src']['code']))
        self.assertEqual(['sub', 'a.py'], [r['name'] for r in pm.children(self.m, 'src')])

    def test_distribution(self):
        self.assertEqual(2, self.m.complexity_distribution()['1–5 einfach'])


class ProjectDirMetricsTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        path = self.tmp.name.replace('\\', '/')
        with open(os.path.join(path, 'a.py'), 'w') as f:
            f.write(PY_SRC)
        os.makedirs(os.path.join(path, 'pkg'))
        with open(os.path.join(path, 'pkg', 'b.js'), 'w') as f:
            f.write('function g(a, b) { if (a) { return b; } }\n')
        os.makedirs(os.path.join(path, 'node_modules'))
        with open(os.path.join(path, 'node_modules', 'x.js'), 'w') as f:
            f.write('var a;\n')
        self.runner = ProjectDir(path)

    def tearDown(self):
        self.tmp.cleanup()

    def test_op(self):
        res = self.runner.execute({'op': 'metrics'})
        self.assertTrue(res['success'])
        self.assertEqual(2, res['summary']['files'])
        self.assertEqual(11, res['summary']['code'])
        res = self.runner.execute({'op': 'metrics', 'directory': 'pkg', 'children': True})
        self.assertEqual(1, res['summary']['functions'])
        self.assertEqual(['b.js'], [r['name'] for r in res['children']])

    def test_part(self):
        p = base.Page(owner=self.runner)
        self.runner.part_metrics(p, {})
        html = str(p)
        self.assertIn('Lines of Code', html)
        self.assertIn('Python', html)

    def test_part_tabs(self):
        for params in [{'tab': 'tree'}, {'tab': 'tree', 'dir': 'pkg'}, {'tab': 'functions'}, {'tab': 'files'},
                       {'tab': 'hotspots'}, {'tab': 'languages'}, {'dir': '../..'}]:
            p = base.Page(owner=self.runner)
            self.runner.part_metrics(p, params)
            self.assertNotIn('Traceback', str(p), params)
        p = base.Page(owner=self.runner)
        self.runner.part_metrics(p, {'tab': 'tree'})
        self.assertIn('dir=pkg', str(p))  # Drill-down-Link ins Unterverzeichnis

    def test_cache(self):
        m1 = self.runner.code_metrics()
        self.assertIs(m1, self.runner.code_metrics())
        self.assertIsNot(m1, self.runner.code_metrics(refresh=True))


def git(path: str, *args: str, date: str = None):
    env = dict(os.environ, GIT_AUTHOR_NAME='t', GIT_AUTHOR_EMAIL='t@example.invalid',
               GIT_COMMITTER_NAME='t', GIT_COMMITTER_EMAIL='t@example.invalid')
    if date:
        env.update(GIT_AUTHOR_DATE=date, GIT_COMMITTER_DATE=date)
    subprocess.run(['git', *args], cwd=path, env=env, check=True, capture_output=True)


@unittest.skipIf(shutil.which('git') is None, 'git nicht installiert')
class MetricsHistoryTest(unittest.TestCase):
    """ Verlauf in der (SQLite-)Persistence und Nachtragen aus der git-Historie """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = self.tmp.name.replace('\\', '/')
        self.months = previous_months(3)  # die 3 Monate vor dem aktuellen
        git(self.path, 'init', '-q')
        self.commit('a.py', 'def f(a):\n    return a\n', self.months[0])
        self.commit('b.py', 'def g(a, b):\n    if a:\n        return b\n', self.months[2])
        self.runner = ProjectDir(self.path)
        self.runner.nweb = FakeNWeb()  # ohne Eltern ist der Runner sein eigener Root

    def commit(self, name: str, text: str, month: str):
        with open(os.path.join(self.path, name), 'w') as f:
            f.write(text)
        git(self.path, 'add', name)
        git(self.path, 'commit', '-q', '-m', name, date=f'{month}-15T12:00:00')

    def tearDown(self):
        self.tmp.cleanup()

    def items(self):
        return self.runner.metrics_history()['items']

    def test_live_once_per_month(self):
        self.runner.code_metrics()
        self.runner.code_metrics(refresh=True)
        items = self.items()
        self.assertEqual([(month_of(), 'live')], [(i['month'], i['source']) for i in items])
        self.assertEqual(2, items[0]['summary']['functions'])

    def test_backfill(self):
        res = self.runner.metrics_backfill(months=5)
        self.assertTrue(res['success'])
        self.runner._backfill.thread.join(60)
        status = self.runner._backfill.status
        self.assertEqual(([], self.months), (status['errors'], status['saved']))  # vor dem 1. Commit: nichts
        by_month = {i['month']: i for i in self.items()}
        self.assertEqual(1, by_month[self.months[0]]['summary']['functions'])
        self.assertEqual(1, by_month[self.months[1]]['summary']['functions'])  # Stand wie im Vormonat
        self.assertEqual(2, by_month[self.months[2]]['summary']['functions'])
        self.assertEqual('git', by_month[self.months[2]]['source'])
        # zweiter Lauf: nichts mehr zu tun
        self.runner.metrics_backfill(months=5)
        self.runner._backfill.thread.join(60)
        self.assertEqual([], self.runner._backfill.status['saved'])

    def test_backfill_all_months(self):
        res = self.runner.metrics_backfill(months='-1')  # aus dem Eingabefeld kommt ein String
        self.assertTrue(res['success'])
        self.runner._backfill.thread.join(60)
        self.assertEqual(self.months, self.runner._backfill.status['saved'])  # ab dem Monat des 1. Commits

    def test_pages(self):
        self.runner.code_metrics()
        p = base.Page(owner=self.runner)
        self.runner.part_metrics_history(p, {})
        self.assertIn('Metrik-Verlauf', str(p))
        projects = Projects({'repos': {}})
        projects.nweb = self.runner.nweb
        p = base.Page(owner=projects)
        projects.part_metrics(p, {})
        self.assertIn(self.runner.type, str(p))

    def test_total_loc(self):
        nw = self.runner.nweb
        a, b = MetricsHistory(nw, 'a'), MetricsHistory(nw, 'b')
        a.save('2026-01', {'code': 100}, 'live')
        a.save('2026-03', {'code': 150}, 'live')
        b.save('2026-02', {'code': 10}, 'git')
        totals = total_rows(MetricsHistory.all_rows(nw), 'code')
        self.assertEqual([('2026-01', 100), ('2026-02', 110), ('2026-03', 160)],
                         [(t['month'], t['summary']['code']) for t in totals])
        self.assertEqual(['live', 'git', 'git'], [t['source'] for t in totals])  # 03: b fortgeschrieben
        self.assertEqual('2 Projekte, 1 fortgeschrieben', totals[2]['note'])
        p = base.Page(owner=Projects({'repos': {}}))
        Projects.part_metrics_total(p, nw)
        self.assertIn('<svg', str(p))
        self.assertIn('2 Projekte, 1 fortgeschrieben', str(p))

    def test_without_persistence(self):
        self.runner.nweb = None
        self.runner.code_metrics()
        self.assertFalse(self.runner.metrics_history()['success'])
        p = base.Page(owner=self.runner)
        self.runner.part_metrics_history(p, {})
        self.assertIn('Keine nweb-Persistence', str(p))


if __name__ == '__main__':
    unittest.main()
