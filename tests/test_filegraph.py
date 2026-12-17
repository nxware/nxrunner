"""
Unittests fuer nxrunner.filegraph

    python -m unittest tests.test_filegraph
"""
import json
import os
import tempfile
import unittest

from nwebclient import base as b

from nxrunner.filegraph import FileGraph, headings, read_lines, same_lines

MD = """Einleitung

# Titel
Text zum Titel

## Teil A
Inhalt A
```
# kein Heading im Code
```
### A.1
Inhalt A.1

## Teil B
Inhalt B
"""


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w', encoding='utf-8') as f:
        f.write(text)


class FileGraphTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.a = os.path.join(self.tmp.name, 'a')
        self.b = os.path.join(self.tmp.name, 'b')
        write(os.path.join(self.a, 'AGENTS.md'), "- Regel 1\n- Regel 2\n\n- Regel 3\n")
        write(os.path.join(self.a, 'README.md'), MD)
        write(os.path.join(self.a, 'sub', 'x.py'), "print(1)\n")
        write(os.path.join(self.a, '.git', 'config'), "")
        write(os.path.join(self.b, 'proj', 'AGENTS.md'), "- Regel 1\n- Regel 3\n- Anders\n")
        self.g = FileGraph(dirs=[self.a, self.b])

    def tearDown(self):
        self.tmp.cleanup()

    def labels(self, nodes):
        return [n['label'] for n in nodes]

    def test_helpers(self):
        self.assertEqual([h[2] for h in headings(MD.splitlines())], ['Titel', 'Teil A', 'A.1', 'Teil B'])
        self.assertEqual(same_lines(['a', ' b', '', 'c'], ['b', 'a', '', 'x']), 2)
        path = os.path.join(self.a, 'alt.md')
        with open(path, 'wb') as f:
            f.write('Prüfung\n'.encode('cp1252'))
        self.assertEqual(read_lines(path), ['Prüfung'])

    def test_expand_dir(self):
        nodes = self.g.expand(self.g.json_id('d', self.a))
        self.assertEqual(self.labels(nodes), ['sub/', 'AGENTS.md', 'README.md'])  # ohne .git, Verzeichnisse zuerst
        readme = nodes[2]
        self.assertEqual((readme['kind'], readme['expandable'], readme['color_key']), ('md', True, 'readme.md'))

    def test_compare_refs(self):
        agents = self.g.file_node(os.path.join(self.a, 'AGENTS.md'))
        other = self.g.file_node(os.path.join(self.b, 'proj', 'AGENTS.md'))
        self.assertEqual(agents['refs'], [])  # noch keine andere Vergleichsdatei bekannt
        self.assertEqual(other['refs'], [[agents['id']]])
        self.assertEqual(other['ref_names'], ['2 gleiche Zeilen'])
        self.assertEqual(agents['color_key'], other['color_key'])
        again = self.g.file_node(os.path.join(self.a, 'AGENTS.md'))  # z.B. nach erneutem Aufklappen
        self.assertEqual(again['refs'], [[other['id']]])  # ungerichtet, graph.js zeichnet nur eine Linie

    def test_expand_dir_does_not_scan(self):
        """ Aufklappen darf die Verzeichnisse nicht nach Vergleichsdateien durchsuchen (langsam bei ~/dev) """
        self.g.compare_files = lambda root: self.fail("compare_files beim Aufklappen")
        self.g.expand(self.g.json_id('d', self.a))
        self.g.expand(self.g.json_id('d', os.path.join(self.b, 'proj')))
        self.assertEqual(len(self.g.seen_compare), 2)

    def test_scan_limit(self):
        import nxrunner.filegraph as fg
        old, fg.MAX_SCAN_DIRS = fg.MAX_SCAN_DIRS, 1
        try:
            self.assertEqual(self.g.compare_files(self.tmp.name), [])  # nur tmp selbst durchsucht
        finally:
            fg.MAX_SCAN_DIRS = old
        self.assertEqual(len(self.g.compare_files(self.tmp.name)), 2)

    def test_markdown(self):
        path = os.path.join(self.a, 'README.md')
        top = self.g.expand(self.g.json_id('f', path))
        self.assertEqual([n['kind'] for n in top], ['source', 'heading'])
        self.assertEqual(top[0]['text'], 'Einleitung')
        title = self.g.expand(top[1]['id'])
        self.assertEqual(self.labels(title), ['README.md', '## Teil A', '## Teil B'])
        self.assertEqual(title[0]['text'], 'Text zum Titel')
        part_a = self.g.expand(title[1]['id'])
        self.assertIn('# kein Heading im Code', part_a[0]['text'])
        self.assertEqual(self.labels(part_a)[1:], ['### A.1'])

    def test_outside_and_compare_paths(self):
        with self.assertRaises(ValueError):
            self.g.expand(self.g.json_id('d', os.path.dirname(self.tmp.name)))
        res = json.loads(self.g.page_graph_data({'node': self.g.json_id('d', self.b), 'compare': '1'}))
        self.assertTrue(res['success'], res)
        self.assertEqual(self.labels(res['paths'][0]['nodes']), ['b/', 'proj/', 'AGENTS.md'])

    def test_ops_and_pages(self):
        g = FileGraph()
        self.assertIn('Noch keine', str(g.page_graph({})))
        self.assertTrue(g.execute(dict(op='add_dir', path=self.a))['success'])
        self.assertFalse(g.execute(dict(op='add_dir', path='/gibt/es/nicht'))['success'])
        p = b.Page()
        g.part_index(p, {})
        self.assertIn('remove_dir', str(p))
        html = str(g.page_graph({}))
        self.assertIn('var GRAPH = ', html)
        self.assertIn('Vergleichsdateien einblenden', html)
        self.assertTrue(g.execute(dict(op='remove_dir', path=self.a))['success'])
        self.assertEqual(g.dirs, [])


if __name__ == '__main__':
    unittest.main()
