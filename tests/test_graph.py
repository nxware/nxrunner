"""
Unittests fuer nxrunner.graph.BaseGraph und den ProjectGraph darauf

    python -m unittest tests.test_graph
"""
import json
import os
import tempfile
import unittest

from nxrunner.graph import BaseGraph, resource
from nxrunner.projects.pgraph import ProjectGraph


class DemoGraph(BaseGraph):
    TITLE = "Demo"

    def start(self, params):
        if params.get('fail'):
            raise ValueError("kaputt")
        return self.TITLE, [self.node('a|1', 'A', 'x')]

    def expand_handlers(self):
        return {'a': lambda n: [self.node('b|' + n, 'B' + n, 'y', expandable=False)]}

    def data_modes(self):
        return {'info': lambda node: {'node': node}}


class BaseGraphTest(unittest.TestCase):

    def setUp(self):
        self.g = DemoGraph('demo')

    def test_expand(self):
        self.assertEqual(self.g.expand('a|1')[0]['id'], 'b|1')
        with self.assertRaises(ValueError):
            self.g.expand('z|1')

    def test_graph_data(self):
        self.assertEqual(json.loads(self.g.page_graph_data({'node': 'a|1'}))['nodes'][0]['label'], 'B1')
        self.assertEqual(json.loads(self.g.page_graph_data({'node': 'a|1', 'info': '1'})), {'success': True, 'node': 'a|1'})
        res = json.loads(self.g.page_graph_data({'node': 'z|1'}))
        self.assertFalse(res['success'])
        self.assertIn('ValueError', res['message'])

    def test_page(self):
        html = str(self.g.page_graph({}))
        self.assertIn('var GRAPH = ', html)
        self.assertIn('demo=graph_data', html)
        self.assertIn('graphFreeze', html)
        self.assertIn('kaputt', str(self.g.page_graph({'fail': '1'})))

    def test_one_js_for_all(self):
        js = resource('graph.js')
        for name in ('graphFreeze', 'graphCollapseAll', 'graphFit', 'gUpdateRefs', 'gShowDetail', 'gRunAction'):
            self.assertIn('function ' + name, js)
        self.assertIn('#graph-detail', resource('graph.css'))


class ProjectGraphTest(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        root = self.dir.name
        os.makedirs(os.path.join(root, 'demo'))
        with open(os.path.join(root, 'demo', '__init__.py'), 'w') as f:
            f.write("class A:\n    def run(self):\n        return helper()\n\n\ndef helper():\n    return 1\n")
        with open(os.path.join(root, 'README.md'), 'w') as f:
            f.write("# Demo\nSiehe demo.A\n")
        self.g = ProjectGraph(args={'repos': {'demo': root}})

    def tearDown(self):
        self.dir.cleanup()

    def test_start_and_expand(self):
        title, nodes = self.g.start({'project': 'demo'})
        self.assertEqual(title, 'Project Graph: demo')
        self.assertEqual(nodes[0]['id'], 'p|demo')
        kinds = {n['kind'] for n in self.g.expand('p|demo')}
        self.assertEqual(kinds, {'package', 'doc'})
        members = {n['label'] for n in self.g.expand('k|demo|demo|demo')}
        self.assertEqual(members, {'A', 'helper()'})

    def test_data_modes_and_old_pages(self):
        res = json.loads(self.g.page_pgraph_data({'node': 'f|demo|demo/__init__.py|A.run', 'ext': '1'}))
        self.assertTrue(res['success'], res)
        self.assertIn('demo.helper', res['names'])
        html = str(self.g.page_pgraph({'project': 'demo'}))
        self.assertIn('"roots_label": "Projekte zur', html)
        self.assertIn('Erweiterte Verbindungen ermitteln', html)

    def test_adhoc_error(self):
        self.assertIn('Verzeichnis nicht gefunden', str(self.g.page_graph({'path': '/gibt/es/nicht'})))


if __name__ == '__main__':
    unittest.main()
