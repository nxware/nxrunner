"""
Unittests fuer nxrunner.db.graph (mit SQLite im Speicher)

    python -m unittest tests.test_db_graph
"""
import json
import sqlite3
import unittest

from nwebclient import base as b

from nxrunner.db.browser import DbBrowser
from nxrunner.db.graph import DbGraph, node_id, MAX_DIRECT


def create_db():
    conn = sqlite3.connect(':memory:', check_same_thread=False)
    conn.executescript("""
        CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE pet (id INTEGER PRIMARY KEY, owner_id INTEGER REFERENCES person(id), name TEXT);
        CREATE TABLE note (txt TEXT, person_id INTEGER REFERENCES person(id));
        INSERT INTO person (name) VALUES ('Anna'), ('Bob');
        INSERT INTO pet (owner_id, name) VALUES (1, 'Rex'), (1, 'Mia'), (NULL, 'Streuner');
        INSERT INTO note VALUES ('n1', 2);
    """)
    for i in range(MAX_DIRECT + 1):
        conn.execute("INSERT INTO pet (owner_id, name) VALUES (2, ?)", [f'p{i}'])
    conn.commit()
    return conn


class DbGraphTest(unittest.TestCase):

    def setUp(self):
        self.graph = DbGraph(create_db())

    def ids(self, nodes):
        return {json.loads(n['id'])[1] + ':' + str(n.get('values', {}).get('name', n['label'])) for n in nodes}

    def test_start_nodes(self):
        tables = [n['label'] for n in self.graph.start_nodes()]
        self.assertEqual(sorted(tables), ['note', 'person', 'pet'])
        row = self.graph.start_nodes('pet', '{"id": 1}')[0]
        self.assertEqual(row['values']['name'], 'Rex')
        self.assertIn('pet #1', row['label'])

    def test_table_refs(self):
        nodes = {n['label']: n for n in self.graph.start_nodes()}
        self.assertEqual(nodes['pet']['refs'], [[node_id('t', 'person')]])
        self.assertEqual(nodes['pet']['ref_names'], ['owner_id → id'])
        self.assertEqual(nodes['note']['refs'], [[node_id('t', 'person')]])
        self.assertEqual(nodes['person']['refs'], [])

    def test_row_refs(self):
        row = self.graph.start_nodes('pet', '{"id": 1}')[0]
        person = self.graph.start_nodes('person', '{"id": 1}')[0]
        self.assertEqual(row['refs'], [[person['id']]])
        self.assertEqual(row['ref_names'], ['owner_id'])
        self.assertEqual(self.graph.start_nodes('pet', '{"id": 3}')[0]['refs'], [])  # owner_id NULL

    def test_expand_row_referenced(self):
        nodes = self.graph.expand(node_id('r', 'pet', {'id': 1}))
        self.assertEqual(self.ids(nodes), {'person:Anna'})
        self.assertEqual(nodes[0]['edge'], {'label': 'owner_id', 'reverse': False})

    def test_expand_row_referencing(self):
        nodes = self.graph.expand(node_id('r', 'person', {'id': 1}))
        self.assertEqual(self.ids(nodes), {'pet:Rex', 'pet:Mia'})
        self.assertTrue(all(n['edge']['reverse'] for n in nodes))

    def test_group_and_rowid(self):
        nodes = self.graph.expand(node_id('r', 'person', {'id': 2}))
        kinds = sorted(n['kind'] for n in nodes)
        self.assertEqual(kinds, ['group', 'row'])  # note direkt (rowid), pet als Gruppe
        group = next(n for n in nodes if n['kind'] == 'group')
        self.assertEqual(len(self.graph.expand(group['id'])), MAX_DIRECT + 1)
        note = next(n for n in nodes if n['kind'] == 'row')
        self.assertEqual(json.loads(note['id'])[2], {'__rowid__': 1})
        self.assertEqual(self.ids(self.graph.expand(note['id'])), {'person:Bob'})

    def test_expand_table_and_errors(self):
        self.assertEqual(len(self.graph.expand(node_id('t', 'person'))), 2)
        self.assertFalse(self.graph.execute(dict(op='expand_node', node=node_id('t', 'nix')))['success'])
        res = json.loads(self.graph.page_graph_data({'node': node_id('r', 'pet', {'id': 99})}))
        self.assertFalse(res['success'])

    def test_row_link(self):
        conn = self.graph.browser().conn
        conn.row_factory = sqlite3.Row
        row = conn.execute('SELECT * FROM pet WHERE id = 2').fetchone()
        conn.row_factory = None
        link = self.graph.row_link('pet', row)
        self.assertIn('dbgraph=graph', link)
        self.assertIn('key=%7B%22id%22%3A+2%7D', link)

    def test_row_dict_tuple(self):
        self.assertEqual(DbGraph.row_dict((1, 'x'), ['id', 'name']), {'id': 1, 'name': 'x'})
        with self.assertRaises(ValueError):
            DbGraph.row_dict((1,), ['id', 'name'])

    def test_pages_render(self):
        p = b.Page()
        self.graph.part_index(p, {})
        self.assertIn('person', str(p))
        self.assertNotIn('Error', str(p))
        html = str(self.graph.page_graph({'table': 'pet', 'key': '{"id": 1}'}))
        self.assertIn('var GRAPH = ', html)
        self.assertIn('"ref_ancestors": true', html)
        self.assertIn('graphCollapseAll', html)
        self.assertIn('DbGraph: pet', html)
        self.assertIn('alert', str(self.graph.page_graph({'table': 'nix'})))
        self.assertIn('Rex', html)


class FakeDB:
    extended_row = False

    def __init__(self, connection):
        self.connection = connection


class ExtendedRowTest(unittest.TestCase):

    def test_enable_extended_row(self):
        inner = FakeDB(sqlite3.connect(':memory:'))
        outer = FakeDB(inner)
        DbBrowser.enable_extended_row(outer)
        self.assertTrue(outer.extended_row)
        self.assertTrue(inner.extended_row)


if __name__ == '__main__':
    unittest.main()
