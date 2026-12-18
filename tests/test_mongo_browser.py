"""
Unittests fuer nxrunner.db.mongo_browser (mit mongomock statt echter MongoDB)

    python -m unittest tests.test_mongo_browser
"""
import datetime
import json
import unittest
from unittest import mock

from nwebclient import base as b

try:
    import mongomock
    from bson import ObjectId
except ImportError:  # pymongo/mongomock nicht installiert
    mongomock = None


@unittest.skipIf(mongomock is None, "pymongo und mongomock benoetigt")
class MongoBrowserTest(unittest.TestCase):

    def setUp(self):
        from nxrunner.db.mongo import MongoDB
        with mock.patch('pymongo.MongoClient', mongomock.MongoClient):
            self.m = MongoDB()
        self.col = self.m.client['t']['people']
        self.col.insert_many([
            dict(name='Anna', age=30, ts=datetime.datetime(2026, 1, 2)),
            dict(_id='str-id', name='Bob', tags=['a', 'b']),
            dict(_id=7, name='<b>Cem</b>', text='x' * 500),
        ])
        self.anna = self.col.find_one({'name': 'Anna'})

    def page(self, part, params) -> str:
        p = b.Page()
        part(p, params)
        return str(p)

    def test_keys(self):
        for _id in (self.anna['_id'], 'str-id', 7):
            key = self.m.doc_key({'_id': _id})
            self.assertEqual(self.m.parse_key(key), _id)
        # alte Aufrufe mit id=<hex>
        self.assertEqual(self.m.parse_key(str(self.anna['_id'])), self.anna['_id'])

    def test_update_doc(self):
        key = self.m.doc_key(self.anna)
        doc = '{"name": "Anna B", "age": 31, "ts": {"$date": "2026-02-03T00:00:00Z"}, "_id": 1}'
        res = self.m.execute(dict(type='mongodb', op='update_doc', db='t', collection='people', key=key, doc=doc))
        self.assertTrue(res['success'], res)
        saved = self.col.find_one({'_id': self.anna['_id']})
        self.assertEqual(saved['name'], 'Anna B')
        self.assertEqual(saved['ts'].year, 2026)
        self.assertEqual(self.col.count_documents({}), 3)

    def test_update_invalid(self):
        key = self.m.doc_key(self.anna)
        for doc in ('[1, 2]', '{kaputt'):
            res = self.m.execute_update_doc(dict(db='t', collection='people', key=key, doc=doc))
            self.assertFalse(res['success'], doc)
        res = self.m.execute_update_doc(dict(db='t', collection='people', key='"fehlt"', doc='{}'))
        self.assertFalse(res['success'])

    def test_insert_delete(self):
        res = self.m.execute_insert_doc(dict(db='t', collection='people', doc='{"name": "Dora"}'))
        self.assertTrue(res['success'], res)
        self.assertEqual(self.col.count_documents({}), 4)
        res = self.m.execute_delete_doc(dict(db='t', collection='people', key=res['key']))
        self.assertEqual(res['deleted'], 1)
        res = self.m.execute_delete_doc(dict(db='t', collection='people', key='"str-id"'))
        self.assertEqual(res['deleted'], 1)
        res = self.m.execute_delete_doc(dict(db='t', collection='people', id=str(self.anna['_id'])))
        self.assertEqual(res['deleted'], 1)
        self.assertEqual(self.col.count_documents({}), 1)

    def test_clear_collection(self):
        self.m.client['t']['other'].insert_one({'x': 1})
        res = self.m.execute_clear_collection(dict(db='t', collection='people'))
        self.assertEqual(res['count'], 3)
        self.assertEqual(self.col.count_documents({}), 0)
        self.assertEqual(self.m.client['t']['other'].count_documents({}), 1)

    def test_pages(self):
        html = self.page(self.m.part_db, {'db': 't'})
        self.assertIn('people', html)
        for view in ('docs', 'table'):
            html = self.page(self.m.part_col, {'db': 't', 'col': 'people', 'view': view})
            self.assertNotIn('Error', html, view)
            self.assertNotIn('<b>Cem</b>', html, view)
            self.assertIn('delete_doc', html, view)
            self.assertIn('clear_collection', html, view)
        self.assertIn('Tabellenansicht', self.page(self.m.part_col, {'db': 't', 'col': 'people'}))
        self.assertIn('x' * 120 + '...', self.page(self.m.part_col, {'db': 't', 'col': 'people', 'view': 'table'}))

    def test_shorten_large_fields(self):
        big = 'y' * 4000
        self.col.insert_one(dict(_id='big', small='ok', big=big, nested={'data': big, 'n': 1}, items=[big, 2]))
        short = self.m.shorten_value(self.col.find_one({'_id': 'big'}))
        self.assertEqual(short['small'], 'ok')
        self.assertEqual(short['nested']['n'], 1)
        self.assertEqual(short['items'][1], 2)
        for value in (short['big'], short['nested']['data'], short['items'][0]):
            self.assertIn('[gekuerzt, 3.9 KB]', value)
            self.assertLess(len(value), 300)
        self.assertEqual(self.m.shorten_value('z' * 3000), 'z' * 3000)
        html = self.page(self.m.part_col, {'db': 't', 'col': 'people'})
        self.assertIn('gekuerzt', html)
        self.assertNotIn(big, html)
        # Bearbeiten zeigt das Feld vollstaendig
        self.assertIn(big, self.page(self.m.part_doc, {'db': 't', 'col': 'people', 'key': '"big"'}))

    def test_pager(self):
        html = self.page(self.m.part_col, {'db': 't', 'col': 'people', 'limit': '2'})
        self.assertIn('1 - 2 / 3', html)
        self.assertIn('Weiter', html)

    def test_edit_page(self):
        html = self.page(self.m.part_doc, {'db': 't', 'col': 'people', 'key': self.m.doc_key(self.anna)})
        self.assertIn('Anna', html)
        self.assertIn('update_doc', html)
        self.assertIn('insert_doc', self.page(self.m.part_doc, {'db': 't', 'col': 'people'}))
        self.assertIn('Error', self.page(self.m.part_doc, {'db': 't', 'col': 'people', 'key': '"fehlt"'}))


if __name__ == '__main__':
    unittest.main()
