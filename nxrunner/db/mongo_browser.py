"""
Datenbank-Browser fuer MongoDB (nxrunner.db.mongo:MongoDB)

  - Kollektionen mit Anzahl der Dokumente
  - Dokumentansicht (JSON) und Tabellenansicht, umschaltbar ueber view=docs|table,
    Felder ab 3 KB werden dort gekuerzt angezeigt (beim Bearbeiten vollstaendig)
  - Dokument anlegen, bearbeiten (als Extended JSON) und loeschen
  - Kollektion leeren (alle Dokumente loeschen, Indizes bleiben)

Dokumente werden ueber ihre _id als Extended JSON angesprochen (key, z.B. {"$oid": "..."}),
damit auch _id-Werte funktionieren, die keine ObjectId sind.
"""
import json

from nwebclient import base as b
from nwebclient import web as w


def js_json(value) -> str:
    """ JSON fuer ein Inline-Script, ohne dass ein Wert das <script>-Tag beenden kann """
    return json.dumps(value).replace('<', '\\u003c')


class MongoBrowserMixin:
    """ Erwartet self.client (pymongo.MongoClient) und self.json_util (bson.json_util) """
    BROWSER_PAGE_SIZE = 50
    BROWSER_CELL_LEN = 120
    BROWSER_FIELD_MAX = 3 * 1024  # Felder ab dieser Groesse (Bytes) gekuerzt anzeigen
    BROWSER_FIELD_PREVIEW = 200
    VIEWS = ('docs', 'table')

    def define_browser_sigs(self):
        from nwebclient import dev as d
        res = dict(success='bool', message='str', count='int')
        self.define_sig(d.PStr('op', 'update_doc'), d.PStr('db'), d.PStr('collection'), d.PStr('key'),
                        d.PStr('doc')).set_description(
            "Dokument ersetzen: key = _id als Extended JSON, doc = Dokument als JSON, _id bleibt").r(**res)
        self.define_sig(d.PStr('op', 'insert_doc'), d.PStr('db'), d.PStr('collection'),
                        d.PStr('doc')).set_description("Dokument als JSON anlegen").r(**res)
        self.define_sig(d.PStr('op', 'delete_doc'), d.PStr('db'), d.PStr('collection'),
                        d.PStr('key')).set_description(
            "Dokument loeschen: key = _id als Extended JSON (alternativ id = ObjectId als Hex)").r(**res)
        self.define_sig(d.PStr('op', 'clear_collection'), d.PStr('db'), d.PStr('collection')).set_description(
            "Alle Dokumente einer Kollektion loeschen, Kollektion und Indizes bleiben").r(**res)

    # --- Schluessel und Dokumente --------------------------------------------------------------------

    def doc_key(self, doc: dict) -> str:
        return self.json_util.dumps(doc.get('_id'))

    def parse_key(self, key: str):
        """ _id aus Extended JSON; eine reine ObjectId als Hex (alte Aufrufe mit id=...) geht auch """
        from bson import ObjectId
        if ObjectId.is_valid(key):
            return ObjectId(key)
        return self.json_util.loads(key)

    def parse_doc(self, value) -> dict:
        doc = value if isinstance(value, dict) else self.json_util.loads(value or '{}')
        if not isinstance(doc, dict):
            raise ValueError("Dokument muss ein JSON-Objekt sein")
        return doc

    def load_doc(self, db: str, collection: str, key: str) -> dict:
        doc = self.client[db][collection].find_one({'_id': self.parse_key(key)})
        if doc is None:
            raise ValueError(f"Dokument {key} nicht gefunden")
        return doc

    # --- Operationen ---------------------------------------------------------------------------------

    def execute_update_doc(self, data: dict):
        try:
            doc = self.parse_doc(data.get('doc'))
            doc.pop('_id', None)
            res = self.client[data['db']][data['collection']].replace_one({'_id': self.parse_key(data['key'])}, doc)
            if res.matched_count == 0:
                return self.fail("Dokument nicht gefunden")
            return self.success(f"{res.modified_count} Dokument(e) geaendert", count=res.modified_count)
        except Exception as e:
            return self.fail(f"{type(e).__name__}: {e}")

    def execute_insert_doc(self, data: dict):
        try:
            res = self.client[data['db']][data['collection']].insert_one(self.parse_doc(data.get('doc')))
            return self.success("Dokument angelegt", count=1, key=self.json_util.dumps(res.inserted_id))
        except Exception as e:
            return self.fail(f"{type(e).__name__}: {e}")

    def execute_delete_doc(self, data: dict):
        try:
            key = self.parse_key(data.get('key') or data['id'])
            res = self.client[data['db']][data['collection']].delete_one({'_id': key})
            return self.success(f"{res.deleted_count} Dokument(e) geloescht", count=res.deleted_count,
                                deleted=res.deleted_count, ui_reload=True)
        except Exception as e:
            return self.fail(f"{type(e).__name__}: {e}")

    def execute_clear_collection(self, data: dict):
        db, collection = data['db'], data['collection']
        res = self.client[db][collection].delete_many({})
        self.info(f"Kollektion {db}.{collection} geleert: {res.deleted_count} Dokument(e) geloescht")
        return self.success(f"{res.deleted_count} Dokument(e) geloescht", count=res.deleted_count, ui_reload=True)

    # --- Seiten --------------------------------------------------------------------------------------

    def part_db(self, p: b.Page, params={}):
        dbname = params['db']
        mdb = self.client[dbname]
        p.h2(f"DB: {w.escape(dbname)}")
        p(w.a("Zurueck", self.link(self.part_index), hint="Zur Datenbankliste"))
        rows = [dict(name=c, count=mdb[c].estimated_document_count()) for c in sorted(mdb.list_collection_names())]
        name_col = w.Grid.col('name', title="Kollektion", html=True, value=lambda row: w.a(
            w.escape(row['name']), self.link(self.part_col, db=dbname, col=row['name']), hint="Dokumente anzeigen"))
        p.grid(rows, [name_col, w.Grid.col('count', title="Dokumente")], params=params, empty="Keine Kollektionen")

    def part_col(self, p: b.Page, params={}):
        db, col = params['db'], params['col']
        view = params.get('view', 'docs')
        if view not in self.VIEWS:
            view = 'docs'
        limit = int(params.get('limit', self.BROWSER_PAGE_SIZE))
        offset = int(params.get('offset', 0))
        collection = self.client[db][col]
        p.h2(f"DB: {w.escape(db)} Collection: {w.escape(col)}")
        self.ui_col_nav(p, db, col, view)
        self.ui_col_pager(p, db, col, view, offset, limit, collection.count_documents({}))
        docs = list(collection.find({}).skip(offset).limit(limit))
        if not docs:
            p.div("Keine Dokumente")
        elif view == 'table':
            self.ui_table_view(p, db, col, docs, params, limit)
        else:
            self.ui_docs_view(p, db, col, docs)
        p.pre('', id='result')

    def ui_col_nav(self, p: b.Page, db: str, col: str, view: str):
        other = 'table' if view == 'docs' else 'docs'
        label = "Tabellenansicht" if other == 'table' else "Dokumentansicht"
        p.div(' | '.join([
            w.a("Zurueck", self.link(self.part_db, db=db), hint="Zur Kollektionsliste"),
            w.a(label, self.link(self.part_col, db=db, col=col, view=other), hint="Ansicht umschalten"),
            w.a("Neues Dokument", self.link(self.part_doc, db=db, col=col, view=view),
                hint="Dokument als JSON anlegen"),
        ]))
        job = js_json(dict(type=self.type, op='clear_collection', db=db, collection=col))
        msg = js_json(f"Wirklich ALLE Dokumente in {db}.{col} loeschen?")
        p(w.button_js("Kollektion leeren", f'if (confirm({msg})) exec_job({job});',
                      hint="Loescht alle Dokumente der Kollektion (mit Rueckfrage), Indizes bleiben erhalten"))

    def ui_col_pager(self, p: b.Page, db: str, col: str, view: str, offset: int, limit: int, total: int):
        links = [f"{offset + 1 if total else 0} - {min(offset + limit, total)} / {total}"]
        if offset > 0:
            links.append(w.a("Zurueck", self.link(self.part_col, db=db, col=col, view=view, limit=limit,
                                                  offset=max(0, offset - limit)), hint="Vorherige Seite"))
        if offset + limit < total:
            links.append(w.a("Weiter", self.link(self.part_col, db=db, col=col, view=view, limit=limit,
                                                 offset=offset + limit), hint="Naechste Seite"))
        p.div(' | '.join(links))

    def ui_doc_actions(self, db: str, col: str, key: str, view: str) -> str:
        edit = w.a("Edit", self.link(self.part_doc, db=db, col=col, key=key, view=view),
                   hint="Dokument als JSON bearbeiten")
        job = js_json(dict(type=self.type, op='delete_doc', db=db, collection=col, key=key))
        delete = w.button_js("Delete", f'if (confirm("Dokument loeschen?")) exec_job({job});',
                             hint="Dokument loeschen (mit Rueckfrage)")
        return edit + ' ' + delete

    def shorten_value(self, value):
        """
          Felder ab BROWSER_FIELD_MAX Bytes (als Extended JSON) werden fuer die Anzeige gekuerzt,
          dicts und Listen werden durchlaufen, damit nur die grossen Felder gekuerzt werden
        """
        if isinstance(value, dict):
            return {k: self.shorten_value(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.shorten_value(v) for v in value]
        s = self.json_util.dumps(value)
        size = len(s.encode('utf-8'))
        if size < self.BROWSER_FIELD_MAX:
            return value
        return f"{s[:self.BROWSER_FIELD_PREVIEW]}... [gekuerzt, {size / 1024:.1f} KB]"

    def ui_docs_view(self, p: b.Page, db: str, col: str, docs: list):
        for doc in docs:
            p.div(self.ui_doc_actions(db, col, self.doc_key(doc), 'docs'))
            p.pre(self.json_util.dumps(self.shorten_value(doc), indent=2), escape=True)

    def table_cell(self, value):
        """ lange Werte in der Tabellenansicht kuerzen """
        if isinstance(value, str) and len(value) > self.BROWSER_CELL_LEN:
            return value[:self.BROWSER_CELL_LEN] + '...'
        return value

    def ui_table_view(self, p: b.Page, db: str, col: str, docs: list, params: dict, limit: int):
        rows = [{k: self.table_cell(v) for k, v in row.items()}
                for row in self.grid_rows(map(self.shorten_value, docs))]
        cols = self.grid_cols(rows)
        for row, doc in zip(rows, docs):
            row['__key'] = self.doc_key(doc)
        cols.append(w.Grid.col(None, title='', html=True, sortable=False,
                               value=lambda row: self.ui_doc_actions(db, col, row['__key'], 'table')))
        p.grid(rows, cols, params=params, page_size=limit)

    def part_doc(self, p: b.Page, params={}):
        """ mit key bearbeiten, ohne key neues Dokument anlegen """
        db, col, key = params['db'], params['col'], params.get('key')
        view = params.get('view', 'docs')
        try:
            doc = self.load_doc(db, col, key) if key else {}
        except Exception as e:
            p.div("Error: " + w.escape(str(e)), _class='error')
            return
        p.h2(("Bearbeiten: " if key else "Neu: ") + w.escape(f"{db}.{col}"))
        p(w.a("Zurueck", self.link(self.part_col, db=db, col=col, view=view), hint="Zur Kollektion"))
        if key:
            p.prop("_id", w.escape(key))
        text = self.json_util.dumps({k: v for k, v in doc.items() if k != '_id'}, indent=2)
        p(w.textarea(text, escape=True, id='mongo_doc', rows='25', style='width: 100%; font-family: monospace;',
                     title='Dokument als JSON, Sondertypen als Extended JSON, z.B. {"$date": "..."}'))
        job = dict(type=self.type, op='update_doc' if key else 'insert_doc', db=db, collection=col, doc='#mongo_doc')
        if key:
            job['key'] = key
        hint = "Dokument ersetzen, _id bleibt erhalten" if key else "Dokument anlegen, _id vergibt MongoDB"
        p(self.action_btn_parametric("Speichern", job, hint=hint))
        p.pre('', id='result')
