"""
  DbGraph: Datensaetze einer DB-API-Datenbank als aufklappbarer Graph (wie ProjectGraph)

    Config (runners):
        dbbrowser: nxrunner.db.browser:DbBrowser     # z.B. mit db_url bzw. ':nweb:'
        dbgraph: nxrunner.db.graph:DbGraph           # nutzt den Runner dbbrowser (Arg browser)

    DbGraph('sqlite:///x.db')                       # eigene Verbindung (wie DbBrowser)

  Seite graph (?type=dbgraph&dbgraph=graph&table=<t>&key=<json>) zeigt den Graph ueber das ganze Fenster
  (nxrunner.graph.BaseGraph, Verhalten in resources/graph.js):

    Tabelle   -> die ersten Datensaetze
    Datensatz -> referenzierte Datensaetze (eigene Fremdschluessel) und
                 referenzierende Datensaetze (Fremdschluessel anderer Tabellen auf diesen Datensatz),
                 bei mehr als MAX_DIRECT als Gruppe "tabelle.spalte (n)"
    Gruppe    -> die referenzierenden Datensaetze

  Zusaetzlich zeichnet der Browser die Fremdschluessel (FK -> PK) zwischen allen sichtbaren Knoten (refs der Knoten,
  Knoten-ID als Schluessel):
  zwischen Tabellen (gestrichelt) und zwischen Datensaetzen, wenn die Ziel-Spalte der Schluessel der Ziel-Tabelle ist.

  Datensaetze werden wie im DbBrowser ueber den Primaerschluessel (SQLite sonst rowid) adressiert.
  Die Kinder eines Knotens liefert die Seite graph_data (&node=<id>) als JSON.
"""
import json

from nwebclient import runner as r
from nwebclient import base as b
from nwebclient import util as u
from nwebclient import web as w
from nwebclient.runner import op

from nxrunner.db.browser import DbBrowser, ROWID
from nxrunner.db.nwebtable import dbapi_connection
from nxrunner.graph import BaseGraph

MAX_DIRECT = 10
LABEL_COLUMNS = ('name', 'title', 'titel', 'label', 'bezeichnung', 'caption', 'subject')
LABEL_LENGTH = 30


def node_id(kind: str, *parts) -> str:
    """ Knoten-ID als JSON-Liste, z.B. ["r", "person", {"id": 1}] """
    return BaseGraph.json_id(kind, *parts)


def short(value, length: int = LABEL_LENGTH) -> str:
    s = '' if value is None else str(value)
    return s if len(s) <= length else s[:length - 1] + '…'


class DbGraph(BaseGraph):
    """
      Graph ueber Datensaetze, aufklappbar ueber Fremdschluessel in beide Richtungen.
      :param connection: wie DbBrowser; ohne Angabe wird der DbBrowser-Runner browser aus dem Dispatcher genutzt
                         (fehlt er, eine eigene Verbindung zur nweb-Persistence ':nweb:')
      :param browser: Typ des DbBrowser-Runners im Dispatcher
    """

    TITLE = "DbGraph"
    THEMES = {
        'light': {'tree': '#bbbbbb', 'src_bg': '#ffffff', 'src_border': '#c8ccd2',
                  'edge': {'fk': '#2f6fd8', 'fkt': '#2f6fd8'},
                  'node': {'table': ['#1f4e79', '#10283f', '#ffffff'], 'row': ['#dbe8fb', '#3b82f6', '#1b2a44'],
                           'group': ['#fbeccb', '#d4a64a', '#222222']}},
        'dark': {'tree': '#555b66', 'src_bg': '#1d2027', 'src_border': '#3d434e',
                 'edge': {'fk': '#6aa6ff', 'fkt': '#6aa6ff'},
                 'node': {'table': ['#2f6aa3', '#9cc3ea', '#ffffff'], 'row': ['#1f3354', '#5b9bf8', '#dbe8fb'],
                          'group': ['#3d3420', '#b58d2a', '#f0e0bb']}}}
    DEFAULT_KIND = 'row'
    SHAPES = {'table': ['box', 16], 'row': ['box', 13], 'group': ['box', 13]}
    EDGE_STYLES = {'fk': {'width': 1.5, 'font': {'size': 11, 'align': 'middle'}},
                   'fkt': {'width': 1.5, 'dashes': True, 'font': {'size': 11, 'align': 'middle'}}}
    EDGE_TEXT = {'fk': 'verweist auf', 'fkt': 'verweist auf'}
    EDGE_KINDS = {'table': 'fkt', '*': 'fk'}
    EDGE_LABELS = True
    REF_ANCESTORS = True  # referenzierende Datensaetze zeigen auf den aufgeklappten Datensatz
    LEGEND_INTRO = "Klick: auf-/zuklappen und Werte anzeigen · Rechtsklick: Menü"
    LEGEND = (('fk', '→ Fremdschlüssel (Spalte) zum Datensatz'), ('fkt', '- - Fremdschlüssel zwischen Tabellen'))
    ROOTS_LABEL = "Startknoten zurückholen"
    JSON_IDS = True  # Knoten-IDs siehe node_id

    def __init__(self, connection=None, type='dbgraph', args: u.Args = None, browser: str = 'dbbrowser',
                 page_size: int = 50):
        super().__init__(type)
        self.browser_type = browser
        self.page_size = page_size
        self._browser = None
        if connection is not None:
            self._browser = self.addChild(DbBrowser(connection, type=type + '_db', graph=''))

    # --- Datenbank -----------------------------------------------------------------------------------

    def browser(self) -> DbBrowser:
        """ DbBrowser fuer den DB-Zugriff: eigener, der aus dem Dispatcher oder einer fuer ':nweb:' """
        if self._browser is None:
            d = self.getParentClass(r.LazyDispatcher)
            runner = d.get_runner(self.browser_type) if d is not None and self.browser_type else None
            if isinstance(runner, DbBrowser):
                self._browser = runner
            else:
                self._browser = self.addChild(DbBrowser(':nweb:', type=self.type + '_db', graph=''))
        return self._browser

    def structure(self, table: str, cache: dict) -> dict:
        """ dict(columns, keys) einer Tabelle, je Anfrage gecacht """
        if table not in cache:
            db = self.browser()
            columns = db.get_structure(table)
            cache[table] = dict(columns=columns, keys=db.key_columns(table, columns))
        return cache[table]

    def foreign_keys(self, cache: dict) -> list:
        """ Fremdschluessel aller Tabellen (DbBrowser.foreign_keys), je Anfrage gecacht """
        if ('fks',) not in cache:
            cache[('fks',)] = self.browser().foreign_keys()
        return cache[('fks',)]

    def rows_where(self, table: str, where: dict, limit: int, cache: dict) -> list:
        """ Datensaetze als dicts (mit __rowid__, wenn ueber rowid adressiert wird) """
        db = self.browser()
        info = self.structure(table, cache)
        db.check_columns(table, list(where.keys()), allow_rowid=True)
        q = db.dialect.quote
        select = ', '.join(q(c['name']) for c in info['columns']) or '*'
        if info['keys'] == [ROWID]:
            select = f'rowid AS {ROWID}, ' + select
        sql = f"SELECT {select} FROM {q(table)}"
        params = []
        if where:
            clause, params = db.where_clause(where)
            sql += ' WHERE ' + clause
        cols, rows, _ = db.query(sql + f" LIMIT {int(limit)}", params)
        return [dict(zip(cols, row)) for row in rows]

    def count_where(self, table: str, column: str, value) -> int:
        db = self.browser()
        db.check_columns(table, [column])
        clause, params = db.where_clause({column: value})
        _, rows, _ = db.query(f"SELECT COUNT(*) FROM {db.dialect.quote(table)} WHERE {clause}", params)
        return int(rows[0][0])

    # --- Knoten --------------------------------------------------------------------------------------

    @staticmethod
    def with_refs(node: dict, refs: list) -> dict:
        """ refs [(Ziel-ID, Name)] als refs/ref_names, im Browser gezeichnet, sobald beide Knoten sichtbar sind """
        node['refs'] = [[target] for target, _ in refs]
        node['ref_names'] = [name for _, name in refs]
        return node

    def table_node(self, table: str, cache: dict) -> dict:
        """ Tabelle, refs: Fremdschluessel auf andere Tabellen (FK -> PK) """
        db = self.browser()
        refs = [(node_id('t', fk['ref_table']), f"{fk['column']} → {fk['ref_column']}")
                for fk in self.foreign_keys(cache) if fk['table'] == table]
        title = f"{db.object_type(table)} {table}: {db.count_rows(table)} Datensaetze"
        return self.with_refs(self.node(node_id('t', table), table, 'table', title=title), refs)

    def row_refs(self, table: str, row: dict, cache: dict) -> list:
        """ [(Ziel-ID, Spalte)] der referenzierten Datensaetze, wenn die Ziel-Spalte deren Schluessel ist """
        res = []
        for fk in self.foreign_keys(cache):
            value = row.get(fk['column'])
            if fk['table'] == table and value is not None \
                    and self.structure(fk['ref_table'], cache)['keys'] == [fk['ref_column']]:
                res.append((node_id('r', fk['ref_table'], {fk['ref_column']: value}), fk['column']))
        return res

    @staticmethod
    def row_label(table: str, row: dict, keys: list) -> str:
        key = ', '.join(short(row.get(k), 12) for k in keys if k != ROWID) or f"rowid {row.get(ROWID)}"
        text = next((row[c] for c in row if str(c).lower() in LABEL_COLUMNS and row[c] is not None), None)
        if text is None:
            text = next((v for c, v in row.items() if c not in keys and c != ROWID and isinstance(v, str) and v), None)
        return f"{table} #{key}" + ('\n' + short(text) if text is not None else '')

    def row_node(self, table: str, row: dict, cache: dict) -> dict:
        db = self.browser()
        keys = self.structure(table, cache)['keys']
        values = {c: db.cell(v) for c, v in row.items() if c != ROWID}
        title = '\n'.join(f"{c}: {short(v, 60)}" for c, v in values.items())
        node = self.node(node_id('r', table, db.row_key(keys, row)), self.row_label(table, row, keys), 'row',
                         title=title, table=table, values=values)
        return self.with_refs(node, self.row_refs(table, row, cache))

    def group_node(self, table: str, column: str, value, count: int) -> dict:
        return self.node(node_id('g', table, column, value), f"{table}.{column} ({count})", 'group',
                         title=f"{count} Datensaetze in {table} mit {column} = {short(value, 60)}")

    @staticmethod
    def edge(node: dict, label: str = '', reverse: bool = False) -> dict:
        """ Kante zum Elternknoten; reverse: vom Kind zum Elternknoten (Kind referenziert den Elternknoten) """
        node['edge'] = {'label': label, 'reverse': reverse}
        return node

    # --- Aufklappen ----------------------------------------------------------------------------------

    def expand_handlers(self) -> dict:
        """ Kinder eines Knotens, je Kind mit 'edge' (Beschriftung und Richtung der Kante zum Elternknoten) """
        return {'t': self.expand_table, 'r': self.expand_row, 'g': self.expand_group}

    def expand_table(self, table: str) -> list:
        cache = {}
        self.browser().check_table(table)
        return [self.edge(self.row_node(table, row, cache)) for row in self.rows_where(table, {}, self.page_size, cache)]

    def expand_group(self, table: str, column: str, value) -> list:
        cache = {}
        return [self.edge(self.row_node(table, row, cache), column, reverse=True)
                for row in self.rows_where(table, {column: value}, self.page_size, cache)]

    def expand_row(self, table: str, key: dict) -> list:
        cache = {}
        db = self.browser()
        db.check_table(table)
        rows = self.rows_where(table, key, 2, cache)
        if len(rows) != 1:
            raise ValueError(f"{len(rows)} Datensaetze fuer {table} {json.dumps(key)}")
        record, fks = rows[0], self.foreign_keys(cache)
        return self.referenced(table, record, fks, cache) + self.referencing(table, record, fks, cache)

    def referenced(self, table: str, record: dict, fks: list, cache: dict) -> list:
        """ Datensaetze, auf die die Fremdschluessel des Datensatzes zeigen """
        res = []
        for fk in fks:
            value = record.get(fk['column'])
            if fk['table'] != table or value is None:
                continue
            for row in self.rows_where(fk['ref_table'], {fk['ref_column']: value}, MAX_DIRECT, cache):
                res.append(self.edge(self.row_node(fk['ref_table'], row, cache), fk['column']))
        return res

    def referencing(self, table: str, record: dict, fks: list, cache: dict) -> list:
        """ Datensaetze anderer Tabellen, deren Fremdschluessel auf den Datensatz zeigen (ab MAX_DIRECT als Gruppe) """
        res = []
        for fk in fks:
            value = record.get(fk['ref_column'])
            if fk['ref_table'] != table or value is None:
                continue
            count = self.count_where(fk['table'], fk['column'], value)
            if count > MAX_DIRECT:
                res.append(self.edge(self.group_node(fk['table'], fk['column'], value, count), fk['column'], True))
                continue
            for row in self.rows_where(fk['table'], {fk['column']: value}, MAX_DIRECT, cache):
                res.append(self.edge(self.row_node(fk['table'], row, cache), fk['column'], reverse=True))
        return res

    def start_nodes(self, table: str = '', key: str = '') -> list:
        """ Startknoten: ein Datensatz (table + key), eine Tabelle oder alle Tabellen """
        db = self.browser()
        if table and key:
            cache = {}
            rows = self.rows_where(db.check_table(table), u.load_to_dict(key), 2, cache)
            if len(rows) != 1:
                raise ValueError(f"{len(rows)} Datensaetze fuer {table} {key}")
            return [self.row_node(table, rows[0], cache)]
        if table:
            return [self.table_node(db.check_table(table), {})]
        cache = {}
        return [self.table_node(o['name'], cache) for o in db.list_objects() if o['type'] == 'table']

    def start(self, params: dict):
        table, key = params.get('table', ''), params.get('key', '')
        return self.TITLE + (': ' + table if table else ''), self.start_nodes(table, key)

    # --- extended_row --------------------------------------------------------------------------------

    def row_link(self, table: str, row) -> str:
        """
          Link auf den Graph eines Datensatzes; row: dict, sqlite3.Row oder Row aus nweb mit extended_row (row.db)
          Ist row.db gesetzt, muss es die DB dieses Graphen sein.
        """
        db = self.browser()
        row_db = getattr(row, 'db', None)
        if row_db is not None and dbapi_connection(row_db) is not db.conn:
            raise ValueError("Datensatz stammt aus einer anderen Datenbank")
        info = self.structure(db.check_table(table), {})
        data = self.row_dict(row, [c['name'] for c in info['columns']])
        keys = info['keys']
        if keys == [ROWID] and ROWID not in data:
            keys = [c['name'] for c in info['columns']]
        return self.dispatcher_link(self.page_graph, table=table, key=json.dumps(db.row_key(keys, data), default=str))

    @staticmethod
    def row_dict(row, columns: list) -> dict:
        """ dict aus dict/sqlite3.Row, Tupel nur in Spaltenreihenfolge der Tabelle (SELECT *) """
        if isinstance(row, dict):
            return dict(row)
        if hasattr(row, 'keys'):
            return dict(zip(row.keys(), row))
        if len(row) != len(columns):
            raise ValueError(f"Tupel mit {len(row)} Werten passt nicht zu {len(columns)} Spalten")
        return dict(zip(columns, row))

    # --- Ops -----------------------------------------------------------------------------------------

    @op("Kinder eines Graph-Knotens (Datensaetze ueber Fremdschluessel)",
        result={'success': 'bool', 'message': 'str', 'nodes': 'list'})
    def expand_node(self, node: str = ''):
        try:
            return self.success(nodes=self.expand(node))
        except Exception as e:
            return self.fail(f'{type(e).__name__}: {e}')

    # --- Seiten --------------------------------------------------------------------------------------

    def nav(self, p: b.Page, active=None):
        """ obere Navigation, active = Titel der aktuellen Seite """
        p.nav(("Tabellen", self.link(self.part_index), "Tabellen, aus denen der Graph gestartet werden kann"),
              ("Graph", self.dispatcher_link(self.page_graph), "Graph mit allen Tabellen oeffnen"),
              active=active)

    def part_index(self, p: b.Page, params={}):
        self.nav(p, "Tabellen")
        try:
            objects = [o for o in self.browser().list_objects() if o['type'] in ('table', 'view')]
        except Exception as e:
            p.div("Error: " + w.escape(str(e)), _class='error')
            return
        link = lambda o: w.a(w.escape(o['name']), self.dispatcher_link(self.page_graph, table=o['name']),
                             hint="Graph mit dieser Tabelle starten")
        p.grid(objects, [w.Grid.col('name', title="Name", value=link, html=True), w.Grid.col('type', title="Typ")],
               empty="Keine Tabellen")

    def toolbar_links(self) -> str:
        return w.a("Tabellen", self.dispatcher_link('index'), hint="Zurueck zur Tabellenliste")
