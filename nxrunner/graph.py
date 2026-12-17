"""
  BaseGraph: Basis fuer aufklappbare Graphen im Browser (ProjectGraph, DbGraph)

  Seite graph (?type=<t>&<t>=graph) zeigt den Graph ueber das ganze Fenster (vis-network), das Verhalten steckt
  in resources/graph.js (gemeinsam fuer alle Graphen), Aussehen und Menue kommen aus der Konfiguration der Klasse.

  Unterklassen implementieren:
    start(params)      -> (Titel, Startknoten)
    expand_handlers()  -> {Knotenart: handler(*teile_der_id)}, Knoten-ID 'art|teil|teil' bzw. mit JSON_IDS = True
                          eine JSON-Liste ["art", teil, ...] (json_id), wenn Teile '|' enthalten koennen
    data_modes()       -> optional {name: handler(node_id) -> dict} fuer ?<name>=1 der Seite graph_data

  Knoten (dict, siehe node()):
    id, label, kind, expandable, title
    keys       Schluessel, unter denen der Knoten von refs gefunden wird (Standard: [id])
    refs       Verbindungen, je Eintrag eine Liste alternativer Schluessel (der tiefste sichtbare Knoten gewinnt),
               ref_names die Namen dazu; links/link_names analog (Kantenart link)
    edge       {label, reverse} Kante zum Elternknoten (reverse: vom Kind zum Elternknoten)
    text, lang Inhalt eines Knotens der Art source (Quellcode, Markdown)
    values     Werte fuer die Detailansicht (z.B. ein Datensatz), table als Ueberschrift
    color_key  Knoten mit gleichem color_key bekommen dieselbe Farbe (Farbton aus dem Hash, passend zum Theme)
"""
import json

from nwebclient import runner as r
from nwebclient import base
from nwebclient import web as w

VIS_NETWORK = 'https://unpkg.com/vis-network@9.1.9/standalone/umd/vis-network.min.js'
HIGHLIGHT_JS = 'https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js'
MARKED_JS = 'https://cdnjs.cloudflare.com/ajax/libs/marked/12.0.2/marked.min.js'


def resource(name: str) -> str:
    """ Datei aus nxrunner/resources (graph.js, graph.css) """
    from importlib import resources
    return resources.files('nxrunner').joinpath('resources').joinpath(name).read_text(encoding='utf-8')


class BaseGraph(r.BaseJobExecutor):
    """
      Aufklappbarer Graph: Seite graph, Kinder eines Knotens per graph_data (JSON), Verhalten in graph.js
    """

    TITLE = 'Graph'
    SCRIPTS = (VIS_NETWORK,)
    # je Knotenart [Hintergrund, Rahmen, Schrift], tree: Kanten zu den Kindern, edge: Farben der Kantenarten
    THEMES = {'light': {'tree': '#bbbbbb', 'src_bg': '#ffffff', 'src_border': '#c8ccd2', 'edge': {}, 'node': {}},
              'dark': {'tree': '#555b66', 'src_bg': '#1d2027', 'src_border': '#3d434e', 'edge': {}, 'node': {}}}
    DEFAULT_KIND = ''          # Aussehen fuer unbekannte Knotenarten
    SHAPES = {}                # Knotenart -> [vis-Form, Schriftgroesse]
    EDGE_STYLES = {}           # Kantenart -> vis-Optionen (dashes, width, smooth, ...)
    EDGE_TEXT = {}             # Kantenart -> Text im Tooltip, z.B. 'ruft auf'
    EDGE_KINDS = {'*': 'ref'}  # Knotenart -> Kantenart seiner refs, '*' fuer alle uebrigen
    EDGE_LABELS = False        # Namen der refs an die Kante schreiben
    REF_ANCESTORS = False      # refs duerfen auf Vorfahren/Nachkommen zeigen
    LEGEND_INTRO = "Klick: auf-/zuklappen · Rechtsklick: Menü"
    LEGEND = ()                # [(Kantenart, Text)], Text in der Farbe der Kantenart
    ROOTS_LABEL = "Startknoten zurückholen"
    JSON_IDS = False           # Knoten-IDs als JSON-Liste (json_id) statt 'art|teil|teil'
    # Menue-Aktionen, die den Server fragen: mode direct/trace (Pfade einblenden) oder ext (Verbindungen umschalten)
    ACTIONS = ()

    # --- von Unterklassen zu implementieren ----------------------------------------------------------

    def start(self, params: dict):
        """ :return: (Titel, Startknoten) """
        return self.TITLE, []

    def expand_handlers(self) -> dict:
        return {}

    def data_modes(self) -> dict:
        return {}

    # --- Knoten --------------------------------------------------------------------------------------

    @staticmethod
    def node(id: str, label: str, kind: str, expandable: bool = True, title: str = '', **extra) -> dict:
        return {'id': id, 'label': label, 'kind': kind, 'expandable': expandable, 'title': title or label, **extra}

    @staticmethod
    def json_id(kind: str, *parts) -> str:
        """ Knoten-ID als JSON-Liste, z.B. ["r", "person", {"id": 1}] (fuer JSON_IDS = True) """
        return json.dumps([kind] + list(parts), sort_keys=True, default=str)

    def parse_id(self, node_id: str):
        """ :return: (Art, [Teile]) einer Knoten-ID 'art|teil|teil' bzw. ["art", teil, ...] """
        if self.JSON_IDS:
            kind, *parts = json.loads(node_id)
            return kind, parts
        kind, _, rest = str(node_id).partition('|')
        return kind, rest.split('|') if rest else []

    def expand(self, node_id: str) -> list:
        kind, parts = self.parse_id(node_id)
        handler = self.expand_handlers().get(kind)
        if handler is None:
            raise ValueError(f"Knoten kann nicht aufgeklappt werden: {node_id}")
        return handler(*parts)

    # --- Seiten --------------------------------------------------------------------------------------

    def graph_config(self) -> dict:
        """ Konfiguration fuer graph.js """
        return {'themes': self.THEMES, 'default_kind': self.DEFAULT_KIND, 'shapes': self.SHAPES,
                'edges': self.EDGE_STYLES, 'edge_text': self.EDGE_TEXT, 'edge_kinds': self.EDGE_KINDS,
                'edge_labels': self.EDGE_LABELS, 'ref_ancestors': self.REF_ANCESTORS,
                'legend_intro': self.LEGEND_INTRO, 'legend': [list(x) for x in self.LEGEND],
                'roots_label': self.ROOTS_LABEL, 'actions': list(self.ACTIONS)}

    def page_graph(self, params={}):
        try:
            title, nodes = self.start(params)
        except ValueError as e:
            return self.page_graph_error(str(e))
        p = base.Page(owner=self)
        p(w.tag('style', resource('graph.css')))  # nicht p.style: beginnt mit /* und gilt dort als URL
        for js in self.SCRIPTS:
            p.script(js)
        p(self.toolbar(title))
        p('<div id="graph-wrap"><div id="graph"></div><div id="graph-overlays"></div><div id="graph-detail"></div></div>')
        data = {'nodes': nodes, 'data_url': self.dispatcher_link('graph_data'), 'config': self.graph_config()}
        p(w.tag('script', 'var GRAPH = ' + json.dumps(data, default=str).replace('</', '<\\/') + ';'))
        p(w.tag('script', resource('graph.js')))
        return p.nxui()

    def page_graph_error(self, message: str):
        p = base.Page(owner=self)
        p.h1(self.TITLE)
        p(w.alert_error(message, escape=True))
        p.div(w.a("Zurück", self.dispatcher_link('index'), hint="Zurück zur Übersicht"))
        return p.nxui()

    def toolbar_links(self) -> str:
        """ Links in der Toolbar vor den Buttons """
        return w.a("Übersicht", self.dispatcher_link('index'), hint="Zurück zur Übersicht")

    def toolbar(self, title: str) -> str:
        head = f'<b>{w.s(title)}</b> ' + self.toolbar_links() + ' '
        buttons = (self.tool_btn("Freeze", 'graphFreeze();', "Bewegung des Graphen anhalten", id='graph-freeze') +
                   self.tool_btn("Alles zu", 'graphCollapseAll();', "Alle aufgeklappten Knoten schliessen") +
                   self.tool_btn("Einpassen", 'graphFit();', "Graph an das Fenster anpassen"))
        return w.div(head + buttons + '<div class="graph-legend" id="graph-legend"></div>', id='graph-toolbar')

    @staticmethod
    def tool_btn(label: str, js: str, hint: str, **kw) -> str:
        """ Button ohne das 'Processing...' von w.button_js, die Aktionen im Graph wirken sofort """
        return w.tag('button', label, type='button', title=w.s(hint), onclick=w.s(js), **kw) + ' '

    def page_graph_data(self, params={}):
        """
          Kinder eines Knotens als JSON: {"success": true, "nodes": [...]},
          mit <modus>=1 (siehe data_modes) das Ergebnis des Modus, z.B. {"success": true, "refs": [...], ...}
        """
        node = params.get('node', '')
        try:
            for name, handler in self.data_modes().items():
                if params.get(name, '') not in ('', '0'):
                    return json.dumps({'success': True, **handler(node)}, default=str)
            return json.dumps({'success': True, 'nodes': self.expand(node)}, default=str)
        except Exception as e:
            return json.dumps({'success': False, 'message': f'{type(e).__name__}: {e}', 'nodes': [], 'refs': []})
