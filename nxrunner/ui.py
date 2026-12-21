
import html
import json
import os
import re
import subprocess
import sys
import time
from importlib import resources

from nwebclient import runner as r
from nwebclient import base
from nwebclient import web
from nwebclient import util as u

from nxrunner import registry
from nxrunner.mcp import McpSystem


def load_resource(name):
    return resources.files('nxrunner').joinpath('resources').joinpath(name).read_text(encoding='utf-8')



def mask_spec(spec) -> str:
    """ Runner-Spec ohne Argumente: modul:Klasse(...) statt modul:Klasse(key='...'), damit keine Zugangsdaten
    in der Oberflaeche stehen """
    text = str(spec)
    head, sep, _ = text.partition('(')
    return head.strip() + '(...)' if sep else text

class NxRunner(McpSystem, r.AutoDispatcher):
    """
      Dispatcher von nxrunner mit der neuen Oberflaeche /pysys/ui (Runner-Seiten und Registry).
      Mit --mcp oder mcp_enable: true zusaetzlich MCP-Server unter /mcp, Verwaltung unter /sys/mcp (nxrunner.mcp).
      op=registry [refresh]          installierte Runner (Entry-Points nweb_runner) mit Status
      op=registry_load name [runner_type] [arg_<param>=...]   Runner aus der Registry laden
      op=registry_install name [runner_type] [directory] [overwrite] [preview] [arg_<param>=...]
                                     Config <directory>/<runner_type>.yml schreiben und Runner laden
      op=registry_pip name           fehlende MODULES per pip installieren
      op=registry_docker name [runner_type] [packages] [mounts] [ports] [arg_<param>=...]
                                     Runner in einem Docker-Container laden (DockerProxy)
    """

    # so lange wird das (statisch gelesene) Verzeichnis der installierten Runner zwischengespeichert
    REGISTRY_CACHE_S = 300

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.type = 'nxrunner'
        self.registry_cache = None  # (Zeitpunkt, Eintraege)

    # --- Favoriten: in der nweb-Persistence (system__setting), sonst im LocalStorage des Browsers ---

    FAVORITES_SETTING = 'nxrunner.ui.favorites'

    def favorites_store(self):
        """ lokale nweb-Persistence (Arg DB) mit setting/set_setting oder None """
        nw = getattr(self.getRoot(), 'nweb', None) or getattr(self, 'nweb', None)
        return nw if nw is not None and hasattr(nw, 'set_setting') and hasattr(nw, 'setting') else None

    def favorites_list(self, nw) -> list:
        try:
            value = json.loads(nw.setting(self.FAVORITES_SETTING, '[]') or '[]')
        except ValueError:
            return []
        return [str(v) for v in value] if isinstance(value, list) else []

    def execute_favorites(self, data):
        """ favorisierte Runner der UI (persistent=False: keine nweb-Persistence, Browser nutzt LocalStorage) """
        nw = self.favorites_store()
        if nw is None:
            return self.success('Keine nweb-Persistence', value=[], persistent=False)
        return self.success('ok', value=self.favorites_list(nw), persistent=True)

    def execute_favorite_set(self, data):
        """ Runner als Favorit markieren (favorite=1) oder entfernen (favorite=0) """
        nw = self.favorites_store()
        if nw is None:
            return self.fail('Keine nweb-Persistence (Arg DB setzen)', persistent=False)
        name = str(data.get('name', '')).strip()
        favorite = str(data.get('favorite', '1')).strip().lower() in ('1', 'true', 'yes', 'on')
        if not name:
            return self.fail('name fehlt')
        values = [v for v in self.favorites_list(nw) if v != name]
        if favorite:
            values.append(name)
        nw.set_setting(self.FAVORITES_SETTING, json.dumps(values))
        return self.success(name + (' favorisiert' if favorite else ' entfernt'), value=values, persistent=True)

    def ui_favorites(self):
        """ Favoriten fuer DATA.favorites, None = Browser speichert im LocalStorage """
        nw = self.favorites_store()
        try:
            return None if nw is None else self.favorites_list(nw)
        except Exception as e:
            self.error('Favoriten: ' + str(e))
            return None

    def execute_runners(self, data):
        """ geladene und konfigurierte Runner als [{name, cls, loaded}] (z.B. fuer nxrunner tui) """
        loaded = self.instances
        runners = [{'name': name, 'cls': type(runner).__name__, 'loaded': True} for name, runner in loaded.items()]
        runners += [{'name': name, 'cls': mask_spec(cls), 'loaded': False}
                    for name, cls in self.classes.items() if name not in loaded]
        return self.success('ok', runners=sorted(runners, key=lambda x: x['name']))

    def terminal_runner(self, data):
        """ Runner zu data['runner'] fuer die TerminalPage-Ops oder None """
        name = str(data.get('runner', '')).strip()
        return self.get_runner(name) if name and name in self.entries else None

    def execute_parts(self, data):
        """ op=parts runner=<type>: Namen der part_*-Seiten eines Runners (fuer nxrunner tui) """
        from nxrunner.terminal_page import part_names
        runner = self.terminal_runner(data)
        if runner is None:
            return self.fail('Unbekannter Runner: ' + str(data.get('runner')))
        return self.success('ok', parts=part_names(runner))

    def execute_terminal_page(self, data):
        """ op=terminal_page runner=<type> page=<name> [...]: part_<name> als Terminal-Text (TerminalPage) """
        from nxrunner.terminal_page import render_part
        runner = self.terminal_runner(data)
        if runner is None:
            return self.fail('Unbekannter Runner: ' + str(data.get('runner')))
        name = str(data.get('page', 'index'))
        params = {k: v for k, v in data.items() if k not in ('op', 'runner', 'page')}
        params.update({self.key: data['runner'], data['runner']: name})
        try:
            return render_part(runner, name, params)
        except Exception as e:
            return self.fail(f'Fehler in part_{name}: {e}')

    def ui_data(self):
        instances = [{'name': name, 'cls': type(runner).__name__} for name, runner in self.instances.items()]
        classes = [{'name': name, 'cls': mask_spec(cls)} for name, cls in self.classes.items() if name not in self.instances]
        return {
            'key': self.key,
            'instances': instances,
            'classes': classes,
            'favorites': self.ui_favorites(),
            'links': [
                {'title': "Registry", 'url': '/pysys/ui?view=registry'},
                {'title': "V1", 'url': '/pysys/runner'},
                *self.ui_jumplinks(),
                *self.ui_mcp_links()
            ]
        }

    A_RE = re.compile(r'<a\s[^>]*href=["\']([^"\']*)["\'][^>]*>(.*?)</a>', re.S | re.I)

    def ui_jumplinks(self) -> list:
        """ query_jumplinks (HTML aus web.a) als {title, url}; relative Links (?type=...) gehen an den Dispatcher """
        res = []
        for link in self.query_jumplinks():
            m = self.A_RE.search(str(link))
            if m is None:
                continue
            url = html.unescape(m.group(1))
            if url.startswith('?'):
                url = '/pysys/dispatcher' + url
            res.append({'title': html.unescape(re.sub(r'<[^>]+>', '', m.group(2))).strip(), 'url': url})
        return res

    def ui_mcp_links(self) -> list:
        """ MCP-Verwaltung, nur wenn MCP aktiv ist (Freigaben sind von /sys/mcp aus verlinkt) """
        if not self.mcp_enabled():
            return []
        return [{'title': "MCP", 'url': '/sys/mcp'}]

    def query_jumplinks(self):
        return [
            web.a("UI (v2)", '/pysys/ui'),
            *super().query_jumplinks()
        ]

    def ui_runner_page(self, params):
        """
          ?type=promptdb&promptdb=stats -> execute({type: promptdb, page: stats, ...})
        """
        t = params[self.key]
        try:
            result = self.execute({self.key: t, 'page': params.get(t, 'index'), **params})
        except Exception as e:
            result = self.fail(str(e))
        if isinstance(result, dict) and result.get('success') is not False and 'content' in result:
            return {'name': t, 'content': str(result['content']), 'links': result.get('intern_links')}
        message = result.get('message', '') if isinstance(result, dict) else str(result)
        return {'name': t, 'error': str(message) or json.dumps(result, default=str)}

    # --- Registry ---------------------------------------------------------------------------

    def registry_entries(self, refresh=False):
        """ installierte Runner (Entry-Points nweb_runner) mit Status im Dispatcher """
        if refresh or self.registry_cache is None or time.time() - self.registry_cache[0] > self.REGISTRY_CACHE_S:
            self.registry_cache = (time.time(), registry.entries())
        loaded, configured = self.instances, self.classes
        return [{**e, 'state': 'geladen' if e['name'] in loaded else ('konfiguriert' if e['name'] in configured else ''),
                 'docker_packages': self.docker_packages(e)}
                for e in self.registry_cache[1]]

    @staticmethod
    def docker_packages(entry) -> list:
        """
          Vorschlag fuer pip install im Docker-Image: nwebclient, das Projekt des Runners (erster Teil des Moduls,
          Quelle aus registry.PROJECTS, sonst PyPI) und alle MODULES (im Container ist nichts vorinstalliert)
        """
        packages = [registry.pip_requirement('nwebclient')]
        project = registry.project(entry['value'])
        if project != 'nwebclient':
            packages.append(registry.pip_requirement(project))
        return packages + [m for m in entry['modules'] if m not in packages]

    def execute_registry_docker(self, data):
        """
          Runner in einem Docker-Container starten (DockerProxy) und unter type (Standard: Name des Entry-Points)
          laden. packages, mounts (Host:Container[:ro]) und ports (Host:Container) zeilenweise,
          Konstruktor-Parameter als arg_<name>.
        """
        from nxrunner.dockerproxy import DockerProxy
        name = str(data.get('name', '')).strip()
        ep = registry.entry(name)
        if ep is None:
            return self.fail('Runner nicht in der Registry: ' + name)
        key = str(data.get('runner_type') or name).strip()
        if key in self.entries:
            return self.fail(f'Es gibt bereits einen Runner {key}, anderen Namen (type) waehlen')
        ctor_args = {k[4:]: registry.parse_value(v) for k, v in data.items()
                     if k.startswith('arg_') and str(v).strip() != ''}
        try:
            proxy = DockerProxy(key, name, ep.value, data.get('packages') or self.docker_packages(self.registry_entry(name)),
                                mounts=data.get('mounts', ''), ports=data.get('ports', ''), ctor_args=ctor_args)
        except Exception as e:
            return self.fail(f'{type(e).__name__}: {e}')
        res = self.load_runner(key, proxy)
        if not res.get('success'):
            return res
        return self.success(f'{key}: Docker-Container wird gestartet (Image {proxy.image})', runner_type=key,
                            cls='DockerProxy')

    def registry_entry(self, name):
        for e in self.registry_entries():
            if e['name'] == name:
                return e
        raise ValueError('Runner nicht in der Registry: ' + str(name))

    def execute_registry(self, data):
        return self.success('ok', value=self.registry_entries(refresh='refresh' in data))

    def execute_registry_load(self, data):
        """
          Runner aus der Registry erzeugen und unter type (Standard: Name des Entry-Points) laden.
          Konstruktor-Parameter als arg_<name>, leere Felder werden nicht uebergeben (Standardwert).
        """
        name = str(data.get('name', '')).strip()
        ep = registry.entry(name)
        if ep is None:
            return self.fail('Runner nicht in der Registry: ' + name)
        key = str(data.get('runner_type') or name).strip()
        if key in self.entries:
            return self.fail(f'Es gibt bereits einen Runner {key}, anderen Namen (type) waehlen')
        ctor_args = {k[4:]: registry.parse_value(v) for k, v in data.items()
                     if k.startswith('arg_') and str(v).strip() != ''}
        try:
            runner = self.create_class(ep.value, ctor_args)
        except ModuleNotFoundError as e:
            return self.fail(f'Modul fehlt: {e.name} (ggf. per pip install installieren)')
        except Exception as e:
            return self.fail(f'{type(e).__name__}: {e}')
        res = self.load_runner(key, runner)
        if not res.get('success'):
            return res
        return self.success(f'{key} geladen', runner_type=key, cls=type(runner).__name__)

    TYPE_RE = re.compile(r'^[A-Za-z0-9_.\-]+$')

    def install_plan(self, data):
        """
          Konfiguration fuer die Installation eines Registry-Runners: {name, runner_type, spec, path, content}
          spec ist 'modul:Klasse' bzw. mit Parametern 'modul:Klasse(a=1, b='x')' (wie in runners einer Config)
        """
        name = str(data.get('name', '')).strip()
        ep = registry.entry(name)
        if ep is None:
            raise ValueError('Runner nicht in der Registry: ' + name)
        key = str(data.get('runner_type') or name).strip()
        if not self.TYPE_RE.match(key):
            raise ValueError('Name (type) darf nur Buchstaben, Ziffern, _ . - enthalten: ' + key)
        ctor_args = {k[4:]: registry.parse_value(v) for k, v in data.items()
                     if k.startswith('arg_') and str(v).strip() != ''}
        spec = ep.value.strip()
        if ctor_args:
            if '(' in spec:
                raise ValueError('Der Entry-Point enthaelt bereits Parameter: ' + spec)
            spec += '(' + ', '.join(f'{k}={v!r}' for k, v in ctor_args.items()) + ')'
        directory = str(data.get('directory') or u.Args.CONFIG_D).strip()
        # JSON-Strings sind gueltiges YAML (Spec kann Anfuehrungszeichen, : und # enthalten)
        content = f'# installiert ueber die Registry von nxrunner ({name})\nrunners:\n  {key}: {json.dumps(spec)}\n'
        return {'name': name, 'runner_type': key, 'spec': spec, 'path': os.path.join(directory, key + '.yml'),
                'content': content}

    def execute_registry_install(self, data):
        """
          Runner installieren: Config <directory>/<runner_type>.yml (Standard: Args.CONFIG_D) schreiben und den Runner
          sofort laden (ohne Neustart). preview=1: nur Pfad und Inhalt liefern, overwrite=1: bestehende Datei ersetzen.
        """
        try:
            plan = self.install_plan(data)
        except ValueError as e:
            return self.fail(str(e))
        exists = os.path.exists(plan['path'])
        if str(data.get('preview', '')) in ('1', 'true'):
            warning = web.alert_warn(f'{html.escape(plan["path"])} existiert bereits. Beim Installieren mit '
                                     f'&bdquo;&Uuml;berschreiben&ldquo; wird die Datei vollst&auml;ndig ersetzt, '
                                     f'weitere Eintr&auml;ge darin gehen verloren.') if exists else ''
            return self.success('Vorschau', exists=exists, loaded=plan['runner_type'] in self.entries,
                                warning=warning, **plan)
        if plan['runner_type'] in self.entries:
            return self.fail(f'Es gibt bereits einen Runner {plan["runner_type"]}, anderen Namen (type) waehlen', **plan)
        if exists and str(data.get('overwrite', '')) not in ('1', 'true'):
            return self.fail(f'{plan["path"]} existiert bereits (Ueberschreiben ankreuzen)', exists=True, **plan)
        # zuerst erzeugen: schlaegt das fehl (z.B. Modul fehlt), wird keine Config geschrieben
        try:
            runner = self.create_class(plan['spec'])
        except ModuleNotFoundError as e:
            return self.fail(f'Modul fehlt: {e.name}, nichts installiert', **plan)
        except Exception as e:
            return self.fail(f'{type(e).__name__}: {e}, nichts installiert', **plan)
        try:
            os.makedirs(os.path.dirname(plan['path']) or '.', exist_ok=True)
            with open(plan['path'], 'w', encoding='utf-8') as f:
                f.write(plan['content'])
        except OSError as e:
            return self.fail(f'Config nicht geschrieben: {e}', **plan)
        res = self.load_runner(plan['runner_type'], runner)
        if not res.get('success'):
            return self.fail(f'{plan["path"]} geschrieben, Laden fehlgeschlagen: {res.get("message")}', **plan)
        return self.success(f'{plan["path"]} geschrieben und {plan["runner_type"]} geladen', cls=type(runner).__name__,
                            **plan)

    def execute_registry_pip(self, data):
        """ fehlende MODULES eines Runners per pip installieren """
        entry = self.registry_entry(str(data.get('name', '')))
        if not entry['missing']:
            return self.success('Keine fehlenden Module')
        cmd = [sys.executable, '-m', 'pip', 'install', *entry['missing']]
        try:
            p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=900)
        except subprocess.TimeoutExpired:
            return self.fail('pip install: Zeitueberschreitung')
        output = p.stdout.decode('utf-8', errors='replace')
        self.registry_cache = None  # installierte Pakete neu einlesen
        if p.returncode != 0:
            return self.fail('pip install fehlgeschlagen', output=output[-5000:])
        return self.success('Installiert: ' + ', '.join(entry['missing']), output=output[-5000:])

    def page_ui(self, params={}):
        page = self.ui_runner_page(params) if self.key in params else None
        view = params.get('view') if page is None else None
        extra = {'view': view}
        if view == 'registry':
            extra['registry'] = self.registry_entries(refresh='refresh' in params)
        elif view == 'install':
            try:
                entry = self.registry_entry(str(params.get('name', '')))
            except ValueError as e:
                entry = {'error_page': str(e)}
            # Werte aus dem Formular der Registry (runner_type, arg_*) vorbelegen
            extra['install'] = {'entry': entry, 'config_d': u.Args.CONFIG_D,
                                'values': {k: v for k, v in params.items() if k == 'runner_type' or k.startswith('arg_')}}
        return self.ui_html(page, **extra)

    def ui_html(self, page=None, **extra) -> str:
        """ ui.html mit Daten (page: {name, content[, links]} oder {name, error}) """
        data = json.dumps({**self.ui_data(), 'page': page, **extra}, default=str).replace('</', '<\\/')
        js = r.js_functions().replace('</', '<\\/')
        return load_resource('ui.html').replace('__JS__', js).replace('__DATA__', data)

    def render_ui_page(self, title: str, p: base.Page) -> str:
        """ eigene Seite (z.B. /sys/mcp aus nxrunner.mcp) in der Oberflaeche /pysys/ui anzeigen """
        return self.ui_html({'name': title, 'content': str(p), 'links': None})

    def part_index(self, p: base.Page, params={}):
        super().part_index(p, params)
        p.div(web.a("NxRunner UI", '/pysys/ui'))
        if self.mcp_enabled():
            p.div(web.a("MCP", '/sys/mcp'))

    def setupRestApp(self, app: "flask.Flask"):  # noqa: F821
        super().setupRestApp(app)
        try:
            app.add_url_rule('/pysys/ui', 'nxrunner_ui',
                             view_func=lambda: self.page_ui(self.create_request_params()),
                             methods=['GET', 'POST'])
        except Exception as e:
            self.error(str(e))
        self.setup_documentation(app)
        self.setup_mcp(app)

    def setup_documentation(self, app):
        """ nxdoc (/documentation/...) einhaengen, wenn installiert; Pakete schaltet PythonRepo frei """
        from nxrunner.projects import documentation
        try:
            if documentation.register(app):
                self.info("nxdoc unter /documentation/ eingehaengt")
        except Exception as e:
            self.error(f"nxdoc nicht eingehaengt: {e}")

