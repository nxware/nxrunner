"""
LogFoundation: nimmt Log-Eintraege entgegen, haelt die letzten logmax im Speicher und stellt sie dar.

    Config (runners):
        log: nxrunner.system:LogFoundation

    Eintrag: text, created (Unix-Zeit), category, importance (verbose|debug|info|warning|error|alert)

    Job:
        {"type": "log", "op": "log", "text": "...", "category": "app", "importance": "info"}
        {"type": "log", "op": "entries", "category": "ssh-raspi5", "importance": "warning", "limit": 100}
        {"type": "log", "op": "source_start", "id": 0}
        {"type": "log", "op": "source_stop", "id": 0}
        {"type": "log", "op": "source_add", "source_type": "cmd", "cmd": "journalctl -f"}   # nur zur Laufzeit
        {"type": "log", "op": "source_remove", "id": 3}
        {"type": "log", "op": "filter_add", "filter_category": "apache", "content_regex": "forbidden", "category": "apache_error"}

    Args (z.B. nweb.yml), Schluessel 'logsources', Liste von Quellen:
        logsources:
          - type: ssh
            host: mysshhost                       # -> category ssh-mysshhost
            file: /var/log/apache2/error.log      # tail -F
            sudo: true                            # optional, default false (sudo -n)
          - type: ssh
            host: mysshhost
            cmd: pm2 logs 2
          - type: mqtt
            host: 127.0.0.1                       # -> category mqtt-127.0.0.1
            port: 1883                            # optional
            topic: logs/#
          - type: cmd
            cmd: journalctl -f                    # -> category cmd-journalctl
          - type: event
            runner: mesh                          # -> category event-mesh
            event: on_message                     # optional, Liste moeglich; leer = alle definierten Events
            key: text                             # optional, nur dieser Wert als Text

    Ausfuehrliche Beschreibung: docs/LOGS.md (in der GUI unter "Konfiguration").

    Optional je Quelle: category (statt der automatischen), importance (fest statt aus dem Text erkannt),
    autostart: true (beim Laden starten). Sonst werden Quellen in der GUI gestartet und gestoppt.

    Args, Schluessel 'logfilter': Eintraege beim Hinzufuegen in eine andere Kategorie (und Stufe) kopieren
        logfilter:
          - name: filter1
            filter: { category: apache, level: error, content_regex: ".*forbidden.*" }   # alles optional
            category: apache_error                # Ziel-Kategorie
            level: error                          # optional, neue Stufe
    level im filter ist die Mindeststufe. Das Original bleibt, die Kopie kommt in die Ziel-Kategorie. Ein Filter sieht
    nie Eintraege seiner Ziel-Kategorie; eine Kopie laeuft nur durch die nachfolgenden Filter. Bei einem Treffer wird
    das Event on_{category} (Ziel-Kategorie) mit der Kopie ausgeloest.

    Events: on_info (importance info), on_error (importance error), on_alert (importance alert), Werte wie ein Eintrag.
"""
import collections
import html
import json
import os
import re
import shlex
import subprocess
import threading
import time

from nwebclient import runner as r
from nwebclient import base
from nwebclient import util as u
from nwebclient import web as w
from nwebclient.runner import op


IMPORTANCES = ['verbose', 'debug', 'info', 'warning', 'error', 'alert']

# Felder des Formulars fuer Laufzeit-Quellen: (Name, Titel, Platzhalter, Tooltip)
# (Name, Titel, Platzhalter, Tooltip, Typen; None = alle Typen)
SOURCE_FIELDS = [
    ('host', "Host", 'ssh-Host / Broker', "ssh: SSH-Host, mqtt: Broker", ('ssh', 'mqtt')),
    ('file', "Datei", '/var/log/syslog', "Datei, der mit tail -F gefolgt wird (statt Befehl)", ('ssh',)),
    ('cmd', "Befehl", 'journalctl -f', "Befehl, dessen Ausgabe geloggt wird", ('ssh', 'cmd')),
    ('topic', "Topic", 'logs/#', "MQTT-Topic", ('mqtt',)),
    ('port', "Port", '1883', "MQTT-Port", ('mqtt',)),
    ('runner', "Runner", 'mesh', "Runner, dessen Events geloggt werden", ('event',)),
    ('event', "Event", 'leer = alle', "Event-Namen, kommagetrennt", ('event',)),
    ('key', "Key", 'text', "Nur dieser Wert des Events als Text", ('event',)),
    ('category', "Kategorie", 'automatisch', "Feste Kategorie statt der automatischen", None),
    ('importance', "Stufe", 'leer = erkennen', "Feste Stufe statt aus dem Text erkannt", None),
]

# blendet im Formular "Logquelle hinzufuegen" die Felder aus, die nicht zum gewaehlten Typ gehoeren
SOURCE_FORM_JS = """
function logSrcFields() {
  const type = document.getElementById('src_type').value;
  document.querySelectorAll('.log_src_field').forEach(el => {
    const types = el.dataset.types;
    el.style.display = (!types || types.split(' ').includes(type)) ? '' : 'none';
  });
}
document.addEventListener('DOMContentLoaded', function() {
  document.getElementById('src_type').addEventListener('change', logSrcFields);
  logSrcFields();
});
"""


def source_fields_for(kind) -> list:
    """ Namen der Formularfelder, die zum Quellen-Typ kind gehoeren """
    return [f[0] for f in SOURCE_FIELDS if f[4] is None or kind in f[4]]

# Erkennung der importance aus dem Text, erste passende Regel gewinnt
IMPORTANCE_PATTERNS = [
    ('alert', re.compile(r'\b(alert|emerg(ency)?|crit(ical)?|fatal|panic)\b', re.I)),
    ('error', re.compile(r'\b(error|err|exception|traceback|failed|failure)\b', re.I)),
    ('warning', re.compile(r'\b(warn(ing)?)\b', re.I)),
    ('debug', re.compile(r'\b(debug)\b', re.I)),
    ('verbose', re.compile(r'\b(verbose|trace)\b', re.I)),
]


def esc(value):
    return html.escape('' if value is None else str(value), quote=True)


def as_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ('1', 'true', 'yes', 'on', 'ja')



def normalize_importance(value, default='info'):
    value = str(value or '').strip().lower()
    aliases = {'warn': 'warning', 'err': 'error', 'critical': 'alert', 'crit': 'alert', 'fatal': 'alert',
               'trace': 'verbose'}
    value = aliases.get(value, value)
    return value if value in IMPORTANCES else default


def guess_importance(text, default='info'):
    for importance, pattern in IMPORTANCE_PATTERNS:
        if pattern.search(text):
            return importance
    return default


LIVE_JS = """
function logLiveRow(e) {
  const tr = document.createElement('tr');
  const cells = [new Date(e.created * 1000).toLocaleString(), e.importance, e.category, e.text];
  cells.forEach((v, i) => {
    const td = document.createElement('td');
    if (i === 3) { const c = document.createElement('code'); c.style.whiteSpace = 'pre-wrap'; c.textContent = v; td.appendChild(c); }
    else { td.textContent = v; }
    if (i === 1) { td.style.color = LOG_LIVE.colors[v] || ''; }
    tr.appendChild(td);
  });
  return tr;
}
function logLivePoll() {
  if (document.getElementById('log_live_pause').checked) return;
  const val = id => document.getElementById(id).value;
  fetch(base_url(), post({type: LOG_LIVE.type, op: 'entries', since: LOG_LIVE.since, limit: LOG_LIVE.max,
                          category: val('log_live_category'), importance: val('log_live_importance'), q: val('log_live_q')}))
    .then(r => r.json()).then(r => {
      if (!r.success) return;
      const body = document.getElementById('log_live_body');
      r.entries.slice().reverse().forEach(e => {
        body.insertBefore(logLiveRow(e), body.firstChild);
        LOG_LIVE.since = Math.max(LOG_LIVE.since, e.created);
      });
      while (body.rows.length > LOG_LIVE.max) body.deleteRow(-1);
    });
}
function logLiveClear() {
  document.getElementById('log_live_body').innerHTML = '';
}
document.addEventListener('DOMContentLoaded', function() {
  logLivePoll();
  setInterval(logLivePoll, LOG_LIVE.interval);
});
"""

ENTRY_PARAMS = {'text': 'Text', 'created': 'Unix-Zeit', 'category': 'Kategorie', 'importance': ' | '.join(IMPORTANCES)}

IMPORTANCE_COLORS = {'verbose': '#6c757d', 'debug': '#6c757d', 'info': '#007bff', 'warning': '#a70',
                     'error': '#dc3545', 'alert': '#ff6b6b'}


class LogSource:
    """ Quelle fuer Log-Eintraege (Eintrag aus dem Arg logsources), wird gestartet und gestoppt """

    def __init__(self, sid, conf: dict, sink):
        """ :param sink: fn(text, category, importance=None) """
        self.id = sid
        self.conf = dict(conf)
        self.kind = str(conf.get('type', conf.get('kind', ''))).strip().lower()
        self.sink = sink
        self.category = str(conf.get('category') or self.default_category())
        self.importance = normalize_importance(conf['importance'], None) if conf.get('importance') else None
        self.autostart = as_bool(conf.get('autostart', False))
        self.owner = None  # LogFoundation, wird in LogFoundation.sources gesetzt
        self.runtime = False  # True = zur Laufzeit hinzugefuegt (nicht in den Args gespeichert)
        self.running = False
        self.started = None
        self.error = ''
        self.lines = 0

    def default_category(self):
        return self.kind

    def description(self):
        return json.dumps({k: v for k, v in self.conf.items() if k not in ('type', 'kind')})

    def emit(self, text):
        text = text.rstrip('\r\n')
        if text.strip() == '':
            return
        self.lines += 1
        self.sink(text, self.category, self.importance)

    def start(self):
        if self.running:
            return
        self.error = ''
        self.running = True
        self.started = time.time()
        try:
            self.do_start()
        except Exception as e:
            self.running = False
            self.error = str(e)
            raise

    def stop(self):
        self.running = False
        self.do_stop()

    def do_start(self):
        raise NotImplementedError()

    def do_stop(self):
        pass

    def to_dict(self):
        return {'id': self.id, 'type': self.kind, 'category': self.category, 'running': self.running,
                'started': self.started, 'error': self.error, 'lines': self.lines, 'conf': self.conf,
                'runtime': self.runtime}


class ProcessLogSource(LogSource):
    """ Quelle, deren Zeilen aus der Ausgabe (stdout + stderr) eines Prozesses kommen """

    def __init__(self, sid, conf, sink):
        super().__init__(sid, conf, sink)
        self.process = None

    def command(self):
        """ :return: Argumentliste oder str (Shell) """
        raise NotImplementedError()

    def do_start(self):
        cmd = self.command()
        self.process = subprocess.Popen(cmd, shell=isinstance(cmd, str), stdin=subprocess.DEVNULL,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        universal_newlines=True, encoding='utf-8', errors='replace', bufsize=1)
        threading.Thread(target=self.read_loop, args=(self.process,), daemon=True,
                         name=f'log-{self.category}').start()

    def read_loop(self, process):
        for line in process.stdout:
            self.emit(line)
        code = process.wait()
        if self.running and process is self.process:
            self.running = False
            self.error = f"Prozess beendet (Exit-Code {code})"
            self.sink(f"Logquelle {self.category} beendet (Exit-Code {code})", 'log', 'warning')

    def do_stop(self):
        process, self.process = self.process, None
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()


class CmdLogSource(ProcessLogSource):
    """ type: cmd, cmd: Befehl (lokal, Shell) """

    def default_category(self):
        cmd = str(self.conf.get('cmd', '')).split()
        name = re.split(r'[\\/]', cmd[0])[-1].rsplit('.', 1)[0] if cmd else 'cmd'
        return 'cmd-' + name

    def command(self):
        cmd = str(self.conf.get('cmd', '')).strip()
        if not cmd:
            raise ValueError("cmd fehlt")
        return cmd


class SshLogSource(ProcessLogSource):
    """ type: ssh, host, file [sudo] oder cmd """

    def default_category(self):
        return 'ssh-' + str(self.conf.get('host', ''))

    def remote_cmd(self):
        if self.conf.get('file'):
            cmd = 'tail -n 0 -F ' + shlex.quote(str(self.conf['file']))
        elif self.conf.get('cmd'):
            cmd = str(self.conf['cmd'])
        else:
            raise ValueError("file oder cmd fehlt")
        if as_bool(self.conf.get('sudo', False)):
            cmd = 'sudo -n ' + cmd
        return cmd

    def command(self):
        host = str(self.conf.get('host', '')).strip()
        if not host:
            raise ValueError("host fehlt")
        ssh = str(self.conf.get('ssh', 'ssh'))
        timeout = int(self.conf.get('connect_timeout', 5))
        return [ssh, '-o', 'BatchMode=yes', '-o', f'ConnectTimeout={timeout}', '-o', 'ServerAliveInterval=30',
                host, self.remote_cmd()]


class MqttLogSource(LogSource):
    """ type: mqtt, host, topic [port]; JSON-Nachrichten mit text/message, importance/level, category werden gelesen """

    def __init__(self, sid, conf, sink):
        super().__init__(sid, conf, sink)
        self.client = None

    def default_category(self):
        return 'mqtt-' + str(self.conf.get('host', '127.0.0.1'))

    def do_start(self):
        from nwebclient.runner.mqtt import Mqtt
        topic = str(self.conf.get('topic', '#'))
        client = Mqtt.create_client(f'nxrunner-log-{self.id}-{int(time.time())}')
        client.on_connect = lambda c, userdata, flags, rc: c.subscribe(topic) if rc == 0 else self.on_fail(rc)
        client.on_message = lambda c, userdata, msg: self.on_message(msg)
        client.connect_async(str(self.conf.get('host', '127.0.0.1')), int(self.conf.get('port', 1883)))
        client.loop_start()
        self.client = client

    def on_fail(self, rc):
        self.error = f"Verbindung fehlgeschlagen (rc {rc})"

    def on_message(self, msg):
        payload = msg.payload.decode('utf-8', errors='replace')
        try:
            data = json.loads(payload)
        except ValueError:
            data = None
        if isinstance(data, dict) and ('text' in data or 'message' in data):
            self.lines += 1
            importance = data.get('importance', data.get('level')) or self.importance
            self.sink(str(data.get('text', data.get('message'))), str(data.get('category') or self.category),
                      normalize_importance(importance, None) if importance else None)
        else:
            self.emit(f"{msg.topic}: {payload}")

    def do_stop(self):
        client, self.client = self.client, None
        if client is not None:
            client.loop_stop()
            client.disconnect()


class EventLogSource(LogSource):
    """ type: event, runner [event] [key]; Events eines anderen Runners werden zu Log-Eintraegen """

    def __init__(self, sid, conf, sink):
        super().__init__(sid, conf, sink)
        self.attached = set()

    def default_category(self):
        return 'event-' + str(self.conf.get('runner', ''))

    def resolve_runner(self):
        name = str(self.conf.get('runner', '')).strip()
        if not name:
            raise ValueError("runner fehlt")
        dispatcher = self.owner.getParentClass(r.LazyDispatcher) if self.owner is not None else None
        if dispatcher is None:
            raise ValueError("kein Dispatcher")
        runner = dispatcher.get_runner(name)
        if runner is None:
            raise ValueError(f"Runner {name} nicht gefunden")
        if runner is self.owner:
            raise ValueError("Events des Log-Runners selbst sind nicht moeglich (Endlosschleife)")
        return runner

    def event_names(self, runner) -> list:
        events = self.conf.get('event', self.conf.get('events'))
        if isinstance(events, str):
            events = [e.strip() for e in events.split(',') if e.strip()]
        if not events:
            events = [d['type'] for d in getattr(runner, 'event_defs', [])]
        if not events:
            raise ValueError(f"Runner {self.conf.get('runner')} definiert keine Events")
        return list(events)

    def do_start(self):
        runner = self.resolve_runner()
        for name in self.event_names(runner):
            if name not in self.attached:
                # Listener lassen sich nicht entfernen, gestoppt wird ueber self.running
                runner.add_event_listener(name, self.listener(name))
                self.attached.add(name)

    def listener(self, name):
        def on_event(data):
            if self.running:
                self.on_event(name, data)
        return on_event

    def on_event(self, name, data: dict):
        key = self.conf.get('key')
        if key:
            text = f"{name}: {data.get(key, '')}"
        else:
            values = {k: v for k, v in data.items() if k != 'type'}
            text = f"{name} {json.dumps(values, default=str, ensure_ascii=False)}"
        importance = self.importance or (normalize_importance(data['importance'], None) if data.get('importance')
                                         else None)
        self.lines += 1
        self.sink(text, self.category, importance)


class LogFilter:
    """ Eintrag aus dem Arg logfilter: passende Eintraege bekommen eine neue Kategorie und optional eine neue Stufe """

    def __init__(self, conf: dict, index=0):
        self.conf = dict(conf)
        match = conf.get('filter') or {}
        if not isinstance(match, dict):
            raise ValueError("filter muss ein Objekt sein")
        self.name = str(conf.get('name') or f'filter{index + 1}')
        self.match_category = str(match.get('category') or '')
        level = match.get('level', match.get('importance'))
        self.match_level = normalize_importance(level, None) if level else None
        regex = match.get('content_regex')
        self.regex = re.compile(str(regex)) if regex else None
        self.category = str(conf.get('category') or '').strip()
        if not self.category:
            raise ValueError("category (Ziel) fehlt")
        level = conf.get('level', conf.get('importance'))
        self.level = normalize_importance(level, None) if level else None
        self.hits = 0
        self.runtime = False  # True = zur Laufzeit angelegt (nicht in den Args gespeichert)

    def to_conf(self) -> dict:
        """ Konfiguration wie im Arg logfilter (nur gesetzte Werte) """
        match = {}
        if self.match_category:
            match['category'] = self.match_category
        if self.match_level:
            match['level'] = self.match_level
        if self.regex is not None:
            match['content_regex'] = self.regex.pattern
        res = {'name': self.name, 'filter': match, 'category': self.category}
        if self.level:
            res['level'] = self.level
        return res

    def to_yaml(self) -> str:
        import yaml
        return yaml.safe_dump({'logfilter': [self.to_conf()]}, allow_unicode=True, sort_keys=False,
                              default_flow_style=False)

    def matches(self, entry: dict) -> bool:
        if entry['category'] == self.category:
            return False  # die eigene Ziel-Kategorie sieht der Filter nie
        if self.match_category and entry['category'] != self.match_category:
            return False
        if self.match_level and IMPORTANCES.index(entry['importance']) < IMPORTANCES.index(self.match_level):
            return False
        return self.regex is None or self.regex.search(entry['text']) is not None

    def apply(self, entry: dict):
        """ :return: Kopie von entry mit neuer Kategorie (und Stufe), wenn er passt, sonst None """
        if not self.matches(entry):
            return None
        copy = dict(entry, category=self.category)
        if self.level:
            copy['importance'] = self.level
        self.hits += 1
        return copy

    def event_name(self):
        return 'on_' + self.category

    def description(self):
        res = [f"category = {self.match_category}"] if self.match_category else []
        if self.match_level:
            res.append(f"level >= {self.match_level}")
        if self.regex is not None:
            res.append(f"text ~ /{self.regex.pattern}/")
        return ', '.join(res) or 'alle'


SOURCE_TYPES = {'ssh': SshLogSource, 'cmd': CmdLogSource, 'mqtt': MqttLogSource, 'event': EventLogSource}
SOURCE_TYPE_TITLES = {'ssh': "ssh – Datei oder Befehl auf einem SSH-Host", 'cmd': "cmd – lokaler Befehl",
                      'mqtt': "mqtt – MQTT-Topic", 'event': "event – Events eines Runners"}
DOCS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'docs', 'LOGS.md')


class LogFoundation(r.BaseJobExecutor):
    """
      Nimmt Log-Eintraege entgegen (op=log oder aus Quellen im Arg logsources: ssh, mqtt, cmd, event), haelt die letzten
      logmax im Speicher und stellt sie dar. Events on_info, on_error und on_alert.
    """

    TAGS = ['system', 'log']
    ARG_KEY = 'logsources'
    FILTER_KEY = 'logfilter'

    def __init__(self, type='log', logmax=10000, page_size=200):
        super().__init__(type)
        self.logmax = int(logmax)
        self.page_size = int(page_size)
        self.entries = collections.deque(maxlen=self.logmax)
        self.lock = threading.Lock()
        self._sources = None
        self._filters = None
        self.define_vars('logmax', 'page_size')
        entry = ENTRY_PARAMS
        self.define_event('on_info', entry, description="Eintrag mit importance info")
        self.define_event('on_error', entry, description="Eintrag mit importance error")
        self.define_event('on_alert', entry, description="Eintrag mit importance alert")
        threading.Thread(target=self.autostart_loop, daemon=True, name='log-autostart').start()

    def set_logmax(self, value):
        value = max(1, int(value))
        with self.lock:
            self.entries = collections.deque(self.entries, maxlen=value)
        self.logmax = value

    # ------------------------------------------------------------------
    # Eintraege
    # ------------------------------------------------------------------

    def add(self, text, category='default', importance=None, created=None) -> dict:
        """ Eintrag hinzufuegen; ohne importance wird sie aus dem Text erkannt """
        text = str(text)
        importance = normalize_importance(importance) if importance else guess_importance(text)
        entry = {'text': text, 'created': float(created) if created else time.time(),
                 'category': str(category or 'default'), 'importance': importance}
        copies = self.apply_filters(entry)
        with self.lock:
            self.entries.append(entry)
            self.entries.extend(copies)
        if importance in ('info', 'error', 'alert'):
            self.emit_event('on_' + importance, **entry)
        for copy in copies:
            self.emit_event('on_' + copy['category'], **copy)
        return entry

    def apply_filters(self, entry: dict) -> list:
        """
          Kopien von entry aus den Logfiltern. Jeder Filter prueft das Original; eine Kopie laeuft nur noch durch die
          nachfolgenden Filter (keine Schleifen). Je Kategorie hoechstens ein Eintrag (Original oder Kopie)
        """
        filters = self.filters()
        copies = []
        seen = {entry['category']}
        queue = [(entry, 0)]
        while queue:
            current, start = queue.pop(0)
            for i in range(start, len(filters)):
                if filters[i].category in seen:
                    continue
                copy = filters[i].apply(current)
                if copy is not None:
                    seen.add(copy['category'])
                    copies.append(copy)
                    queue.append((copy, i + 1))
        return copies

    def filtered(self, category='', importance='', q='', limit=0, since=0) -> list:
        """ Eintraege (neueste zuerst), importance = Mindeststufe, since = nur neuer als diese Unix-Zeit """
        with self.lock:
            items = list(self.entries)
        level = IMPORTANCES.index(importance) if importance in IMPORTANCES else 0
        q = q.lower()
        res = [e for e in reversed(items)
               if (not category or e['category'] == category)
               and IMPORTANCES.index(e['importance']) >= level
               and (not q or q in e['text'].lower())
               and (not since or e['created'] > since)]
        return res[:limit] if limit else res

    def categories(self) -> list:
        with self.lock:
            return sorted({e['category'] for e in self.entries})

    # ------------------------------------------------------------------
    # Quellen
    # ------------------------------------------------------------------

    def args_value(self, key=None, marker='type'):
        """ Liste aus dem Arg key (default logsources); ein dict mit marker gilt als ein Eintrag """
        args = getattr(self.getRoot(), 'args', None)
        if args is None or not hasattr(args, 'get'):
            args = u.Args()
        value = args.get(key or self.ARG_KEY, None)
        if isinstance(value, str) and value.strip()[:1] in ('[', '{'):
            value = json.loads(value)
        if isinstance(value, dict):
            value = [value] if marker in value else [{'name': k, **v} for k, v in value.items() if isinstance(v, dict)]
        return value or []

    def filters(self) -> list:
        """ Filter aus dem Arg logfilter, einmalig erzeugt (erst wenn der Runner eingehaengt ist) """
        if self._filters is None:
            if self.getRoot() is self:
                return []  # Args noch nicht verfuegbar
            res = []
            for i, conf in enumerate(self.args_value(self.FILTER_KEY, 'filter')):
                try:
                    res.append(LogFilter(conf, i))
                except (ValueError, TypeError, AttributeError, re.error) as e:
                    self.error(f"Logfilter ungueltig: {conf!r}: {e}")
            for log_filter in res:
                self.define_filter_event(log_filter)
            self._filters = res
        return self._filters

    def define_filter_event(self, log_filter: LogFilter):
        self.define_event(log_filter.event_name(), ENTRY_PARAMS,
                          description=f"Eintrag von Logfilter {log_filter.name} in {log_filter.category}")

    def log_filter(self, name) -> LogFilter:
        for log_filter in self.filters():
            if log_filter.name == str(name):
                return log_filter
        raise KeyError(f"Logfilter {name} nicht gefunden")

    def add_filter(self, conf: dict) -> LogFilter:
        """ Filter zur Laufzeit anlegen (nicht gespeichert) """
        filters = self.filters()
        if self._filters is None:
            self._filters = filters = []
        names = {f.name for f in filters}
        if conf.get('name') in names:
            raise ValueError(f"Logfilter {conf['name']} gibt es schon")
        if not conf.get('name'):
            i = len(filters) + 1
            while f'filter{i}' in names:
                i += 1
            conf['name'] = f'filter{i}'
        log_filter = LogFilter(conf, len(filters))
        log_filter.runtime = True
        filters.append(log_filter)
        self.define_filter_event(log_filter)
        return log_filter

    def update_filter(self, name, conf: dict) -> LogFilter:
        """ Laufzeit-Filter ersetzen (gleiche Position, Treffer bleiben); conf['name'] leer = Name beibehalten """
        old = self.log_filter(name)
        if not old.runtime:
            raise ValueError("Nur zur Laufzeit angelegte Filter koennen bearbeitet werden")
        conf['name'] = conf.get('name') or old.name
        if conf['name'] != old.name and conf['name'] in {f.name for f in self.filters()}:
            raise ValueError(f"Logfilter {conf['name']} gibt es schon")
        filters = self.filters()
        log_filter = LogFilter(conf, filters.index(old))
        log_filter.runtime = True
        log_filter.hits = old.hits
        filters[filters.index(old)] = log_filter
        self.define_filter_event(log_filter)
        return log_filter

    def sources(self) -> list:
        """ Quellen aus dem Arg logsources, einmalig erzeugt (Zustand running bleibt erhalten) """
        if self._sources is None:
            res = []
            for i, conf in enumerate(self.args_value()):
                kind = str(conf.get('type', conf.get('kind', ''))).strip().lower() if isinstance(conf, dict) else ''
                if kind not in SOURCE_TYPES:
                    self.error(f"Logquelle ungueltig: {conf!r}")
                    continue
                src = SOURCE_TYPES[kind](i, conf, self.add)
                src.owner = self
                res.append(src)
            self._sources = res
        return self._sources

    def add_source(self, conf: dict) -> LogSource:
        """ Quelle zur Laufzeit hinzufuegen (nicht gespeichert) """
        kind = str(conf.get('type', '')).strip().lower()
        if kind not in SOURCE_TYPES:
            raise ValueError(f"type ungueltig, erlaubt: {', '.join(SOURCE_TYPES)}")
        sources = self.sources()
        sid = max([s.id for s in sources], default=-1) + 1
        src = SOURCE_TYPES[kind](sid, conf, self.add)
        src.owner = self
        src.runtime = True
        sources.append(src)
        return src

    def source(self, sid) -> LogSource:
        for src in self.sources():
            if str(src.id) == str(sid):
                return src
        raise KeyError(f"Logquelle {sid} nicht gefunden")

    def autostart_loop(self, wait_s=60):
        """ wartet, bis der Runner eingehaengt ist (Args verfuegbar), und startet Quellen mit autostart """
        end = time.time() + wait_s
        while self.getRoot() is self and time.time() < end:
            time.sleep(1)
        self.filters()  # definiert die Events on_{category} der Filter
        for src in self.sources():
            if src.autostart:
                self.start_source(src)

    def start_source(self, src: LogSource):
        try:
            src.start()
            self.add(f"Logquelle {src.category} gestartet", 'log', 'info')
            return self.success(f"{src.category} gestartet", source=src.to_dict(), ui_reload=True)
        except Exception as e:
            self.add(f"Logquelle {src.category} nicht gestartet: {e}", 'log', 'error')
            return self.fail(f"{src.category} nicht gestartet: {e}")

    # ------------------------------------------------------------------
    # Operationen
    # ------------------------------------------------------------------

    @op("Log-Eintrag hinzufuegen (importance leer = aus dem Text erkennen)", success={'entry': 'dict'}, name='log')
    def log_op(self, text: str = '', category: str = 'default', importance: str = ''):
        if text == '':
            return self.fail("text fehlt")
        return self.success('ok', entry=self.add(text, category, importance or None))

    @op("Log-Eintraege, neueste zuerst; importance = Mindeststufe, q = Suchtext, since = nur neuer als (Unix-Zeit)",
        success={'entries': 'list'}, name='entries')
    def entries_op(self, category: str = '', importance: str = '', q: str = '', limit: int = 100, since: float = 0):
        return self.success(entries=self.filtered(category, importance, q, int(limit), float(since or 0)))

    @op("Alle Log-Eintraege im Speicher loeschen", name='clear')
    def clear_op(self):
        with self.lock:
            self.entries.clear()
        return self.success("geleert", ui_reload=True)

    @op("Logquellen aus dem Arg logsources mit Status", success={'sources': 'list'}, name='sources')
    def sources_op(self):
        return self.success(sources=[s.to_dict() for s in self.sources()])

    @op("Logquelle starten", success={'source': 'dict'}, name='source_start')
    def source_start_op(self, id: str = ''):
        try:
            return self.start_source(self.source(id))
        except KeyError as e:
            return self.fail(e.args[0])

    @op("Logquelle zur Laufzeit hinzufuegen (nicht gespeichert), Felder wie im Arg logsources; start = sofort starten",
        success={'source': 'dict'}, name='source_add')
    def source_add_op(self, source_type: str = '', host: str = '', file: str = '', cmd: str = '', topic: str = '',
                      port: str = '', runner: str = '', event: str = '', key: str = '', category: str = '',
                      importance: str = '', start: bool = True):
        values = dict(host=host, file=file, cmd=cmd, topic=topic, port=port, runner=runner, event=event, key=key,
                      category=category, importance=importance)
        # nur Felder des Typs (ausgeblendete Felder koennen noch Werte enthalten)
        allowed = source_fields_for(str(source_type).strip().lower())
        conf = {'type': source_type, **{k: str(v).strip() for k, v in values.items()
                                        if k in allowed and str(v or '').strip()}}
        try:
            src = self.add_source(conf)
        except ValueError as e:
            return self.fail(str(e))
        self.add(f"Logquelle {src.category} hinzugefuegt", 'log', 'info')
        if as_bool(start):
            return self.start_source(src)
        return self.success(f"{src.category} hinzugefuegt", source=src.to_dict(), ui_reload=True)

    @op("Zur Laufzeit hinzugefuegte Logquelle stoppen und entfernen", name='source_remove')
    def source_remove_op(self, id: str = ''):
        try:
            src = self.source(id)
        except KeyError as e:
            return self.fail(e.args[0])
        if not src.runtime:
            return self.fail("Nur zur Laufzeit hinzugefuegte Quellen koennen entfernt werden")
        src.stop()
        self.sources().remove(src)
        self.add(f"Logquelle {src.category} entfernt", 'log', 'info')
        return self.success(f"{src.category} entfernt", ui_reload=True)

    @op("Logfilter mit Konfiguration", success={'filters': 'list'}, name='filters')
    def filters_op(self):
        return self.success(filters=[dict(f.to_conf(), hits=f.hits, runtime=f.runtime) for f in self.filters()])

    @op("Logfilter zur Laufzeit anlegen (nicht gespeichert); filter_* = Bedingungen, category/level = Kopie",
        success={'filter': 'dict'}, name='filter_add')
    def filter_add_op(self, name: str = '', filter_category: str = '', filter_level: str = '', content_regex: str = '',
                      category: str = '', level: str = ''):
        conf = self.filter_conf(name, filter_category, filter_level, content_regex, category, level)
        try:
            log_filter = self.add_filter(conf)
        except (ValueError, re.error) as e:
            return self.fail(f"Logfilter nicht angelegt: {e}")
        self.add(f"Logfilter {log_filter.name} angelegt", 'log', 'info')
        return self.success(f"{log_filter.name} angelegt", filter=log_filter.to_conf(), ui_reload=True)

    @op("Zur Laufzeit angelegten Logfilter aendern; new_name leer = Name beibehalten", success={'filter': 'dict'},
        name='filter_update')
    def filter_update_op(self, name: str = '', new_name: str = '', filter_category: str = '', filter_level: str = '',
                         content_regex: str = '', category: str = '', level: str = ''):
        conf = self.filter_conf(new_name, filter_category, filter_level, content_regex, category, level)
        try:
            log_filter = self.update_filter(name, conf)
        except KeyError as e:
            return self.fail(e.args[0])
        except (ValueError, re.error) as e:
            return self.fail(f"Logfilter nicht geaendert: {e}")
        self.add(f"Logfilter {log_filter.name} geaendert", 'log', 'info')
        return self.success(f"{log_filter.name} gespeichert", filter=log_filter.to_conf())

    @staticmethod
    def filter_conf(name, filter_category, filter_level, content_regex, category, level) -> dict:
        """ Konfiguration wie im Arg logfilter aus Formularwerten """
        match = {k: str(v).strip() for k, v in dict(category=filter_category, level=filter_level,
                                                      content_regex=content_regex).items() if str(v or '').strip()}
        return {'name': str(name or '').strip(), 'filter': match, 'category': str(category or '').strip(),
                'level': str(level or '').strip()}

    @op("Zur Laufzeit angelegten Logfilter entfernen", name='filter_remove')
    def filter_remove_op(self, name: str = ''):
        try:
            log_filter = self.log_filter(name)
        except KeyError as e:
            return self.fail(e.args[0])
        if not log_filter.runtime:
            return self.fail("Nur zur Laufzeit angelegte Filter koennen entfernt werden")
        self.filters().remove(log_filter)
        self.add(f"Logfilter {log_filter.name} entfernt", 'log', 'info')
        return self.success(f"{log_filter.name} entfernt", ui_reload=True)

    @op("Logquelle stoppen", success={'source': 'dict'}, name='source_stop')
    def source_stop_op(self, id: str = ''):
        try:
            src = self.source(id)
        except KeyError as e:
            return self.fail(e.args[0])
        src.stop()
        self.add(f"Logquelle {src.category} gestoppt", 'log', 'info')
        return self.success(f"{src.category} gestoppt", source=src.to_dict(), ui_reload=True)

    # ------------------------------------------------------------------
    # UI
    # ------------------------------------------------------------------

    def btn(self, title, op_name, hint, **params):
        return self.action_btn(dict(type=self.type, op=op_name, title=title, **params), hint=hint)

    def nav(self, p: base.Page, active=None):
        """ obere Navigation, active = Titel der aktuellen Seite """
        p.nav(("Index", self.link(self.part_index), "Logquellen und gespeicherte Einträge"),
              ("Add", self.link(self.part_add), "Logquelle (nur zur Laufzeit) oder Eintrag hinzufügen"),
              ("Live", self.link(self.part_live), "Neue Einträge laufend anzeigen"),
              ("Filter", self.link(self.part_filter), "Logfilter anzeigen und anlegen"),
              active=active)

    def part_index(self, p: base.Page, params={}):
        self.nav(p, "Index")
        self.part_sources(p)
        with p.section(h="Log"):
            p.div(self.btn("Leeren", 'clear', "Alle Einträge im Speicher löschen") + ' ' +
                  w.a("Neu laden", self.link(self.part_index), hint="Seite mit den neuesten Einträgen neu laden"))
            with self.lock:
                p.prop("Einträge", f"{len(self.entries)} / {self.logmax}")
            p.grid(self.filtered(), self.grid_cols(), params, page_size=self.page_size, search=lambda e: e['text'],
                   filters={'category': ("Kategorie", lambda e: e['category']),
                            'importance': ("Stufe", lambda e: e['importance'])},
                   count="{shown} / {total} Einträge", empty="Keine Log-Einträge")

    def part_add(self, p: base.Page, params={}):
        self.nav(p, "Add")
        self.part_source_add(p)
        self.part_entry_add(p)

    def part_live(self, p: base.Page, params={}):
        self.nav(p, "Live")
        with p.section(h="Live"):
            p.form_input('log_live_category', "Kategorie", id='log_live_category', placeholder='alle',
                         suggestions=self.categories(), hint="Nur Einträge dieser Kategorie")
            p.form_input('log_live_importance', "Mindeststufe", id='log_live_importance', placeholder='alle',
                         suggestions=IMPORTANCES, hint="Nur Einträge ab dieser Stufe")
            p.form_input('log_live_q', "Suche", id='log_live_q', placeholder='Text', hint="Nur Einträge mit diesem Text")
            p('<label title="Abfrage anhalten, angezeigte Einträge bleiben stehen">'
              '<input type="checkbox" id="log_live_pause"/> Pause</label> ')
            p(w.button_js("Leeren", 'logLiveClear();', hint="Angezeigte Einträge entfernen (Log bleibt erhalten)"))
            p('<table class="log_live"><thead><tr><th>Zeit</th><th>Stufe</th><th>Kategorie</th><th>Text</th></tr>'
              '</thead><tbody id="log_live_body"></tbody></table>')
            config = {'type': self.type, 'since': 0, 'max': self.page_size, 'interval': 2000,
                      'colors': IMPORTANCE_COLORS}
            p.script('const LOG_LIVE = ' + json.dumps(config) + ';' + LIVE_JS)

    def part_entry_add(self, p: base.Page):
        with p.section(h="Eintrag hinzufügen"):
            p.form_input('log_text', "Text", id='log_text', placeholder='Nachricht')
            p.form_input('log_category', "Kategorie", id='log_category', placeholder='default')
            p.form_input('log_importance', "Stufe", id='log_importance', placeholder='leer = erkennen',
                         suggestions=IMPORTANCES)
            p(self.action_btn_parametric("Hinzufügen", dict(type=self.type, op='log', text='#log_text',
                                                            category='#log_category', importance='#log_importance'),
                                         hint="Eintrag mit Text, Kategorie und Stufe ins Log schreiben"))

    def part_sources(self, p: base.Page):
        with p.section(h="Logquellen"):
            sources = self.sources()
            docs = w.a("Konfiguration", self.link(self.part_docs), hint="Beschreibung der Logquellen und ihrer Konfiguration")
            if not sources:
                p(w.alert_info(f"Keine Logquellen, im Arg '{self.ARG_KEY}' eintragen "
                               f"(type: {' | '.join(SOURCE_TYPES)}). Siehe {docs}."))
                return
            col = w.Grid.col
            p.grid([s for s in sources], [
                col('category', "Kategorie", value=lambda s: s.category),
                col('type', "Typ", value=lambda s: s.kind + (' (Laufzeit)' if s.runtime else '')),
                col('conf', "Konfiguration", value=lambda s: s.description()),
                col('state', "Status", html=True, value=self.col_state, sortable=False),
                col('lines', "Zeilen", value=lambda s: s.lines),
                col('actions', '', html=True, sortable=False, value=self.col_source_actions),
            ])
            p.div(docs)

    def part_filter(self, p: base.Page, params={}):
        self.nav(p, "Filter")
        self.part_filters(p)
        self.part_filter_add(p)

    def part_filters(self, p: base.Page):
        with p.section(h="Logfilter"):
            docs = w.a("Konfiguration", self.link(self.part_docs), hint="Beschreibung der Logfilter")
            col = w.Grid.col
            p.grid(self.filters(), [
                col('name', "Name", value=lambda f: f.name + (' (Laufzeit)' if f.runtime else '')),
                col('filter', "Filter", value=lambda f: f.description()),
                col('category', "Ziel-Kategorie", value=lambda f: f.category),
                col('level', "Neue Stufe", value=lambda f: f.level or '-'),
                col('event', "Event", value=lambda f: f.event_name()),
                col('hits', "Treffer", value=lambda f: f.hits),
                col('actions', '', html=True, sortable=False, value=self.col_filter_actions),
            ], empty=f"Keine Logfilter, im Arg '{self.FILTER_KEY}' eintragen oder unten anlegen")
            p.div(docs)

    def col_filter_actions(self, log_filter: LogFilter):
        res = w.a("YAML", self.link(self.part_filter_yaml, name=log_filter.name),
                  hint=f"Konfiguration von {log_filter.name} als YAML für das Arg {self.FILTER_KEY}")
        if log_filter.runtime:
            res += ' ' + w.a("Bearbeiten", self.link(self.part_filter_edit, name=log_filter.name),
                             hint=f"Logfilter {log_filter.name} auf eigener Seite bearbeiten")
            res += ' ' + self.btn("Entfernen", 'filter_remove', f"Logfilter {log_filter.name} entfernen",
                                  name=log_filter.name)
        return res

    def part_filter_add(self, p: base.Page):
        with p.section(h="Logfilter anlegen (nur zur Laufzeit)"):
            data = self.filter_form(p, dict(type=self.type, op='filter_add'), {}, 'name')
            p(self.action_btn_parametric("Anlegen", data, hint="Logfilter anlegen (wird nicht gespeichert)"))

    def filter_form(self, p: base.Page, data: dict, values: dict, name_key: str) -> dict:
        """
          Eingabefelder eines Filters, vorbelegt mit values (Feld -> Wert)
          :param name_key: Job-Parameter fuer den Namen (name beim Anlegen, new_name beim Bearbeiten)
          :return: data ergaenzt um die Feld-Referenzen fuer action_btn_parametric
        """
        fields = [(name_key, "Name", 'leer = automatisch', "Name des Filters", None),
                  ('filter_category', "Filter: Kategorie", 'alle', "Nur Einträge dieser Kategorie", self.categories()),
                  ('filter_level', "Filter: Mindeststufe", 'alle', "Nur Einträge ab dieser Stufe", IMPORTANCES),
                  ('content_regex', "Filter: Regex", '.*forbidden.*', "Regulärer Ausdruck, der im Text vorkommen muss",
                   None),
                  ('category', "Ziel-Kategorie", 'apache_error', "Kategorie der Kopie (Pflicht)", None),
                  ('level', "Neue Stufe", 'leer = beibehalten', "Stufe der Kopie", IMPORTANCES)]
        for name, title, placeholder, hint, suggestions in fields:
            extra = {'suggestions': suggestions} if suggestions else {}
            p.form_input('lf_' + name, title, id='lf_' + name, placeholder=placeholder, hint=hint,
                         value=esc(values.get(name, '')), **extra)
            data[name] = '#lf_' + name
        return data

    def part_filter_edit(self, p: base.Page, params={}):
        self.nav(p, "Filter")
        try:
            log_filter = self.log_filter(params.get('name', ''))
        except KeyError as e:
            p(w.alert_info(e.args[0]))
            return
        if not log_filter.runtime:
            p(w.alert_info(f"Logfilter {log_filter.name} stammt aus den Args und kann hier nicht bearbeitet werden."))
            return
        with p.section(h=f"Logfilter {log_filter.name} bearbeiten (nur zur Laufzeit)"):
            values = {'new_name': log_filter.name, 'filter_category': log_filter.match_category,
                      'filter_level': log_filter.match_level or '', 'category': log_filter.category,
                      'content_regex': log_filter.regex.pattern if log_filter.regex is not None else '',
                      'level': log_filter.level or ''}
            data = self.filter_form(p, dict(type=self.type, op='filter_update', name=log_filter.name), values,
                                    'new_name')
            p.prop("Treffer", log_filter.hits)
            back = "function(r){ if (r.success) location.href=" + json.dumps(self.link(self.part_filter)) + "; }"
            p(self.action_btn_parametric("Speichern", data, on_success=back,
                                         hint="Änderungen übernehmen (Treffer bleiben, wird nicht gespeichert)") + ' ' +
              w.a("Abbrechen", self.link(self.part_filter), hint="Ohne Änderungen zurück zur Filterliste"))

    def part_filter_yaml(self, p: base.Page, params={}):
        self.nav(p, "Filter")
        try:
            log_filter = self.log_filter(params.get('name', ''))
        except KeyError as e:
            p(w.alert_info(e.args[0]))
            return
        with p.section(h=f"Logfilter {log_filter.name} als YAML"):
            p.div(f"Zum dauerhaften Speichern in die Args (z.B. nweb.yml) unter '{self.FILTER_KEY}' eintragen.")
            p.pre(log_filter.to_yaml(), escape=True)

    def part_docs(self, p: base.Page, params={}):
        """ Konfiguration der Logquellen aus docs/LOGS.md (ohne die Datei: Modul-Doku) """
        self.nav(p)
        if os.path.isfile(DOCS_FILE):
            with open(DOCS_FILE, encoding='utf-8') as f:
                p.markdown(f.read())
        else:
            p.pre(__doc__, escape=True)

    def part_source_add(self, p: base.Page):
        with p.section(h="Logquelle hinzufügen (nur zur Laufzeit)"):
            p.form_select('src_type', "Typ", SOURCE_TYPE_TITLES, id='src_type', hint="Art der Quelle")
            fields = {}
            complete = self.source_completions()
            for name, title, placeholder, hint, types in SOURCE_FIELDS:
                p(f'<div class="log_src_field" data-types="{esc(" ".join(types or []))}">')
                if name in complete:
                    values, extra = complete[name]
                    p.form_autocomplete('src_' + name, title, values, id='src_' + name, placeholder=placeholder,
                                        hint=hint, **extra)
                else:
                    extra = {'suggestions': IMPORTANCES} if name == 'importance' else {}
                    p.form_input('src_' + name, title, id='src_' + name, placeholder=placeholder, hint=hint, **extra)
                p('</div>')
                fields[name] = '#src_' + name
            p.script(SOURCE_FORM_JS)
            p(self.source_add_btn("Hinzufügen und starten", fields, True,
                                  "Quelle hinzufügen und sofort starten (wird nicht gespeichert)") + ' ' +
              self.source_add_btn("Nur hinzufügen", fields, False, "Quelle hinzufügen, ohne sie zu starten"))

    def source_completions(self) -> dict:
        """ Feld -> (Werte, kwargs fuer form_autocomplete): Runner des Dispatchers und Events je geladenem Runner """
        dispatcher = self.getParentClass(r.LazyDispatcher)
        if dispatcher is None:
            return {}
        runners = sorted(str(t) for t in dispatcher.supported_types() if str(t) != self.type)
        events = {str(runner.type): [d['type'] for d in getattr(runner, 'event_defs', [])]
                  for runner in dispatcher.loaded() if runner is not self}
        return {'runner': (runners, {}),
                'event': ({k: v for k, v in events.items() if v}, {'depends_on': 'src_runner', 'multiple': True})}

    def source_add_btn(self, title, fields, start, hint):
        # Key 'type' ist der Job-Typ, der Quellen-Typ wird daher als source_type uebergeben
        data = dict(type=self.type, op='source_add', source_type='#src_type', start=start, **fields)
        return self.action_btn_parametric(title, data, hint=hint)

    def col_state(self, src: LogSource):
        if src.running:
            return f'<span title="seit {u.format_datetime(src.started, seconds=True, empty="-")}">läuft</span>'
        return f'<span title="{esc(src.error)}">gestoppt</span>' + (f' ({esc(src.error)})' if src.error else '')

    def col_source_actions(self, src: LogSource):
        if src.running:
            res = self.btn("Stoppen", 'source_stop', f"Logquelle {src.category} stoppen", id=src.id)
        else:
            res = self.btn("Aktivieren", 'source_start', f"Logquelle {src.category} starten", id=src.id)
        if src.runtime:
            res += ' ' + self.btn("Entfernen", 'source_remove', f"Logquelle {src.category} stoppen und entfernen",
                                  id=src.id)
        return res

    def grid_cols(self):
        col = w.Grid.col
        return [
            col('created', "Zeit", value=lambda e: u.format_datetime(e['created'], seconds=True, empty='-')),
            col('importance', "Stufe", html=True, value=self.col_importance,
                sort=lambda e: IMPORTANCES.index(e['importance'])),
            col('category', "Kategorie"),
            col('text', "Text", html=True, value=lambda e: '<code style="white-space:pre-wrap">' + esc(e['text']) + '</code>'),
        ]

    @staticmethod
    def col_importance(e):
        style = f"color:{IMPORTANCE_COLORS[e['importance']]};font-weight:{'bold' if e['importance'] == 'alert' else 'normal'}"
        return f'<span style="{style}">{e["importance"]}</span>'
