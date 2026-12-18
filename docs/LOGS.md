# Logs (LogFoundation)

`nxrunner.system.log.LogFoundation` nimmt Log-Einträge entgegen, hält die letzten `logmax` im Speicher und
stellt sie dar.

```yaml
runners:
  log: nxrunner.system:LogFoundation
```

Ein Eintrag besteht aus `text`, `created` (Unix-Zeit), `category` und `importance`
(`verbose | debug | info | warning | error | alert`). Ohne Angabe wird die importance aus dem Text erkannt.

## Logquellen

Quellen werden in den Args (z.B. `nweb.yml`) unter dem Schlüssel `logsources` als Liste eingetragen:

```yaml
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
    event: on_message                     # optional, Liste möglich; leer = alle definierten Events
    key: text                             # optional, nur dieser Wert als Text
```

### Typen

| type    | Pflicht            | Optional                           | Beschreibung |
|---------|--------------------|------------------------------------|--------------|
| `ssh`   | `host`, `file` oder `cmd` | `sudo`, `ssh`, `connect_timeout` | Folgt einer Datei (`tail -F`) oder der Ausgabe eines Befehls auf einem SSH-Host (BatchMode, Schlüssel nötig) |
| `mqtt`  | `host`             | `port`, `topic` (default `#`)      | Abonniert ein Topic. JSON-Nachrichten mit `text`/`message`, `importance`/`level`, `category` werden ausgewertet, sonst `topic: payload` |
| `cmd`   | `cmd`              |                                    | Lokaler Befehl (Shell), stdout und stderr |
| `event` | `runner`           | `event` (Name, Liste oder kommagetrennt), `key` | Events eines anderen Runners als Einträge. Text ist `event {json}` bzw. mit `key` `event: wert`; enthält das Event `importance`, wird sie übernommen |

### Optionen für alle Quellen

- `category` – feste Kategorie statt der automatischen
- `importance` – feste Stufe statt aus dem Text erkannt
- `autostart: true` – beim Laden starten

Ohne `autostart` werden Quellen in der GUI unter „Logquellen“ gestartet und gestoppt.

### Quellen zur Laufzeit hinzufügen

In der GUI unter „Logquelle hinzufügen (nur zur Laufzeit)“ oder per Job `source_add` lassen sich weitere Quellen
anlegen. Sie werden **nicht** in den Args gespeichert und sind nach einem Neustart weg. In der Liste sind sie als
„(Laufzeit)“ markiert und können mit „Entfernen“ (Job `source_remove`) wieder gelöscht werden. Der Typ wird dabei als
`source_type` übergeben, weil `type` der Job-Typ ist.

Die Args können auch als JSON-String angegeben werden, z.B.:

```
--logsources '[{"type": "cmd", "cmd": "journalctl -f"}]'
```

## Logfilter

Filter kopieren Einträge beim Hinzufügen in eine weitere Kategorie (und optional mit anderer Stufe). Sie stehen in den Args
unter dem Schlüssel `logfilter`:

```yaml
logfilter:
  - name: filter1
    filter: { category: apache, level: error, content_regex: ".*forbidden.*" }
    category: apache_error
    level: error
```

| Schlüssel | Pflicht | Beschreibung |
|-----------|---------|--------------|
| `name` | nein | Name für die Anzeige (default `filter1`, `filter2`, …) |
| `filter.category` | nein | Nur Einträge dieser Kategorie |
| `filter.level` | nein | Mindeststufe (`error` trifft auch `alert`) |
| `filter.content_regex` | nein | Regulärer Ausdruck, der im Text gefunden werden muss (Python `re.search`, groß/klein beachten; `(?i)` am Anfang ignoriert es) |
| `category` | ja | Kategorie der Kopie |
| `level` | nein | Stufe der Kopie, sonst die des Originals |

- Ein Filter sieht nie Einträge seiner Ziel-Kategorie, so entstehen keine Schleifen.
- Das Original bleibt in seiner Kategorie, die Kopie kommt zusätzlich in die Ziel-Kategorie.
- Jeder Filter prüft das Original. Eine Kopie läuft nur noch durch die nachfolgenden Filter, so lassen sich Filter
  verketten. Ein Eintrag landet höchstens einmal in jeder Kategorie.
- `on_info`, `on_error` und `on_alert` werden nur für das Original ausgelöst.
- Bei einem Treffer wird das Event `on_{category}` mit der Ziel-Kategorie ausgelöst (z.B. `on_apache_error`), die Werte
  sind die der Kopie. Mehrere Filter mit demselben Ziel teilen sich das Event.
- Statt `level` geht auch `importance`.

### Menüpunkt „Filter“

Zeigt alle Filter mit Treffern und Event. Über „Logfilter anlegen (nur zur Laufzeit)“ oder den Job `filter_add` lassen
sich weitere Filter anlegen. Sie werden **nicht** gespeichert, sind als „(Laufzeit)“ markiert und lassen sich wieder
entfernen (Job `filter_remove`). Mit „Bearbeiten“ öffnet sich eine eigene Seite, auf der sich alle Werte eines
Laufzeitfilters ändern lassen (Job `filter_update`, `new_name` zum Umbenennen). Die Treffer bleiben dabei erhalten. Über „YAML“ wird die Konfiguration eines Filters angezeigt, die sich so in die Args
übernehmen lässt.

## Jobs

```json
{"type": "log", "op": "log", "text": "...", "category": "app", "importance": "info"}
{"type": "log", "op": "entries", "category": "ssh-raspi5", "importance": "warning", "limit": 100}
{"type": "log", "op": "sources"}
{"type": "log", "op": "source_start", "id": 0}
{"type": "log", "op": "source_stop", "id": 0}
{"type": "log", "op": "source_add", "source_type": "cmd", "cmd": "journalctl -f", "start": true}
{"type": "log", "op": "source_remove", "id": 3}
{"type": "log", "op": "filters"}
{"type": "log", "op": "filter_add", "filter_category": "apache", "filter_level": "error", "content_regex": "forbidden", "category": "apache_error"}
{"type": "log", "op": "filter_update", "name": "filter1", "content_regex": "denied", "category": "apache_error"}
{"type": "log", "op": "filter_remove", "name": "filter1"}
{"type": "log", "op": "clear"}
```

## Events

`on_info`, `on_error` und `on_alert` werden bei Einträgen der jeweiligen Stufe ausgelöst, die Werte entsprechen
einem Eintrag.
