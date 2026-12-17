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

## Jobs

```json
{"type": "log", "op": "log", "text": "...", "category": "app", "importance": "info"}
{"type": "log", "op": "entries", "category": "ssh-raspi5", "importance": "warning", "limit": 100}
{"type": "log", "op": "sources"}
{"type": "log", "op": "source_start", "id": 0}
{"type": "log", "op": "source_stop", "id": 0}
{"type": "log", "op": "source_add", "source_type": "cmd", "cmd": "journalctl -f", "start": true}
{"type": "log", "op": "source_remove", "id": 3}
{"type": "log", "op": "clear"}
```

## Events

`on_info`, `on_error` und `on_alert` werden bei Einträgen der jeweiligen Stufe ausgelöst, die Werte entsprechen
einem Eintrag.
