# NxRunner starten

## Kommandos

```
nxrunner <aktion> [optionen]          # oder: python -m nxrunner <aktion> [optionen]
```

| Aktion | Beschreibung |
|---|---|
| `serv` | Startet den Runner mit Webinterface/REST-API (Default-Port `7070`) |
| `tui` | Terminal-Oberfläche für einen laufenden nxrunner (über REST), braucht `pip install nxrunner[tui]` |
| `deps` | Listet die Runner (Entry-Points `nweb_runner`) von nxrunner und deren `MODULES` |
| `install <pkg>` | Installiert ein Runner-Paket per pip und danach dessen Abhängigkeiten (`MODULES`) |
| `install_deps <pkg>` | Installiert nur die `MODULES` der Runner eines bereits installierten Pakets |
| sonst / keine | Gibt die Hilfe aus |

## `serv`

```
nxrunner serv
nxrunner serv --port 8080 --host 127.0.0.1
nxrunner serv --server flask          # Flask-Entwicklungsserver statt waitress
nxrunner serv --mcp                   # zusaetzlich MCP-Server unter /mcp
```

`serv` setzt intern `--rest` und startet `nwebclient.runner.run(...)` mit dem Dispatcher `nxrunner.ui:NxRunner`.

### Optionen

| Option | Config-Key | Default | Beschreibung |
|---|---|---|---|
| `--port <n>` | – | `7070` | Port des Webservers. **Nur** über die Kommandozeile, nicht aus der Config |
| `--host <addr>`, `--HOST <addr>` | `HOST` | `0.0.0.0` | Adresse, an die gebunden wird, z.B. `127.0.0.1` für nur lokal erreichbar. In der Config nur `HOST` (großgeschrieben) |
| `--server <name>` | `server` | `waitress` | `waitress` (Produktionsserver) oder `flask` (Entwicklungsserver) |
| `--web_secured 1` | `web_secured` | aus | HTTP Basic Auth für alle Routen außer `/nxname` |
| `--web_user <name>` | `web_user` | `admin` | Benutzername für Basic Auth |
| `--web_password_hash <hash>` | `web_password_hash` | – | Passwort-Hash (werkzeug). Ohne Hash wird bei `web_secured` jeder Zugriff abgelehnt |
| `--mcp` | `mcp_enable: true` | aus | MCP-Server unter `/mcp`, Verwaltung unter `/sys/mcp` |
| `--mqtt` | – | aus | Nimmt zusätzlich Jobs per MQTT an (siehe unten) |
| `--disable-ui` | – | – | Nur die REST-Schnittstelle `/`, ohne Webinterface |
| `--nxd <datei.yml>` | – | – | Lädt zusätzlich die angegebene YAML-Konfiguration |
| `--static <pfad>` | `static` | – | Verzeichnis für `/static/`, falls keines der Standardverzeichnisse existiert |
| `--npy_db <datei>` | `npy_db` | – | SQLite-Datei für die lokale nweb-Persistence (z.B. Favoriten der UI) |
| `--setup` | `setup` | – | Liste von System-Setup-Schritten, die vor dem Start ausgeführt werden |
| `--list` | – | – | Listet die eingebauten Executoren und beendet |
| `--help`, `-h` | – | – | Hilfe von `nwebclient.runner` |
| `-no-nx-cfg` | – | – | Liest nur die lokale `nweb.json`, nicht `/etc/nweb.json`, `nweb.yml` und `nx.d` |

Optionen mit Config-Key können statt auf der Kommandozeile auch in der Konfiguration (siehe unten) oder als
Umgebungsvariable gesetzt werden. Reihenfolge: Kommandozeile, Konfiguration, Umgebungsvariable.

### Passwortschutz

Hash erzeugen:

```
python -c "from werkzeug.security import generate_password_hash as g; print(g('geheim'))"
```

In der Konfiguration:

```yaml
web_secured: true
web_user: admin
web_password_hash: "scrypt:32768:8:1$..."
```

### MQTT

Mit `--mqtt` werden Jobs als JSON vom Topic `mqtt_topic` gelesen und die Ergebnisse auf `mqtt_result_topic`
veröffentlicht. Der Broker wird über `MQTT_HOST` und `MQTT_PORT` (Default `1883`) eingestellt.
Benötigt `paho-mqtt`.

## Konfiguration

Die Konfiguration wird in dieser Reihenfolge gelesen und zusammengeführt:

1. `nweb.json` im aktuellen Verzeichnis, sonst `/etc/nweb.json`
2. YAML-Datei aus der Umgebungsvariable `NX_CONFIG`
3. `nweb.yml` im aktuellen Verzeichnis
4. `/etc/nweb.yml`
5. alle `*.yml` in `/etc/nx.d` (alphabetisch sortiert). Dateien mit `autoload: false` werden übersprungen

Die Runner werden unter `runners` eingetragen:

```json
{
  "runners": {
    "print": "nwebclient.runner:PrintJob",
    "greeter": "myns.greeter:Greeter(prefix=\"Hallo\")"
  }
}
```

Alternativ eine Datei je Runner in `/etc/nx.d`, wie sie auch über `/pysys/registry` (Install) geschrieben wird:

```yaml
# /etc/nx.d/greeter.yml
runners:
  greeter: myns.greeter:Greeter(prefix="Hallo")
```

## `tui`

```
nxrunner tui
nxrunner tui --url http://192.168.1.10:7070 --user admin --password geheim
nxrunner tui --host 192.168.1.10 --port 7070
```

| Option | Umgebungsvariable | Default |
|---|---|---|
| `--url` | `NXRUNNER_URL` | `http://localhost:7070` |
| `--host`, `--port` | – | `127.0.0.1`, `7070` (nur wenn `--url` fehlt) |
| `--user` | `NXRUNNER_USER` | `admin` |
| `--password` | `NXRUNNER_PASSWORD` | – (ohne Passwort keine Basic Auth) |

Die Optionen werden nur von der Kommandozeile gelesen, nicht aus `nweb.json`.

## Installation von Runnern

```
nxrunner install nxrunner_extra       # Paket per pip + MODULES der Runner
nxrunner install_deps nxrunner        # nur die MODULES
nxrunner deps                         # Runner von nxrunner und deren MODULES anzeigen
```

Mit pipx:

```
pipx install nxrunner                 # oder: pipx install "nxrunner[full]"
pipx inject nxrunner <pkg>            # weitere Runner-Pakete / Abhaengigkeiten
```

## Docker

```
docker compose up -d
```

Das `Dockerfile` installiert nxrunner samt Abhängigkeiten und startet `python -m nxrunner serv` auf Port `7070`.
Eine eigene Konfiguration kann z.B. als Volume nach `/etc/nweb.json` oder `/etc/nx.d` eingebunden werden.

## Als Dienst (systemd)

```ini
# /etc/systemd/system/nxrunner.service
[Unit]
Description=nxrunner
After=network.target

[Service]
ExecStart=/usr/bin/python3 -m nxrunner serv
WorkingDirectory=/opt/nxrunner
Restart=always

[Install]
WantedBy=multi-user.target
```

```
systemctl enable --now nxrunner
```
