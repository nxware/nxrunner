# Runner in nxrunner

Übersicht über die Runner, die nxrunner mitbringt. Wie man einen eigenen Runner schreibt, steht in der
[README](../README.md#eigene-runner-erstellen). Die Operationen, die alle Runner und der Dispatcher haben
(`getvar`, `setvar`, `op=get_signatures`, Seiten, ...), stehen in [RunnerOps.md](RunnerOps.md).

Alle Runner werden mit einem Job-`dict` aufgerufen, z.B. über REST:

```
curl "http://127.0.0.1:7070/?type=wsl&op=drives"
```

In diesem Dokument sind Jobs kurz als `op=name param=wert` geschrieben, das entspricht
`{"type": "<runner>", "op": "name", "param": "wert"}`. Parameter in `[...]` sind optional.

## Übersicht

Registrierte Runner (Entry-Points `nweb_runner` in `pyproject.toml`, ladbar über die Registry im Webinterface):

| Entry-Point | Klasse | Zweck | Zusätzliche Module |
|---|---|---|---|
| `wsl` | `nxrunner.system:Wsl` | Laufwerke in der WSL mounten, Windows-Befehle | |
| `nfile` | `nxrunner.system:NFile` | Dateien von Laufwerken indexieren und durchsuchen | |
| `backup` | `nxrunner.system:Backup` | Inkrementelle Backups aus Quellen in Ziele | (`paramiko`, `smbprotocol`) |
| `crypt` | `nxrunner.system:CryptRunner` | Verschlüsselte Jobs (Fernet) entschlüsseln und ausführen | `cryptography` |
| `mb` | `nxrunner.devices.meshtastic:MeshtasticBot` | Meshtastic-Knoten, verschlüsselte Jobs über das Mesh ([Meshtastic.md](Meshtastic.md)) | `meshtastic` |
| `log` | `nxrunner.system:LogFoundation` | Logs entgegennehmen (Job, SSH, MQTT, Befehl) und darstellen | (`paho-mqtt`) |
| `smb` | `nxrunner.fs:Smb` | Zugriff auf SMB-/Windows-Freigaben | `smbprotocol` |
| `mongo` | `nxrunner.db.mongo:MongoDB` | MongoDB: einfügen, suchen, Dateien sammeln | `pymongo` |
| `nwebdir` | `nxrunner.nweb:NWebDir` | Verzeichnis mit nweb-Gruppe abgleichen | |
| `dashboard_cyd` | `nxrunner.devices:DashboardCYD` | Dashboard, das zusätzlich an ein CYD-Display sendet | `requests` |
| `m5_multi` | `nxrunner.devices.esp_m5:EspM5` | M5StickS3 mit Firmware esp_m5_multi (Werte und Aktionen) | `requests` |
| `nimbot_b1` | `nxrunner.devices.nimbot:NimbotB1` | Etikettendrucker Niimbot B1 per Bluetooth | `pillow`, `bleak` |
| `joystick` | `nxrunner.hw.i2c:JoystickM5` | M5Stack Joystick 2 per I2C | `smbus2` |
| `fs3000` | `nxrunner.hw.i2c:FS3000` | Renesas FS3000 Luftstromsensor per I2C | `smbus2` |
| `elrs_display` | `nxrunner.hw.elrs:ElrsDisplay` | Kanalwerte eines ExpressLRS-Empfängers, Bindings auf Jobs | |
| `lora_hat` | `nxrunner.hw.hats:WaveshareLoRaWanHat` | Waveshare SX1262 LoRaWAN/GNSS HAT als Meshtastic-Knoten (meshtasticd) | `meshtastic` |
| `audio_convert` | `nxrunner.audio:Convert` | WAV nach MP3 konvertieren | `pydub` (+ ffmpeg) |
| `pihole_api` | `nxrunner.apis:PiHoleApi` | Statistik eines Pi-hole 6 | `pihole6api` |
| `trello` | `nxrunner.apis:Trello` | Boards eines Trello-Kontos | `py-trello` |
| `website` | `nxrunner.web:WebsiteController` | Webseite im Browser per Userscript steuern, CSS-Selektoren, Daten auslesen/ändern | `flask` |
| `deployments` | `nxrunner.projects:Deployments` | Git-Checkouts per SSH mit origin vergleichen und aktualisieren | (`ssh`-Client) |
| `pgraph` | `nxrunner.projects:ProjectGraph` | Aufklappbarer Graph über die Projekte aus `repos`: Doku, Packages, Klassen, Methoden (AST), Abhängigkeiten und Aufrufe, Quellcode | – |
| `gitlab_agent` | `nxrunner.projects.gitlab:GitlabAgentRunner` | GitLab-Issues (Labels Agent+TODO) automatisch von einem Runner mit `do_issue` bearbeiten lassen | `requests` |
| `remote_runner` | `nxrunner.jobstore:RemoteRunner` | Runner einer anderen Instanz über einen Job-Speicher ausführen | |

Fehlende Module lassen sich in der Registry mit `op=registry_pip name=<entry>` installieren, oder der Runner wird
mit `op=registry_docker` in einem Container gestartet (siehe [NxRunner](#nxrunner-dispatcher)).

Runner mit Pflichtparametern im Konstruktor (`nwebdir`: `path`, `trello`: `api_key`, `token`) brauchen beim Laden
`arg_<param>=...` bzw. einen Eintrag in der Konfiguration:

```
nwebdir: nxrunner.nweb:NWebDir(path="/data/bilder")
trello: nxrunner.apis:Trello(api_key="...", token="...")
```

Weitere Klassen, die nicht als Entry-Point registriert sind: [`NxRunner`](#nxrunner-dispatcher) (der Dispatcher
selbst), [`DockerProxy`](#dockerproxy), [`BluetoothDevice`](#bluetoothdevice-basisklasse) (Basisklasse) und
[`DbUi`](#dbui).

---

## System

### Wsl

`nxrunner.system:Wsl(type='wsl', timeout=60)`, Tags `system`, `wsl`

Für die Ausführung innerhalb der WSL: Windows-Laufwerke (z.B. `D:`) oder Netzwerkfreigaben (`\\server\share`) per
drvfs mounten und Befehle auf der Windows-cmd ausführen.

| Job | Beschreibung |
|---|---|
| `op=mount drive=D [mountpoint=/mnt/d]` | Laufwerk oder Freigabe mounten |
| `op=umount mountpoint=/mnt/d` | aushängen |
| `op=mounts` | aktuelle Mounts |
| `op=drives` | Windows-Laufwerksbuchstaben |
| `op=volumes` | Windows-Volumes |
| `op=cmd cmd="dir C:\"` | Befehl auf der Windows-cmd ausführen |

Variablen: `timeout` (Sekunden je Befehl)

### NFile

`nxrunner.system:NFile(type='nfile', search_limit=200)`, Tags `system`, `files`

Indexiert die Dateien von Laufwerken in der Tabelle `nfile` der nweb-Persistence. **Benötigt die nweb-Persistence
(Arg `DB`).**

- WSL: die Windows-Laufwerke unter `/mnt/` (mounten über den Wsl-Runner mit `op=update_drives`)
- Linux: die Dateisysteme aus `/proc/mounts` (ext4, btrfs, vfat, ntfs, nfs, cifs, ...), ohne `/boot`, `/snap` usw.

Der Name eines Laufwerks kommt aus `name=...` einer `nweb.ini` im Wurzelverzeichnis, sonst in der WSL aus dem
Windows-Laufwerksnamen und unter Linux aus dem Label bzw. dem Namen des Mountpoints. „Alle indexieren“
berücksichtigt nur Laufwerke mit `nweb.ini`. Andere Dateisysteme werden beim Indexieren nicht betreten
(wie `find -xdev`).

| Job | Beschreibung |
|---|---|
| `op=drives` | erkannte Laufwerke |
| `op=update_drives` | alle Windows-Laufwerke über den Wsl-Runner mounten (nur WSL) |
| `op=index [drive=name] [path=sub/dir] [exclude=a,b]` | ein oder alle Laufwerke indexieren (im Hintergrund); `path` nur mit `drive` |
| `op=status` | Fortschritt der Indexierung |
| `op=wipe drive=name` | Index eines Laufwerks löschen |
| `op=index_list` | Laufwerke im Index mit Anzahl Dateien |
| `op=search q=text [drive=name]` | Dateien suchen (höchstens `search_limit` Treffer) |
| `op=ls drive=name [path=sub/dir]` | Verzeichnisinhalt aus dem Index |

Variablen: `search_limit`

### Backup

`nxrunner.system:Backup(type='backup', check_interval=60)`, Tags `system`, `backup`

Backup-System aus Quellen und Zielen, gespeichert in der nweb-Persistence (Arg `DB`).

- **Quellen:** `path` (Verzeichnis mit Ausschlussmustern), `file` (einzelne Datei), `ssh` (Verzeichnis per
  SSH/SFTP, benötigt `paramiko`). Je Quelle optional `pre_script`/`post_script` (bei `ssh` auf dem entfernten
  Rechner).
- **Ziele:** `drive` (Laufwerksname wie in NFile + Pfad auf dem Medium), `drive_zip` (wie `drive`, aber als ZIP
  `<Quelle>.zip`, jeder Lauf schreibt sie neu, `keep` = Anzahl alter Versionen), `smb` (`\\host\share\pfad`,
  benötigt `smbprotocol`), `drive_zip_crypt` und `smb_zip_crypt` (ZIP wird lokal erzeugt, mit dem CryptRunner
  `crypt` per `encrypt_stream_file` verschlüsselt und als `<Quelle>.zip.nxc` ins Ziel geschoben; lokale
  Zwischendateien werden gelöscht, `drive_zip_crypt` unterstützt `keep`). Ohne geladenen `crypt`-Runner schlägt der
  Lauf mit einer Fehlermeldung fehl. Entschlüsseln mit `op=decrypt_stream_file` oder dem Upload-Formular des
  CryptRunners.

Eine Quelle kann mehrere Ziele haben und hat eine Häufigkeit (`interval_s`, `0` = nur manuell). Fällig ist jedes
Ziel einer Quelle für sich. Die Dateien landen unter `<Ziel>/<Name der Quelle>/<relativer Pfad>`. Gesichert wird
inkrementell: Größe und Änderungszeit jeder gesicherten Datei werden je Ziel gespeichert, unveränderte Dateien
übersprungen. Alle `check_interval` Sekunden wird geprüft, ob Quellen fällig sind.

| Job | Beschreibung |
|---|---|
| `op=sources` | Quellen |
| `op=source_save kind name path [exclude] [interval_s] [destination_ids=1,2] [source_id]` | Quelle anlegen bzw. mit `source_id` ändern |
| `op=source_delete source_id` | Quelle löschen |
| `op=destinations` | Ziele |
| `op=destination_save kind name [drive path host share username password] [destination_id]` | Ziel anlegen bzw. ändern |
| `op=destination_delete destination_id` | Ziel löschen |
| `op=run source_id [destination_id]` | Quelle jetzt sichern (alle bzw. ein Ziel) |
| `op=run_due` | alle fälligen Quellen/Ziele sichern (läuft auch automatisch) |
| `op=cancel` | laufendes Backup abbrechen, ausstehende Ziele werden nicht mehr gesichert |
| `op=status` | Status der Quellen und des laufenden Backups |
| `op=runs [source_id]` | Historie der Backups |
| `op=errors source_id` | Fehlerdetails der letzten Läufe (nur im Speicher, seit dem Start) |

### CryptRunner

`nxrunner.system:CryptRunner(key_file='rr.txt')`, Tags `system`, `crypt`, benötigt `cryptography`

Ver- und entschlüsselt Werte und Jobs mit Fernet. Der Schlüssel liegt in `key_file` (erzeugen z.B. mit
`python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())" > rr.txt`).
Ein verschlüsselter Job `{"type": "crypt", "c": "<base64>"}` wird entschlüsselt und auf dem Root-Dispatcher
ausgeführt.

| Job | Beschreibung |
|---|---|
| `c=<base64>` (ohne `op`) | Job entschlüsseln und ausführen |
| `op=encrypt value=text` | Text verschlüsseln, Ergebnis in `value` |
| `op=decrypt c=<base64>` | entschlüsseln, Klartext in `value` |
| `op=encrypt_file data=<base64> filename=x` | Dateiinhalt verschlüsseln, Fernet-Token Base64-kodiert in `value`, `filename=x.enc` |
| `op=decrypt_file data=<base64> filename=x.enc` | Datei (Fernet-Token) entschlüsseln, Inhalt Base64-kodiert in `value`, `filename=x` |
| `op=encrypt_stream_file infile=x [outfile=x.nxc] [overwrite=1]` | Datei auf dem Server streamend verschlüsseln (AES-256-GCM, 1-MiB-Blöcke), Ergebnis `outfile`, `size` |
| `op=decrypt_stream_file infile=x.nxc [outfile=x] [overwrite=1]` | mit `encrypt_stream_file` verschlüsselte Datei entschlüsseln |
| `op=encrypt_job data={...} cjob={...} cjob_key=c` | `data` (oder Felder `data_*`) verschlüsseln, als `cjob[cjob_key]` einsetzen und `cjob` ausführen |

`data` darf auch eine Data-URL (`data:...;base64,...`) sein. In der UI lässt sich eine Datei auswählen, das
Ergebnis wird direkt heruntergeladen. Verschlüsselte Dateien sind kompatibel zu `CryptMixin.encrypt_file`/`decrypt_file`.

Für große Dateien sind `encrypt_stream_file`/`decrypt_stream_file` effizienter: Sie arbeiten direkt auf Pfaden des
Servers, ohne Upload und Base64, und halten immer nur einen 1-MiB-Block im Speicher. Der AES-Schlüssel wird per HKDF
aus dem Fernet-Schlüssel in `key_file` abgeleitet. Das Format (`NXC1`-Header, Blöcke mit Zähler und
Letzter-Block-Flag in der Nonce) erkennt vertauschte, veränderte und abgeschnittene Blöcke. Ausgabe wird erst
nach Erfolg geschrieben (über `<outfile>.part`), bestehende Dateien nur mit `overwrite=1` ersetzt.

Für große Dateien vom eigenen Rechner gibt es in der UI ein Upload-Formular (mit Fortschrittsanzeige). Es
schickt die Datei als Multipart-POST an `/pysys/dispatcher?type=crypt&crypt=stream_upload&mode=encrypt|decrypt`
(Feld `file`). Der Server ver- bzw. entschlüsselt im selben `.nxc`-Format über eine temporäre Datei und liefert das
Ergebnis als Download, bei Fehlern Status 400 mit der Meldung als Text.

**Achtung:** `op=encrypt`, `op=decrypt` und die Datei-Ops sind für jeden nutzbar, der die API erreicht; die
Stream-Ops lesen und schreiben dabei beliebige Pfade, auf die der Runner-Prozess Zugriff hat.

### Smb

`nxrunner.fs:Smb()`, benötigt `smbprotocol`

Zugriff auf SMB-/Windows-Freigaben, z.B. als Backup-Ziel. Der Runner hat keine Jobs, sondern wird aus Python
benutzt. Pfade sind `/share/verzeichnis/datei`, vorher `connect(host, username, password)` aufrufen.

Methoden: `listdir(path)`, `get_contents(path)`, `put_contents(path, contents)`, `makedirs(path)`,
`copy_to_remote(src_path, dst_path, mtime=None)`

---

### LogFoundation

`nxrunner.system:LogFoundation(type='log', logmax=10000, page_size=200)`, Tags `system`, `log`

Nimmt Log-Einträge entgegen und stellt sie dar. Ein Eintrag hat `text`, `created`, `category` und `importance`
(`verbose`, `debug`, `info`, `warning`, `error`, `alert`). Im Speicher bleiben die letzten `logmax` Einträge. Ohne
Angabe wird die `importance` aus dem Text erkannt (z.B. `error`, `warn`, `critical`).

Quellen stehen im Arg `logsources` und werden in der GUI aktiviert oder gestoppt (mit `autostart: true` beim Laden):

```yaml
logsources:
  - type: ssh
    host: mysshhost                    # category ssh-mysshhost
    file: /var/log/apache2/error.log   # tail -F
    sudo: true                         # optional, default false (sudo -n)
  - type: ssh
    host: mysshhost
    cmd: pm2 logs 2
  - type: mqtt                         # benötigt paho-mqtt, JSON {text, importance, category} wird gelesen
    host: 127.0.0.1                    # category mqtt-127.0.0.1
    topic: logs/#
  - type: cmd
    cmd: journalctl -f                 # category cmd-journalctl
```

Optional je Quelle: `category`, `importance` (fest), `autostart`. SSH läuft mit BatchMode (Schlüssel/Agent nötig).

| Job | Beschreibung |
|---|---|
| `op=log text [category] [importance]` | Eintrag hinzufügen |
| `op=entries [category] [importance] [q] [limit=100]` | Einträge, neueste zuerst; `importance` = Mindeststufe |
| `op=clear` | Einträge im Speicher löschen |
| `op=sources` | Logquellen mit Status |
| `op=source_start id` / `op=source_stop id` | Logquelle starten/stoppen (`id` = Position in `logsources`) |

Events: `on_info` (importance `info`), `on_error` (importance `error`), `on_alert` (importance `alert`), mit den Werten des Eintrags.

Variablen: `logmax`, `page_size`

## Datenbanken

### MongoDB

`nxrunner.db.mongo:MongoDB(connection_url=None, args=None)`, benötigt `pymongo`

Ohne `connection_url` wird das Arg `mongo_url` benutzt (Standard `mongodb://localhost:27017/`). Ein Ticker führt
periodisch die Jobs aus der Collection `nweb.jobs` aus (Intervall Arg `mongo_job_cron`, Standard 623 s).

| Job | Beschreibung |
|---|---|
| `op=insert_one db=main collection=log row=...` | Dokument einfügen; statt `row` auch `row_<feld>=...` oder die übrigen Werte des Jobs |
| `op=find db collection [q={...}]` | Dokumente suchen |
| `op=jobs` | Jobs aus `nweb.jobs` jetzt ausführen |
| `op=collect_files path=/glob/* [db=nweb] [collection=files]` | Dateien zu `path` (Glob) als Dokumente speichern |
| `op=set_ticker value=600` | Intervall des Tickers in Sekunden |
| `op=create_ticker` | Ticker neu starten |

Variablen: `tick_count`

### DbUi

`nxrunner.db.nweb:DbUi(db, type='db')`, nicht registriert

Oberfläche für SQL-Abfragen auf einer nweb-Datenbank. `db` ist ein `DB`-Objekt, der Runner wird daher im Code
erzeugt.

| Job | Beschreibung |
|---|---|
| `op=sql sql="select ..."` | liefert die Zeilen als `rows` |

### NWebDir

`nxrunner.nweb:NWebDir(path, group=None, instance=None)`

Verzeichnis auf dem Server mit Auswahl einer nweb-Gruppe und eines ImageExecutors dieser Instanz. Ist eine Gruppe
festgelegt, zeigt die Dateiliste, ob es dort ein Dokument mit dem Dateinamen (ohne Endung) gibt. Dateien mit
`_id_<id>` im Namen werden über die id zugeordnet.

| Job | Beschreibung |
|---|---|
| `op=files` | Dateien im Verzeichnis (`name`, `size`, `mtime`) |
| `op=image_executors` | geladene ImageExecutoren des Dispatchers (`type`, `cls`) |
| `op=set_group group_id=...` | Gruppe festlegen, leer = keine Gruppe |
| `op=name_ids` | an Dateien mit passendem Dokument `_id_<id>` anhängen (`a.jpg` → `a_id_42.jpg`) |

Variablen: `file_count`

---

## Geräte und Hardware

### DashboardCYD

`nxrunner.devices:DashboardCYD(type='dashboard_cyd', host=None, items=None, file=None, interval=5000, db=False,
push_interval=10, keepalive=60, timeout=3, title=None, metrics=None)`, benötigt `requests`

Ein Dashboard (`nwebclient.runner:Dashboard`), das seine Werte zusätzlich an ein CYD (Cheap Yellow Display,
ESP32 + LVGL) sendet. Alle Einträge werden per `PUT /api/metrics` als Kacheln gesendet, in derselben Reihenfolge.
Gesendet wird alle `push_interval` Sekunden, wenn sich etwas geändert hat, sonst spätestens alle `keepalive`
Sekunden.

```
dashboard_cyd: nxrunner.devices:DashboardCYD(items=["pin1.state"])         -> sendet an dashboard_cyd.local
dashboard_cyd: nxrunner.devices:DashboardCYD(host="192.168.1.42", items=["pin1.state"])
dashboard_cyd: nxrunner.devices:DashboardCYD(db=True, title="Labor",
                   metrics={"pin1.state": {"unit": "°C", "min": 0, "max": 40, "color": "#4CAF50"}})
```

- `host`: IP oder Name des CYD, ohne Angabe `<type>.local`
- `metrics`: Optionen je Eintrag (Schlüssel ist das Label, z.B. `pin1.state`): `label`, `unit`, `color`, `min`,
  `max`, `decimals`, `wide`

Das CYD meldet sich nach dem WLAN-Connect per UDP-Broadcast `{"type": "dashboard_cyd", "op": "connect", "ip": ...}`.
Heißt der Runner wie dieser type und leitet ein UDP-Empfänger die Broadcasts an den Dispatcher weiter, wird die
IP automatisch übernommen.

| Job | Beschreibung |
|---|---|
| `op=push` | jetzt senden |
| `op=connect ip=...` (oder `host=...`) | Adresse setzen und senden |
| `op=info` | `/api/info` des Geräts |
| `op=add_var var_type var_name` | Variable hinzufügen (vom Dashboard geerbt) |
| `op=add_event event_type event_name [event_key]` | Event-Wert hinzufügen |
| `op=add_job job_type job_op [job_key]` | Job-Ergebnis hinzufügen |
| `op=run_item index` / `op=remove_item index` | Job-Eintrag ausführen / Eintrag entfernen |
| `op=get_values` | aktuelle Werte aller Einträge |

Variablen: `host`, `last_push`, `last_error`

### EspM5

`nxrunner.devices.esp_m5:EspM5(type='m5_multi', host=None, timeout=3, update_interval=None)`, benötigt `requests`

M5StickS3 mit der Firmware [esp_m5_multi](../../esp_m5_multi/README.md). Es ist immer genau ein Modul aktiv
(Wage, IR Sniffer, Tail RS485, Joystick2, Button, AS5600). Die Seite zeigt die Werte des aktiven Moduls mit seinen
Aktionen, die Modulwahl und die Systemwerte (Akku, WLAN, Laufzeit). Ohne `host` wird `<type>.local` verwendet,
der Standard-Name der Firmware ist `m5_multi`.

```
m5_multi: nxrunner.devices.esp_m5:EspM5()
m5_multi: nxrunner.devices.esp_m5:EspM5(host="192.168.1.42")
m5_multi: nxrunner.devices.esp_m5:EspM5(update_interval=2)
```

| Job | Beschreibung |
|---|---|
| `op=update` | Variablen einmalig aus `/api/status` aktualisieren |
| `op=start_updates [interval=...]` | periodische Aktualisierung der Variablen starten (Sekunden, Standard 5) |
| `op=stop_updates` | periodische Aktualisierung stoppen |
| `op=get_status` | `/api/status`: System und unter `data` die Werte des aktiven Moduls |
| `op=get_rotation` | AS5600: `rpm`, `angle`, `revolutions`, `magnet`, ... |
| `op=get_weight` | Wage: `weight` in g |
| `op=get_joystick` | Joystick2: `x`, `y`, `button` |
| `op=get_log` | IR Sniffer / Tail RS485: empfangene Zeilen |
| `op=run_action a=... [text=...]` | Aktion des aktiven Moduls, z.B. `reset`, `tare`, `send` |
| `op=set_module id=...` | Modul wechseln (`scale`, `ir`, `rs485`, `joy`, `btn`, `as5600`), das Gerät startet neu |
| `op=restart_device` | Neustart |
| `op=i2c_scan` | I2C-Scan am Port A |
| `op=connect ip=...` | Adresse setzen |

Die `get_*`-Jobs für ein Modul schlagen fehl, wenn gerade ein anderes Modul aktiv ist.

Variablen: `host`, `module`, `battery`, `rpm`, `angle`, `revolutions`, `magnet` (AS5600), `weight_g` (Wage),
`joy_x`, `joy_y`, `joy_button` (Joystick2), `btn_count` (Button), `ir_count` (IR Sniffer), `last_update`,
`last_error`, `update_interval`. Aktualisiert werden sie von `op=update`, `op=get_status`, beim Aufruf der Seite
und, wenn eingeschaltet (`update_interval` im Konstruktor oder `op=start_updates`), periodisch in einem Thread.
Werte inaktiver Module sind `None`, Änderungen lösen `change_<var>`-Events aus. `setvar update_interval` ändert
das Intervall eines laufenden Threads.

### NimbotB1

`nxrunner.devices.nimbot:NimbotB1(address=None, channel=1, width_mm=50, height_mm=30, density=3,
transport='auto', args={})`, benötigt `pillow`, `bleak`

Etikettendrucker Niimbot B1 per Bluetooth. Der Druckkopf ist 384 px (48 mm bei 203 dpi) breit, Bilder werden bei
Bedarf skaliert. Ein Etikett mit 50x30 mm entspricht etwa 384x240 px. `transport`: `auto` (RFCOMM, bei Fehler
BLE), `rfcomm` oder `ble`. Die Parameter lassen sich auch über die Args `nimbot_address`, `nimbot_channel`,
`nimbot_transport`, `nimbot_width_mm`, `nimbot_height_mm` und `nimbot_density` setzen.

| Job | Beschreibung |
|---|---|
| `op=print_text text=... [font_size] [label]` | Text drucken |
| `op=print_image file=/pfad.png [label]` | Bild aus einer Datei drucken |
| `op=print_image image=... [label]` | Bild als URL, Data-URL oder Base64 drucken |
| `op=info` | Akku, Seriennummer, Software- und Hardware-Version |

Druckoptionen für beide `print_*`: `[quantity=1] [density] [rotate=0]`. Dazu kommen die Bluetooth-Jobs der
[Basisklasse](#bluetoothdevice-basisklasse).

```python
from nxrunner.devices.nimbot import NimbotB1
p = NimbotB1(address='AA:BB:CC:DD:EE:FF')
p.print_text("Hallo Welt")
```

### BluetoothDevice (Basisklasse)

`nxrunner.devices.bluetooth:BluetoothDevice(type, address=None, channel=1, transport='auto')`, benötigt `bleak`

Basis für Runner, die ein Gerät per Bluetooth ansprechen: Verbindung per RFCOMM oder BLE, Suchen und Koppeln per
`bluetoothctl`, inklusive Oberfläche (`part_install`).

```python
class MyDevice(BluetoothDevice):
    BLE_CHARACTERISTIC = '...'

    def __init__(self, address=None):
        super().__init__('my_device', address)
```

| Job | Beschreibung |
|---|---|
| `op=set_address address=AA:BB:...` | Adresse des Geräts setzen |
| `op=bt_power` | Bluetooth einschalten |
| `op=bt_scan [duration=10]` | Geräte suchen |
| `op=bt_pair address=...` | koppeln |
| `op=bt_device_info address=...` | Infos zum Gerät |
| `op=bt_disconnect address=...` | Verbindung trennen |
| `op=bt_remove address=...` | Kopplung entfernen |

### JoystickM5

`nxrunner.hw.i2c:JoystickM5()`, type `joystick`, benötigt `smbus2`

M5Stack Joystick 2 (Unit, I2C-Adresse `0x63` an Bus 1): Achsen, Taster und RGB-LED.

| Job | Beschreibung |
|---|---|
| `op=read` | X/Y (8 und 16 Bit), Taster (0 = gedrückt), Firmware, Adresse |
| `op=rgb r g b` | Farbe der LED setzen |
| `op=setaction jobdef x_var` | alle 0,5 s einen Job mit dem X-Wert in `x_var` ausführen |

### FS3000

`nxrunner.hw.i2c:FS3000(bus=1, range="1005")`, type `fs3000`, benötigt `smbus2`

Renesas FS3000 Luftstromsensor (I2C-Adresse `0x28`). Varianten `1005` (0 - 7,23 m/s) und `1015` (0 - 15 m/s).

| Job | Beschreibung |
|---|---|
| `op=read [samples=5]` | Geschwindigkeit `mps`, `kmh`, `mph` und Rohwert `raw`, gemittelt |
| `op=set_range range` | Kennlinie `1005` oder `1015` wählen |
| `op=setaction jobdef var` | alle 0,5 s einen Job mit der Geschwindigkeit (m/s) in `var` ausführen |

Seite `page_flow`: Vollbild-Anzeige nur mit dem Flow-Wert (auch mobil), aktualisiert sich alle 0,5 s per SSE (`page_flow_stream`, Ereignisse `flow` und `error_msg`). Gemessen wird nur, solange eine Anzeige verbunden ist.

### WaveshareLoRaWanHat

`nxrunner.hw.hats:WaveshareLoRaWanHat(region=None, gps=True, setup=True, setup_boot=True, restart=True, cs=21, irq=16, busy=20, reset=18, ant_sw=6, spidev="spidev0.0", gps_port=None, bot=True, bot_type="mb", bot_args=None, tx_power=10)`, type `lora_hat`, benötigt `meshtastic` und den Dienst `meshtasticd`

Betreibt den Waveshare SX1262 LoRaWAN/GNSS HAT am Raspberry Pi mit Meshtastic (Linux Native, `meshtasticd`).
Beim Laden wird eingerichtet und geprüft, jeder Schritt wird mit einer erklärenden Meldung geloggt:

- `config.txt`: `dtparam=spi=on`, `dtoverlay=spi0-0cs`, `enable_uart=1`, auf dem Pi 5 zusätzlich `dtoverlay=uart0` (danach Neustart nötig)
- `/etc/meshtasticd/config.d/waveshare-lorawan-hat.yaml`: SX1262, `DIO2_AS_RF_SWITCH`, Pins CS 21, IRQ 16, Busy 20, Reset 18, `SX126X_ANT_SW` 6 (BCM, wie `lora-waveshare-sxxx.yaml` von Meshtastic), GNSS an `/dev/ttyS0` (Pi 5: `/dev/ttyAMA0`)
- Dienst `meshtasticd` aktivieren, bei geänderter Konfiguration neu starten
- Region (Arg `region`, z.B. `EU_868`) setzen, solange am Knoten `UNSET` steht
- `MeshtasticBot(host="localhost", **bot_args)` als Runner `bot_type` anlegen, sobald die API erreichbar ist und keine Prüfung fehlschlägt (ein schon konfigurierter Bot wird nicht doppelt angelegt, `bot=False` schaltet das ab)
- Prüfungen: Linux, Raspberry Pi, config.txt, SPI, GPIO, GNSS/serielle Konsole, meshtasticd, HAT-Konfiguration, Konflikte, Dienst, API `localhost:4403`, Python-Modul

Ohne root wird `sudo -n` verwendet. Nachrichten senden/empfangen übernimmt der `MeshtasticBot` (siehe `bot`, `op=create_bot`).

| Job | Beschreibung |
|---|---|
| `op=check` | alle Prüfungen ausführen |
| `op=setup` | Konfiguration (erneut) einrichten |
| `op=restart` | `meshtasticd` neu starten |
| `op=set_region region` | LoRa-Region setzen |
| `op=node_info` | Knoten-ID, Name und Region über die API |
| `op=journal [lines=50]` | letzte Log-Zeilen von `meshtasticd` |
| `op=set_lora [tx_power] [modem_preset] [hop_limit] [region]` | LoRa-Einstellungen setzen, leere Werte bleiben (Knoten startet neu) |
| `op=set_owner long_name short_name` | Namen des Knotens setzen |
| `op=create_bot` | `MeshtasticBot(host="localhost")` als Runner `bot_type` anlegen, wenn der HAT bereit ist |
| `op=install_meshtasticd [channel=beta]` | Paketquelle `network:Meshtastic:beta` (OBS, `Debian_12/13` bzw. `Raspbian_12/13` für 32-Bit) eintragen, `meshtasticd` per apt installieren und einrichten (Hintergrund) |
| `op=install_python_module` | Python-Modul `meshtastic` per pip installieren (Hintergrund) |
| `op=setup_boot` | SPI/UART-Zeilen in `config.txt` eintragen |
| `op=serial_console` | serielle Linux-Konsole abschalten, UART für GNSS aktivieren (`raspi-config nonint`) |
| `op=reboot` | Raspberry Pi neu starten |

Navigation: Übersicht, Einstellungen (Sendeleistung, Modem-Preset, Hop-Limit, Region, Name und kurze Test-Erkenntnisse), Meldungen, Konfiguration, MeshtasticBot. Beim Laden wird `tx_power` (Standard 10 dBm) gesetzt, solange der Knoten auf Maximum steht: mit 22 dBm kamen lange Pakete (NodeInfo, 120 Byte) nicht an. Der Runner nutzt die TCP-Verbindung des MeshtasticBot, weil meshtasticd nur einen Client erlaubt.

Die Seite zeigt je Prüfung in der Spalte „Abhilfe“ einen Button mit der passenden Operation (z.B. „meshtasticd installieren“, „Dienst starten“, „Pi neu starten“).

### ElrsDisplay

`nxrunner.hw.elrs:ElrsDisplay(args={})`

Zeigt die Kanalwerte (1-11) eines ExpressLRS-Empfängers an und löst über Bindings Jobs aus. Ein Binding verbindet
Kanal und Modus (`PWM_H`, `PWM_L`, `PWM_F`, `DIR_H`, `DIR_L`) mit dem Wert `value_name` in `job_data`. Bindings
lassen sich vorab über das Arg `elrs_bindings` festlegen.

| Job | Beschreibung |
|---|---|
| `op=fetch ip=...` | Kanalwerte einmal vom ESP lesen (`http://ip/val`) |
| `op=auto_fetch ip=...` | Kanalwerte periodisch lesen |
| `op=bind_esp_motor ip=... [channel=2]` | Kanal periodisch auf einen Motor des ESP übertragen |
| `op=binding channel mode value_name job_data` | Binding anlegen |
| `op=process_line value=channel1=...` | Kanalwerte aus einem Query-String setzen |
| `op=stop_thread thread_name=...` | Hintergrund-Thread beenden |
| `channel1=... channel2=...` (ohne `op`) | Kanalwerte direkt setzen |
| `page=stream` | Kanalwerte als Server-Sent-Events |

---

## Sonstige

### Convert (audio_convert)

`nxrunner.audio:Convert()`, benötigt `pydub` und ffmpeg

| Job | Beschreibung |
|---|---|
| `op=tomp3 infile=/pfad/in.wav outfile=/pfad/out.mp3` | WAV nach MP3 konvertieren |

### PiHoleApi

`nxrunner.apis:PiHoleApi(url='http://127.0.0.1:7101/', password=None)`, benötigt `pihole6api`

Zeigt die Statistik eines Pi-hole 6 auf der Seite des Runners an
([pihole6api](https://github.com/sbarbett/pihole6api)). Keine Jobs.

### Trello

`nxrunner.apis:Trello(api_key, token, args={})`, benötigt `py-trello`

Zeigt die Boards eines Trello-Kontos auf der Seite des Runners an. Keine Jobs.

### WebsiteController

`nxrunner.web:WebsiteController(type='website', port=7011, host='127.0.0.1', timeout=10)`, benötigt `flask`

Steuert eine Webseite im Browser. Der Runner startet einen eigenen Webserver auf `port`, unter
`http://<host>:7011/website.user.js` liegt ein Userscript für Tampermonkey/Violentmonkey. Es läuft in jedem Tab,
meldet sich per Long-Polling beim Server und führt dessen Befehle in der Seite aus. Ohne Angabe von `client` geht ein
Befehl an den zuletzt aktiven Tab.

Die Seite des Runners hat zwei Bereiche:

- **CSS-Selektor**: Treffer mit Tag, Attributen und Text anzeigen, in der Seite markieren
- **Strukturierte Daten**: Basis-Selektor (je Treffer eine Zeile) und Felder (Name, Selektor relativ zum
  Basis-Element, Attribut). Die Werte erscheinen als editierbare Tabelle, geänderte Zellen werden zurück in die Seite
  geschrieben (bei Eingabefeldern mit `input`/`change`-Events).
- **Tab öffnen**: Seite für den ausgewählten Tab (`part_tab`) mit einem Eingabefeld für JavaScript. Der Code läuft
  im Tab, angezeigt wird der Wert der letzten Anweisung (Elemente wie bei `query`, Promises werden abgewartet).

| Job | Beschreibung |
|---|---|
| `op=clients` | verbundene Tabs |
| `op=query selector=... [client=...] [limit=200]` | Elemente zum CSS-Selektor |
| `op=highlight selector=...` | Elemente markieren, leer = Markierung entfernen |
| `op=extract base=... fields=[...]` | `columns` und `rows`, je Basis-Element eine Zeile |
| `op=apply base=... fields=[...] changes=[...]` | Werte in die Seite schreiben |
| `op=eval_js code=...` | JavaScript im Tab ausführen, `value` = Ergebnis der letzten Anweisung |
| `op=click selector=... [index=0]` | Element klicken |
| `op=restart_server` | Webserver neu starten |

`fields`: `[{"name": "preis", "selector": ".price", "attr": ""}]`, `selector` leer = Basis-Element, sonst der erste
Treffer im Basis-Element. Mit Index am Ende wird der n-te Treffer gewählt: `input[1]` = zweites `input`, `input[-1]` =
letztes, `[0]` = erstes Kind. `attr` leer =
Text bzw. `value` bei Eingabefeldern, sonst `html`, `text` oder ein Attribut wie `href`.
`changes`: `[{"row": 0, "field": "preis", "value": "1.50"}]`

Der Server ist standardmäßig nur lokal erreichbar (`host='127.0.0.1'`). Für Zugriff aus dem Netz oder aus einem
Docker-Container heraus `host="0.0.0.0"` setzen; der Server hat keine Anmeldung und kann JavaScript in den
verbundenen Tabs ausführen.

Variablen: `port`, `host`, `timeout`

---

### Deployments

`nxrunner.projects:Deployments(type='deployments', ssh='ssh', connect_timeout=5, timeout=60, update_timeout=600, send_to=None, name=None, keys=None)`

Git-Checkouts auf entfernten Rechnern. Die Deployments stehen im Arg `deployment` (ein Eintrag oder eine Liste):

```yaml
deployment:
  - sshhost: raspi5
    path: /home/pi/nwebclient
    update_cmd: pip install -e .     # str oder Liste, optional
  - sshhost: handy
    path: /data/app
    mobile: true                     # nicht immer online
```

Name eines Deployments: `<sshhost>-<letzter Bestandteil von path>`, z.B. `raspi5-nwebclient`. SSH läuft mit
`BatchMode=yes` (Schlüssel oder Agent nötig). Die Prüfung macht `git fetch origin` und vergleicht `HEAD` mit dem
Upstream-Branch. Der Status wird, wenn vorhanden, in der nweb-Persistence (Setting `deployments.status.<name>`)
gespeichert; für offline Geräte (v.a. `mobile`) zeigt das Grid den letzten bekannten Stand mit „offline“.

Die Seite **Hosts** zeigt je SSH-Host der Deployments die Ausgaben der Befehle aus dem Arg `hostinfo`
(alle Befehle in einem SSH-Aufruf je Host). Die Hosts stehen in der Tabelle `deployment_hosts` der
nweb-Persistence (ohne Persistence nur im Speicher); die Werte werden dort mit Zeitstempel gespeichert und
bleiben sichtbar, wenn der Host offline ist (Tooltip „Stand …“ je Wert):

```yaml
hostinfo:
  os_issue: cat /etc/issue
  python_version: python -V
  df: df -h / | tail -n 1
```

| Job | Beschreibung |
|---|---|
| `op=list` | Deployments mit letztem bekanntem Status |
| `op=check [name]` | ein bzw. alle Deployments mit origin vergleichen |
| `op=update name` | `git pull` und danach `update_cmd` im Verzeichnis `path` ausführen, anschließend prüfen |
| `op=hostinfo [host]` | Host-Infos (Arg `hostinfo`) eines bzw. aller SSH-Hosts abfragen und speichern |
| `op=send [url] [host] [ssh] [remote_type]` | Diesen Rechner bei der Deployments-Instanz unter `url` (Standard `send_to`) als mobilen Host eintragen |
| `op=add_host host [ssh] [mobile] [values]` | Host in `deployment_hosts` eintragen/aktualisieren (Gegenstück zu `send`), `values` = JSON der Host-Infos |
| `op=hostinfo_cmds` | Befehle aus dem Arg `hostinfo` (von `send` der anderen Instanz abgefragt) |
| `op=remove_host host` | Eingetragenen Host entfernen |

Neben den SSH-Hosts der Deployments zeigt die Seite **Hosts** die per `send` eingetragenen Rechner (Badge
„gesendet“, SSH-Ziel `<benutzer>@<IP>`). Mit `send_to='http://server:7070/'` sendet sich der Runner 2 s nach dem
Start selbst, z.B. als Runner unter `networks` des nxbot-NetworkBot, sobald das Heimnetz verbunden ist.

`send` trägt den Rechner unter `name` ein (Standard: nxname, `nx.get_name()`). Dabei werden die Befehle aus dem
Arg `hostinfo` des Ziels (ohne Antwort: die eigenen) lokal ausgeführt und die Werte (z.B. `python_version`)
mitgesendet. Gibt es beim Ziel schon einen Host mit dem Namen, werden seine Werte aktualisiert (nicht gesendete
bleiben); SSH-Ziel und „mobil“ ändern sich nur bei per `send` eingetragenen Hosts, nicht bei Hosts aus `deployment`.

`keys` (`{name: befehl}`, dict oder JSON) sind zusätzliche Werte, die `send` lokal ermittelt und mitsendet,
auch wenn das Ziel sie nicht in `hostinfo` hat:

```
deployments: nxrunner.projects:Deployments(send_to='http://server:7070/', name='handy', keys={'kernel': 'uname -r', 'uptime': 'uptime -p'})
```

Werte ohne Spalte auf der Seite **Hosts** zeigt die **Detailseite** des Hosts (Link auf den Hostnamen,
`?type=deployments&deployments=host&host=<name>`): SSH-Ziel, Herkunft, online/offline, alle gespeicherten
Werte mit Befehl und Stand, die Deployments des Hosts sowie Abfragen/Entfernen.

---

### GitlabAgentRunner

`nxrunner.projects.gitlab:GitlabAgentRunner(type='gitlab_agent', token=None, project=None, url=None, account=None,
path='.', runner='', interval=None, start=True)`, Tags `agent`, `gitlab`

Prüft alle `interval` Sekunden (Standard 3700) die offenen Issues mit den Labels `Agent` und `TODO`, setzt
`TODO` → `Doing` und ruft beim Runner `runner` (leer: erster gefundener) `do_issue(name, task_text, path, wait=False)`
auf, z.B. `nxml.agents:OpenCodeAgent`. Ist das Issue fertig, wird der Log in mehreren Kommentaren ins Issue
geschrieben und `Doing` → `Done` gesetzt. Ohne `token`/`project` zeigt die Startseite eine Anleitung zur Einrichtung.

```
gitlab_agent: nxrunner.projects.gitlab:GitlabAgentRunner(token="glpat-...", project="gruppe/repo", path="/pfad/zum/repo")
```

| Job | Beschreibung |
|---|---|
| `op=gitlab_agent action=start [runner]` | periodische Prüfung starten |
| `op=gitlab_agent action=stop` | periodische Prüfung beenden |
| `op=gitlab_agent action=do_issues [runner]` | einmalig Issues abrufen und starten |
| `op=agent_status` | aktiv, Runner, laufende Issues, Log |

## Infrastruktur

### RemoteRunner

`nxrunner.jobstore:RemoteRunner(type='remote_runner', target='', store='mongodb', runners='', poll_interval=10,
timeout=6000, max_results=200)`, Tag `remote`

Bedient die Runner einer anderen Instanz `target` über einen Job-Speicher (`store`, ein Runner mit `JobStoreMixin`,
z.B. `nweb_jobs`, MongoDB oder zum Testen `DirectJobStore`). Jobs gehen verschlüsselt (`cenqueue`, CryptRunner
`crypt` nötig) in den Speicher, ein Thread holt die Ergebnisse per guid ab (`RemoteJobMixin`).

```
remote: nxrunner.jobstore:RemoteRunner(target="pi4", store="nweb_jobs")
remote: nxrunner.jobstore:RemoteRunner(target="local", store="store", poll_interval=1)   # mit DirectJobStore
```

- **Runner**: „Runner abrufen“ fragt `{type: list_runners}` (per Spec registrierte Runner) und je Runner
  `op=get_signatures` ab. Runner, die `list_runners` nicht liefert, lassen sich mit `runners="a,b"` ergänzen. Je
  Runner gibt es ein aufklappbares Feld mit seinen Signaturen; „Ausführen“ öffnet ein Formular für die Parameter
  (Standardwerte vorbelegt, leere Felder werden nicht gesendet), „Senden“ stellt den Job in den Speicher.
- **Ergebnisse**: gesendete Jobs mit Status (wartet, ok, Fehler, Timeout), Dauer und Meldung; je Job eine Seite mit
  Job und Ergebnis, „Erneut“ sendet ihn noch einmal. Die Seite lädt neu, solange Antworten ausstehen. Gehalten
  werden höchstens `max_results` Jobs (nur im Speicher).

| Job | Beschreibung |
|---|---|
| `op=refresh` | Runner und Signaturen der Ziel-Instanz abrufen |
| `op=runners` | bekannte Runner mit Signaturen |
| `op=run jobdef={...}` | Job (mit `type`) an die Ziel-Instanz senden, liefert `guid` |
| `op=results` | gesendete Jobs mit Status und Ergebnis |
| `op=result guid` | ein Job mit Ergebnis |
| `op=clear_results [guid]` | ein bzw. alle abgeschlossenen Ergebnisse entfernen |

Variablen: `target`, `store`, `max_results`


### NxRunner (Dispatcher)

`nxrunner.ui:NxRunner(**kwargs)`, gestartet mit `python -m nxrunner`

Der Dispatcher von nxrunner (ein `AutoDispatcher`) mit der Oberfläche `/pysys/ui` für Runner-Seiten und die
Registry.

| Job | Beschreibung |
|---|---|
| `op=registry [refresh]` | installierte Runner (Entry-Points `nweb_runner`) mit Status |
| `op=registry_load name [runner_type] [arg_<param>=...]` | Runner aus der Registry laden |
| `op=registry_install name [runner_type] [directory] [overwrite] [preview] [arg_<param>=...]` | Config `<directory>/<runner_type>.yml` schreiben und Runner laden |
| `op=registry_pip name` | fehlende `MODULES` per pip installieren |
| `op=registry_docker name [runner_type] [packages] [mounts] [ports] [arg_<param>=...]` | Runner in einem Docker-Container laden |

### DockerProxy

`nxrunner.dockerproxy:DockerProxy(type, entry, spec, packages, mounts=(), ports=(), ctor_args=None, start=True)`,
benötigt `docker`

Führt einen Runner in einem Docker-Container aus, z.B. wenn ihm lokal Module fehlen. Wird von
`op=registry_docker` bzw. „In Docker laden“ in der Registry erzeugt.

1. Image `nxrunner-<entry>` bauen, falls es fehlt: `python:3.12-slim` plus `pip install` der angegebenen Pakete
2. Container starten: Port 7070 des Containers auf einen freien Port von `127.0.0.1`, zusätzliche Ports und
   Mounts wie angegeben, Konstruktor-Parameter per Umgebungsvariable `NX_RUNNER_ARGS`
3. Alle Jobs, auch die Seiten der Oberfläche, per HTTP an den Container weiterleiten

Die Container laufen nur, solange nxrunner läuft.

| Job | Beschreibung |
|---|---|
| `op=docker_status` | Status des Containers |
| `op=docker_start` / `docker_stop` / `docker_restart` | Container steuern |
| `op=docker_rebuild` | Image neu bauen und starten |
| `op=docker_logs` | Log des Containers |
| alle anderen | gehen an den Runner im Container |


# See also

 - [RunnerBaseOps](RunnerOps.md)