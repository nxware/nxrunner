# NetworkRS485 – Rahmenformat und Protokoll

IP über 2-Draht-RS-485 (halbduplex). Dieses Format sprechen alle Implementierungen byte-gleich:

| Implementierung | Datei | Rollen |
|-----------------|-------|--------|
| nxrunner (Python, Referenz) | `nxrunner/network/rs485_proto.py`, Runner `nxrunner/network/rs485.py` | edge, client |
| DroidSerialNetwork (Android, Kotlin) | `app/src/main/java/.../proto/Frame.kt`, `ArqLink.kt`, `Bus.kt` | client |
| esp_m5_rs485 (M5StickS3, C++) | `src/rs485_proto.h` | edge, client |
| nx (Rust, Runner `rustnx:NetworkOverRS485`) | `crates/rs485/src/proto.rs`, `lib.rs` | edge, client |

## Bus-Zugriff

Auf einem RS-485-Paar darf immer nur ein Teilnehmer senden, deshalb gibt es Master und Slave:

- **Master** = edge, Adresse `1`. Nur er beginnt einen Turn. Er sendet an einen Slave bis zu `window` Rahmen
  (unbestätigte Fragmente oder einen leeren Rahmen) und setzt im letzten Rahmen das Flag `END`.
- **Slave** = client, Adresse `2`–`254`. Er antwortet nur auf einen Rahmen mit `END` an seine Adresse, nach der
  Umschaltpause `guard`, ebenfalls mit bis zu `window` Rahmen und `END` im letzten.
- Danach fragt der Master den nächsten Slave aus seiner Liste ab (`clients="2,3"`). Ohne Daten wartet er
  `idle_poll` (20–50 ms) und fragt erneut.
- Antwortet ein Slave nicht, endet der Turn nach `reply` (80 ms) plus der Sendezeit der eigenen Rahmen.

```
Master ── [DATA][DATA][DATA|END] ──────────────────────────────▶ Slave 2
Master ◀─────────────────────────── guard ── [DATA][EMPTY|END] ── Slave 2
Master ── guard ── [EMPTY|END] ────────────────────────────────▶ Slave 3
...
```

Zeiten aus der Baudrate (`BusTiming`), mit `char = 10 / baud` Sekunden (8N1):

| Name | Wert | Bedeutung |
|------|------|-----------|
| guard | max(2 ms, 4 × char) | Pause vor dem Senden, damit der Transceiver der Gegenseite auf Empfang schaltet |
| reply | 80 ms | Wartezeit auf die erste Antwort (zuzüglich Sendezeit der eigenen Rahmen) |
| gap | max(20 ms, 40 × char) | Stille nach den letzten Bytes beendet einen Turn auch ohne `END` |

## Rahmen

Auf der Leitung: `COBS(body) 0x00`. Das Byte `0x00` kommt nur als Trenner vor.

```
body = dst | src | flags | sess | seq | base | ack | sack | payload | crc32
       1     1     1       1      2     2      2     4      0..240    4      Bytes
```

Alle Mehrbyte-Werte sind **big-endian**. Kopf ohne Payload: 14 Byte, Overhead je Rahmen mit COBS und Trenner etwa
20 Byte.

| Feld | Größe | Bedeutung |
|------|-------|-----------|
| `dst` | 1 | Zieladresse (1 = Master) |
| `src` | 1 | Absenderadresse |
| `flags` | 1 | Bitfeld, siehe unten |
| `sess` | 1 | Sitzungskennung des Senders (zufällig 1–255 je Start). Ändert sie sich, setzt der Empfänger seinen Empfangszustand für diese Gegenstelle zurück |
| `seq` | 2 | Folgenummer des Fragments (mod 2^16). Bei leeren Rahmen die nächste freie Nummer, ohne Bedeutung |
| `base` | 2 | älteste noch unbestätigte Folgenummer des Senders. Liegt sie vor dem erwarteten Wert des Empfängers, hat der Sender Pakete verworfen und der Empfänger springt vor |
| `ack` | 2 | kumulative Bestätigung: nächste erwartete Folgenummer der Gegenrichtung (alle davor sind angekommen) |
| `sack` | 4 | selektive Bestätigung: Bit `i` gesetzt = Fragment `ack + 1 + i` ist schon angekommen |
| `payload` | 0–240 | Fragment eines IPv4-Pakets |
| `crc32` | 4 | CRC-32 wie `zlib.crc32` (Polynom 0xEDB88320, Start/Ende invertiert) über alle Bytes von `dst` bis zum Ende der Payload |

### flags

| Bit | Wert | Name | Bedeutung |
|-----|------|------|-----------|
| 0 | 1 | `DATA` | Rahmen trägt ein Fragment (`seq` gültig) |
| 1 | 2 | `FIRST` | erstes Fragment eines IP-Pakets |
| 2 | 4 | `LAST` | letztes Fragment eines IP-Pakets (`FIRST|LAST` = Paket in einem Fragment) |
| 3 | 8 | `END` | letzter Rahmen des Turns, die Gegenseite darf jetzt senden |
| 4 | 16 | `NXESP` | Fragment gehört zu einer NxEsp-Befehlszeile statt zu einem IP-Paket, siehe [NxEsp-Befehle](#nxesp-befehle) |
| 5–7 | 32, 64, 128 | – | frei, beim Senden 0. Alle Implementierungen ignorieren unbekannte Bits |

Neue Flags in Bit 5–7 sind abwärtskompatibel, solange ein Teilnehmer, der sie nicht kennt, den Rahmen wie bisher
verarbeiten darf (Hinweise, Prioritäten, Zusatzinfos in Rahmen ohne `DATA`). Ändert ein Flag die Bedeutung der
Payload (z.B. Kompression), braucht es eine Versionsabsprache, etwa ein reserviertes Bit „erweiterter Kopf folgt“.

Ein Rahmen ohne `DATA` ist ein reiner Bestätigungs- bzw. Abfragerahmen (Payload leer). `ack`, `sack` und `base`
stehen in **jedem** Rahmen, auch in Datenrahmen.

### COBS

Consistent Overhead Byte Stuffing: der Body wird an jedem `0x00` in Blöcke zerlegt, jeder Block bekommt vorne ein
Längenbyte (Abstand zum nächsten Null-Byte, `0xFF` = 254 Bytes ohne Null). So enthält der kodierte Rahmen keine
Null-Bytes, und nach einem Übertragungsfehler synchronisiert sich der Empfänger am nächsten `0x00` sofort wieder.
Rahmen mit COBS- oder CRC-Fehler werden verworfen und gezählt (Fehlerquote in den Oberflächen).

## Fragmentierung und Wiederholung

- Ein IP-Paket (bis 65535 Byte, MTU des Interfaces typisch 1500) wird in Fragmente von `frag` Byte zerlegt.
  `frag` startet bei 96, passt sich alle 10 Turns an: mittlere Wiederholungen je Fragment > 0,5 → `frag × 0,75`
  (min. 24), < 0,1 → `frag + 8` (max. 240). Schlechte Leitung → kleine Fragmente, saubere Leitung → große.
- Der Sender hat höchstens `window` (Standard 8, max. 32) Fragmente unterwegs und sendet in jedem Turn alle noch
  unbestätigten erneut (selektive Wiederholung, bestätigte über `ack`/`sack` fallen heraus).
- Der Empfänger liefert in Folgenummer-Reihenfolge aus: `seq == erwartet` → übernehmen, Lücke bis 32 voraus → puffern
  und per `sack` melden, sonst Duplikat. Ein Paket wird ab `FIRST` zusammengesetzt und bei `LAST` ausgeliefert. Kommt
  ein Fragment ohne vorheriges `FIRST`, wird bis zum nächsten `FIRST` verworfen.
- Nach `max_tries` (16) Versuchen verwirft der Sender das ganze Paket des ältesten Fragments und rückt `base` vor.
  TCP wiederholt dann selbst.
- Sendewarteschlange je Gegenstelle: 32 Pakete, darüber werden neue Pakete verworfen (kein Puffer-Stau auf der
  langsamen Leitung).
- Gegenstelle gilt als verbunden, wenn in den letzten 3 s ein gültiger Rahmen kam.

## NxEsp-Befehle

Mit dem Flag `NXESP` (16) transportiert der Bus Befehlszeilen für den Runner
`nwebclient.runner.nx.NxEspCommandExecutor` (Typ `nxesp`), z.B. `setd 10 1 ;` oder `cam_photo ;`.

- Eine Befehlszeile (UTF-8) wird wie ein IP-Paket behandelt: Fragmentierung, Folgenummern, selektive Wiederholung.
  Sie kommt also auch über eine gestörte Leitung zuverlässig und in Reihenfolge an. `NXESP` steht auf **allen**
  Fragmenten des Befehls, maßgeblich für den Empfänger ist das Fragment mit `FIRST`.
- Der Empfänger liefert ein vollständiges `NXESP`-Paket nicht an den IP-Stack, sondern an die NxEsp-Verarbeitung:
  - nxrunner: Job `{"type": nxesp_runner, "cmd": <zeile>}` über den Dispatcher (Standard `nxesp_runner="nxesp"`),
    in einem eigenen Thread, damit lange Befehle den Bus nicht blockieren.
  - esp_m5_rs485 und DroidSerialNetwork: kein nxesp-Runner, der Befehl wird angezeigt (WebUI bzw. App).
- **Broadcast:** Der edge sendet einen Befehl an alle clients. Ein client sendet an den edge. Der edge führt ihn
  aus und verteilt ihn an alle übrigen clients weiter (nicht an den Absender). Nur der edge verteilt weiter, so erreicht
  jeder Befehl jeden Teilnehmer genau einmal.
- Senden: nxrunner `{"type": "network_rs485", "op": "nxesp_send", "cmd": "setd 10 1 ;"}`,
  ESP `POST /api/nxesp?cmd=...`, App Feld „NxEsp-Befehle“.
- Teilnehmer ohne Unterstützung für `NXESP` würden den Befehl als (ungültiges) IP-Paket ausliefern, das der IP-Stack
  verwirft. Alle drei Implementierungen unterstützen das Flag.

## Beispiele

Referenzrahmen, die alle Implementierungen in ihren Tests prüfen (Python `tests/test_rs485.py`,
Kotlin `ProtoTest.framesMatchPythonImplementation`, ESP `rs485::selfTest()`).

### Datenrahmen

App/Stick (Adresse 3) an den Master, ein ganzes Paket in einem Fragment, Turn-Ende:

| Feld | Wert |
|------|------|
| dst, src | 1, 3 |
| flags | `DATA|FIRST|LAST|END` = 0x0F |
| sess | 0x5A |
| seq, base, ack | 0x1234, 0x1230, 0xFFFE |
| sack | 0x80000001 (Fragmente ack+1 und ack+32 schon da) |
| payload | `00 01 02 00 ff 61 62 63` |

```
body: 01 03 0f 5a 12 34 12 30 ff fe 80 00 00 01 | 00 01 02 00 ff 61 62 63 | 00 e1 18 04
      dst src fl ss seq-- base- ack-- sack------- payload                   crc32
raw:  0c 01 03 0f 5a 12 34 12 30 ff fe 80 01 02 01 03 01 02 05 ff 61 62 63 04 e1 18 04 00
```

COBS: Der erste Block bis zum ersten Null-Byte hat 11 Datenbytes, also Längenbyte `0x0c`. Die Null-Bytes werden
zu Längenbytes (`01`, `02`, `01`, `03`, …), und am Schluss steht der Trenner `00`.

### Leerer Rahmen (Abfrage)

Master an Slave 3, keine Daten, Turn-Ende:

```
body: 03 01 08 07 00 0a 00 0a ff ff 00 00 00 00 | 40 85 5f 74
      dst src fl ss seq-- base- ack-- sack------- crc32
raw:  05 03 01 08 07 02 0a 04 0a ff ff 01 01 01 05 40 85 5f 74 00
```

## Netz darüber

| Teilnehmer | IP | Interface |
|------------|----|-----------|
| edge (Master) | `10.98.0.1/24` | Pi: TUN `nxrs485`, ESP: lwIP-Interface `rs` |
| client Adresse n | `10.98.0.n/24` | Pi: TUN `nxrs485`, Android: VpnService, ESP: `rs` |

- Nur IPv4. Der edge ordnet ausgehende Pakete über das letzte Oktett der Ziel-IP der Busadresse zu,
  ein client schickt alles an den Master.
- Der edge teilt sein Internet per NAT (Pi: iptables/nft MASQUERADE für `10.98.0.0/24`, ESP: lwIP NAPT),
  der client setzt die Default-Route auf das RS-485-Interface und braucht einen DNS-Server (Pi: `/etc/resolv.conf`,
  Android: VpnService, ESP: DHCP des eigenen AP).
- Durchsatz bei 115200 Baud etwa 5–8 KB/s, geteilt zwischen beiden Richtungen und allen clients.

## Hardware-Hinweise

- 8N1 ohne Flusssteuerung, alle Teilnehmer mit derselben Baudrate.
- Transceiver mit automatischer Richtungsumschaltung (übliche USB-RS-485-Sticks, Tail485) oder DE-Pin
  (ESP: `UART_MODE_RS485_HALF_DUPLEX`).
- A/B überall gleich verbinden, 120 Ω Abschluss an beiden Enden. Bei vielen defekten Rahmen zuerst die Baudrate
  senken (z.B. 19200).
- Für eine Vollduplex-Leitung (RS-422, 4 Drähte, oder TTL mit GND) ist `network_serial` (PPP) die einfachere und
  schnellere Wahl.
