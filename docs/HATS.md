# HATs am Raspberry Pi

Runner, die einen aufgesteckten HAT einrichten und prüfen. Die Übersicht aller Runner steht in [Runner.md](Runner.md).

| HAT | Runner | Zweck |
|---|---|---|
| [ReSpeaker 2-Mics Pi HAT v1.0](#respeaker-2-mics-pi-hat-v10) | `respeaker_hat` | Soundkarte mit zwei Mikrofonen |
| [Waveshare SX1262 LoRaWAN/GNSS HAT](#waveshare-sx1262-lorawangnss-hat) | `lora_hat` | Meshtastic-Knoten |

**Nicht kombinierbar:** Beide HATs brauchen GPIO 18, 20 und 21 und laufen deshalb nicht zusammen auf einem Pi.

## Gemeinsames Verhalten

- Beim Laden wird eingerichtet und geprüft, jeder Schritt erscheint unter *Meldungen* und im Log. `setup=False` schaltet
  das ab, `setup_boot=False` lässt `config.txt` unverändert.
- Die Übersicht zeigt je Prüfung den Zustand und in der Spalte *Abhilfe* einen Button, der das Problem behebt.
- Pakete werden nur auf Knopfdruck bzw. per Job installiert, ein Neustart wird nie automatisch ausgelöst (`op=reboot`).
- Ohne root wird `sudo -n` verwendet, der Benutzer braucht also sudo ohne Passwort.
- Neue Zeilen in `config.txt` landen im Abschnitt `[all]`.

Die HATs liegen im Package `nxrunner/hw/hats/` (`base.py`, `waveshare.py`, `respeaker.py`), importiert wird immer über
`nxrunner.hw.hats`. Gemeinsame Basis ist `nxrunner.hw.hats:PiHat`. Ein weiterer HAT bekommt ein eigenes Modul, das die
Basis aus `nxrunner.hw.hats.base` importiert, und wird in `__init__.py` exportiert. Er setzt `HAT_NAME`,
`BOOT_FEATURES`, `BOOT_LINES` und `ACTIONS`, überschreibt `check_methods()` und `nav()` und bringt seine eigenen Prüfungen mit.

## ReSpeaker 2-Mics Pi HAT v1.0

`nxrunner.hw.hats:Respeaker2MicHat(setup=True, setup_boot=True, leds=True, capture=39, headphone=105, speaker=110, boost=2)`,
type `respeaker_hat`, benötigt `sounddevice` für die Runner, die die Soundkarte nutzen

Nur für v1 mit dem Codec WM8960 (I2C `0x1a`). Version 2 hat den TLV320AIC3104 (`0x18`) und braucht ein anderes Overlay.
Der frühere Treiber `seeed-voicecard` wird nicht benötigt: Der Codec-Treiber ist im Kernel, es fehlt nur das Overlay.

### Einrichtung

1. HAT bei ausgeschaltetem Pi aufstecken und den Runner laden: `respeaker_hat: nxrunner.hw.hats:Respeaker2MicHat()`
2. In der Übersicht **Overlay installieren** drücken (`op=install_overlay`). Fehlende Pakete werden dabei mit installiert.
3. **Pi neu starten**.
4. Nach dem Neustart stellt der Runner den Mixer ein. Unter *Audio-Test* aufnehmen und abspielen.
5. Unter *Runner* einen Runner mit der Soundkarte verbinden.

Von Hand entspricht das (im Verzeichnis von nxrunner):

```bash
sudo apt install alsa-utils device-tree-compiler libportaudio2
dtc -@ -q -I dts -O dtb -o respeaker-2mic-v1_0.dtbo nxrunner/resources/respeaker-2mic-v1_0-overlay.dts
sudo cp respeaker-2mic-v1_0.dtbo /boot/firmware/overlays/
printf '[all]\ndtoverlay=respeaker-2mic-v1_0\ndtparam=spi=on\n' | sudo tee -a /boot/firmware/config.txt
sudo reboot
```

### Prüfungen

| Prüfung | Inhalt |
|---|---|
| Pakete | `alsa-utils`, `device-tree-compiler` |
| Overlay, config.txt | `overlays/respeaker-2mic-v1_0.dtbo`, `dtoverlay=respeaker-2mic-v1_0`, mit `leds=True` auch `dtparam=spi=on` |
| Konflikte | andere Audio-Overlays (z.B. `wm8960-soundcard`, `hifiberry-*`), eingerichteter Waveshare LoRaWAN HAT |
| Codec, Soundkarte | WM8960 an I2C-1, ALSA-Karte `seeed2micvoicec` |
| Zugriff | Rechte auf `/dev/snd` (Gruppe `audio`) |
| Mixer | Schalter der Mikrofone und der Wiedergabe |
| LEDs | `/dev/spidev0.0` |
| Python sounddevice | Modul und PortAudio |

Bei einem Konflikt oder ohne Overlay wird `config.txt` nicht geändert. Die Pegel setzt der Runner beim Laden nur, solange
einer der Schalter aus ist, eigene Einstellungen bleiben also erhalten.

### Jobs

| Job | Beschreibung |
|---|---|
| `op=check` | alle Prüfungen ausführen |
| `op=setup` | `config.txt` und Mixer einrichten |
| `op=install_packages` | Pakete per apt installieren |
| `op=install_overlay` | Overlay übersetzen, kopieren und eintragen |
| `op=install_python_module` | `sounddevice` per pip installieren |
| `op=setup_boot` | Zeilen in `config.txt` eintragen |
| `op=setup_mixer` | Mixer auf die Werte aus den Argumenten setzen |
| `op=set_volume [capture] [headphone] [speaker]` | Pegel setzen: 0-63, 0-127, 0-127 |
| `op=audio_group` | Benutzer in die Gruppe `audio` aufnehmen |
| `op=record_test [seconds=5]` | Testaufnahme, liefert den Spitzenpegel je Mikrofon (`peaks`) |
| `op=play_test` | Testaufnahme abspielen |
| `op=soundcard_runners` | Runner, die die Soundkarte nutzen können, mit Zustand |
| `op=connect_runner [runner=morse_soundcard]` | Runner anlegen bzw. auf den HAT umstellen |
| `op=reboot` | Raspberry Pi neu starten |

### Runner für die Soundkarte

| Runner | Nutzt | Zweck |
|---|---|---|
| `morse_soundcard` ([MorseSoundcard](../nxrunner/audio.py)) | Mikrofon und Ausgang | Morse-Code empfangen und ausgeben |

`op=connect_runner` gilt bis zum Neustart von nxrunner, dauerhaft per Konfiguration:

```
morse_soundcard: nxrunner.audio:MorseSoundcard(device="seeed2micvoicec", out_device="seeed2micvoicec")
```

Ein neuer Runner für Soundkarten wird in `Respeaker2MicHat.SOUNDCARD_RUNNERS` eingetragen und muss die Argumente `type`,
`device` und `out_device` haben. Andere Programme nutzen das ALSA-Gerät `plughw:CARD=seeed2micvoicec,DEV=0`.

### Buchsen

![Buchsen und GPIOs des ReSpeaker 2-Mics Pi HAT v1.0](../nxrunner/resources/respeaker-2mic-hat.svg)

| Buchse | 1 | 2 | 3 | 4 |
|---|---|---|---|---|
| J3 Grove I2C | SCL, GPIO 3 | SDA, GPIO 2 | 3,3 V | GND |
| J4 Grove digital | GPIO 12 | GPIO 13 | 3,3 V | GND |
| J2 Lautsprecher (JST 2.0) | rechter Kanal | rechter Kanal | – | – |

Der Lautsprecher hängt an einem Brückenausgang, keiner der beiden Kontakte darf mit GND verbunden werden. Die Adresse
`0x1a` an J3 ist durch den Codec belegt.

### Belegte Pins

| Stift | GPIO (BCM) | Funktion |
|---|---|---|
| 3 / 5 | 2 / 3 | I2C-1: WM8960 und J3 |
| 12 / 35 / 38 / 40 | 18 / 19 / 20 / 21 | I2S: Bittakt, Worttakt, Aufnahme, Wiedergabe |
| 11 | 17 | Taster, gedrückt = low |
| 19 / 23 | 10 / 11 | SPI: Daten und Takt der drei LEDs APA102 |
| 32 / 33 | 12 / 13 | frei, auf J4 |

Der Runner aktiviert für die LEDs nur SPI, er steuert weder LEDs noch Taster.

Quellen: [Schaltplan v1.0](https://files.seeedstudio.com/wiki/MIC_HATv1.0_for_raspberrypi/src/ReSpeaker%202-Mics%20Pi%20HAT_SCH.pdf),
[Seeed-Wiki v1](https://wiki.seeedstudio.com/ReSpeaker_2_Mics_Pi_HAT_Raspberry/),
[Overlays von Seeed](https://github.com/Seeed-Studio/seeed-linux-dtoverlays)

## Waveshare SX1262 LoRaWAN/GNSS HAT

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
