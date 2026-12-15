"""
HATs fuer den Raspberry Pi

    Config (runners):
        lora_hat: nxrunner.hw.hats:WaveshareLoRaWanHat()
        lora_hat: nxrunner.hw.hats:WaveshareLoRaWanHat(region="EU_868", gps=True, restart=True)
"""
import importlib
import os
import shlex
import shutil
import socket
import subprocess
import sys
import threading
import time

from nwebclient import runner as r
from nwebclient import base as b
from nwebclient import web as w
from nwebclient.runner import op

from nxrunner.devices import meshtastic_settings as ms

OK = 'ok'
WARN = 'warn'
ERROR = 'error'
LEVEL_KIND = {OK: 'success', WARN: 'warn', ERROR: 'error'}


def check_result(name: str, level: str, message: str, hint: str = '', action: str = None) -> dict:
    """
    Ergebnis einer Pruefung: level ok, warn oder error, hint erklaert die Abhilfe,
    action ist die Operation, die das Problem behebt (Button in der Abhilfe-Spalte)
    """
    return {'name': name, 'level': level, 'ok': level != ERROR, 'message': message, 'hint': hint,
            'action': action if level != OK else None}


def read_text(path: str, default: str = '') -> str:
    try:
        with open(path, 'r', encoding='utf-8', errors='replace') as f:
            return f.read()
    except OSError:
        return default


class WaveshareLoRaWanHat(r.BaseJobExecutor):
    """
      Waveshare SX1262 LoRaWAN/GNSS HAT (SX1262 868/915 MHz + L76K GNSS) am Raspberry Pi als Meshtastic-Knoten.
      Meshtastic laeuft als Linux-Native-Dienst meshtasticd, der den SX1262 per SPI ansteuert.

      Beim Laden werden alle Pruefungen ausgefuehrt und die Konfiguration eingerichtet:
        - /boot/firmware/config.txt: SPI (dtparam=spi=on, dtoverlay=spi0-0cs) und UART (enable_uart=1, Pi 5: dtoverlay=uart0)
        - /etc/meshtasticd/config.d/waveshare-lorawan-hat.yaml mit den Pins des HATs (und GNSS)
        - Dienst meshtasticd aktivieren und bei geaenderter Konfiguration neu starten
        - Region setzen (Arg region, z.B. EU_868), solange am Knoten keine gesetzt ist
        - Sendeleistung tx_power (Standard 10 dBm) setzen, solange der Knoten auf Maximum (0) steht
        - einen MeshtasticBot(host="localhost") anlegen, sobald alles bereit ist (bot=False schaltet das ab)

      op=check                       alle Pruefungen ausfuehren
      op=setup                       Konfiguration (erneut) einrichten
      op=restart                     meshtasticd neu starten
      op=set_region region           LoRa-Region setzen (EU_868, US, ...)
      op=set_lora [tx_power] [modem_preset] [hop_limit] [region]   LoRa-Einstellungen setzen
      op=set_owner long_name short_name   Namen des Knotens setzen
      op=node_info                   Knoten-ID, Name und Region ueber die API (localhost:4403)
      op=journal [lines]             letzte Log-Zeilen von meshtasticd
      op=create_bot                  MeshtasticBot(host="localhost") als Runner bot_type (mb) anlegen
      op=install_meshtasticd [channel=beta]  meshtasticd aus der Meshtastic-Paketquelle (OBS) installieren
      op=install_python_module       Python-Modul meshtastic per pip installieren
      op=setup_boot                  SPI/UART in config.txt eintragen
      op=serial_console              serielle Linux-Konsole abschalten (UART fuer GNSS)
      op=reboot                      Raspberry Pi neu starten

      Die Seite zeigt je Pruefung in der Spalte Abhilfe einen Button mit der behebenden Operation.

      Nachrichten senden/empfangen: MeshtasticBot mit host="localhost" (type mb), Args fuer ihn in bot_args
    """

    MODULES = ['meshtastic']

    SERVICE = 'meshtasticd'
    CONFIG_DIR = '/etc/meshtasticd'
    CONFIG_NAME = 'waveshare-lorawan-hat.yaml'
    BOOT_CONFIGS = ['/boot/firmware/config.txt', '/boot/config.txt']
    BOOT_CMDLINES = ['/boot/firmware/cmdline.txt', '/boot/cmdline.txt']
    BOOT_LINES = {'dtparam=spi=on': "SPI fuer den SX1262",
                  'dtoverlay=spi0-0cs': "Chip-Select steuert meshtasticd (GPIO 21), nicht der Kernel",
                  'enable_uart=1': "UART fuer das GNSS-Modul L76K"}
    API_PORT = 4403

    # Pakete laut https://meshtastic.org/docs/meshtasticd/installation/debian/ bzw. .../raspbian/ (32-Bit)
    OBS_URL = 'http://download.opensuse.org/repositories/network:/Meshtastic:/{channel}/{dist}/'
    OBS_KEY = 'https://download.opensuse.org/repositories/network:Meshtastic:{channel}/{dist}/Release.key'
    APT_LIST = '/etc/apt/sources.list.d/network:Meshtastic:{channel}.list'
    APT_KEY = '/etc/apt/trusted.gpg.d/network_Meshtastic_{channel}.gpg'

    # Erkenntnisse aus den Tests mit rpiz (Pi Zero 2 W) und einem TLORA V2.1, Meshtastic LongFast EU_868
    FINDINGS = [
        "Mit 22 dBm (Standard 0 = Maximum) kamen nur kurze Pakete an (20/60 Byte), 120 Byte und NodeInfo nicht: "
        "busyRx, dann err=5 (MAX_RETRANSMIT); der SNR sank mit der Paketlaenge (9,0 -> 5,75).",
        "Mit 10 dBm kamen 120 Byte sicher an (SNR 11,5). Deshalb setzt der Runner beim Laden tx_power=10, "
        "solange der Knoten auf Maximum steht.",
        "DIO3_TCXO_VOLTAGE: true brachte keine Besserung, die Pin-Konfiguration bleibt ohne TCXO.",
        "Ein Knoten erscheint auf der Gegenseite erst nach seiner NodeInfo. meshtasticd sendet sie 30 s nach dem "
        "Start, hoechstens alle 600 s (sonst 'Skip send NodeInfo'); Textnachrichten kommen auch ohne an.",
        "Bilduebertragung TLORA -> HAT (9 Pakete a 227 Byte): nur 4/9 kamen an, die anderen verwarf meshtasticd "
        "mit error=-7 (CRC) bei SNR 1,5-5,5 statt 9-12. Nachforderungen (kurz) kamen an; Verdacht: Frequenzdrift "
        "des Senders bei hoher Sendeleistung, also auch dort die Sendeleistung senken.",
        "Ohne Region (UNSET) sendet der Knoten nichts ('lora tx disabled: Region unset').",
        "meshtasticd erlaubt nur eine TCP-Verbindung; eine neue trennt die alte. Der Runner nutzt daher die "
        "Verbindung des MeshtasticBot.",
    ]

    MODEM_PRESETS = ms.MODEM_PRESETS
    REGIONS = ms.REGIONS

    # Operation -> (Beschriftung, Tooltip) der Buttons in der Abhilfe-Spalte
    ACTIONS = {
        'install_meshtasticd': ("meshtasticd installieren",
                                "Paketquelle von Meshtastic (OBS) eintragen, meshtasticd per apt installieren "
                                "und danach einrichten (dauert einige Minuten)"),
        'setup_boot': ("config.txt einrichten", "SPI- und UART-Zeilen in config.txt eintragen (danach Neustart)"),
        'reboot': ("Pi neu starten", "Raspberry Pi neu starten, damit SPI/UART aktiv werden"),
        'serial_console': ("Konsole abschalten", "Linux-Konsole auf der seriellen Schnittstelle abschalten, "
                                                 "UART fuer das GNSS-Modul freigeben (danach Neustart)"),
        'setup': ("Einrichten", "meshtasticd-Konfiguration des HATs schreiben und Dienst (neu) starten"),
        'restart': ("Dienst starten", "meshtasticd (neu) starten"),
        'journal': ("Log anzeigen", "Letzte Log-Zeilen von meshtasticd anzeigen"),
        'install_python_module': ("meshtastic installieren", "Python-Modul meshtastic per pip installieren"),
    }

    def __init__(self, region: str = None, gps: bool = True, setup: bool = True, setup_boot: bool = True,
                 restart: bool = True, cs: int = 21, irq: int = 16, busy: int = 20, reset: int = 18,
                 ant_sw: int = 6, spidev: str = 'spidev0.0', gps_port: str = None, bot: bool = True,
                 bot_type: str = 'mb', bot_args: dict = None, tx_power: int = 10, args=None):
        super().__init__('lora_hat')
        self.region = region
        self.gps = str(gps).lower() not in ('false', '0', 'no')
        self.boot_setup_enabled = str(setup_boot).lower() not in ('false', '0', 'no')
        self.restart_on_change = str(restart).lower() not in ('false', '0', 'no')
        # Pins (BCM) laut meshtastic/firmware bin/config.d/lora-waveshare-sxxx.yaml, TXEN an BCM 6 (Waveshare-Wiki)
        self.pins = {'CS': int(cs), 'IRQ': int(irq), 'Busy': int(busy), 'Reset': int(reset),
                     'SX126X_ANT_SW': int(ant_sw)}
        self.spidev = spidev
        # GNSS-UART: Pi 5 /dev/ttyAMA0, aeltere Modelle /dev/ttyS0 (Meshtastic-Doku Raspberry Pi)
        self.gps_port = gps_port or ('/dev/ttyAMA0' if self.is_pi5() else '/dev/ttyS0')
        self.tx_power = None if tx_power in (None, '', 'None') else int(tx_power)
        self.bot = str(bot).lower() not in ('false', '0', 'no')
        self.bot_type = bot_type
        self.bot_args = dict(bot_args or {})
        self.messages = []
        self.checks = []
        self.reboot_required = False
        self.busy = None  # laufende Hintergrund-Aktion (z.B. Installation)
        if str(setup).lower() not in ('false', '0', 'no'):
            self.load()

    # ------------------------------------------------------------------
    # Meldungen und Hilfsfunktionen
    # ------------------------------------------------------------------

    def msg(self, level: str, text: str):
        """ erklaerende Meldung: ins Log und fuer die Seite merken """
        self.messages.append((level, text))
        del self.messages[:-100]
        if level == ERROR:
            self.error(text)
        else:
            self.info(text)

    @staticmethod
    def pi_model() -> str:
        return read_text('/proc/device-tree/model').strip('\x00 \n')

    def is_pi5(self) -> bool:
        return 'Raspberry Pi 5' in self.pi_model() or 'Raspberry Pi Compute Module 5' in self.pi_model()

    def boot_lines(self) -> dict:
        """ benoetigte Zeilen in config.txt -> Erklaerung, Pi 5 braucht zusaetzlich dtoverlay=uart0 """
        lines = dict(self.BOOT_LINES)
        if self.gps and self.is_pi5():
            lines['dtoverlay=uart0'] = "UART0 auf der Stiftleiste (nur Pi 5) fuer das GNSS-Modul"
        if not self.gps:
            lines.pop('enable_uart=1', None)
        return lines

    @staticmethod
    def is_root() -> bool:
        return hasattr(os, 'geteuid') and os.geteuid() == 0

    def run_cmd(self, cmd: list, root: bool = False, input: str = None, timeout: int = 20):
        """ Befehl ausfuehren, mit root=True ggf. per 'sudo -n' (ohne Passwortabfrage). -> (code, ausgabe) """
        if root and not self.is_root() and shutil.which('sudo'):
            cmd = ['sudo', '-n'] + cmd
        try:
            p = subprocess.run(cmd, input=input, capture_output=True, text=True, timeout=timeout)
            return p.returncode, (p.stdout + p.stderr).strip()
        except (OSError, subprocess.SubprocessError) as e:
            return -1, str(e)

    def write_file(self, path: str, content: str) -> bool:
        """ Datei schreiben, ohne Rechte per 'sudo -n tee' """
        try:
            with open(path, 'w', encoding='utf-8') as f:
                f.write(content)
            return True
        except PermissionError:
            code, out = self.run_cmd(['tee', path], root=True, input=content)
            if code != 0:
                self.msg(ERROR, f"Keine Rechte fuer {path}: nxrunner als root starten oder sudo ohne Passwort "
                                f"erlauben ({out})")
            return code == 0
        except OSError as e:
            self.msg(ERROR, f"{path} kann nicht geschrieben werden: {e}")
            return False

    def boot_config_path(self):
        return next((p for p in self.BOOT_CONFIGS if os.path.isfile(p)), None)

    def config_d(self) -> str:
        return os.path.join(self.CONFIG_DIR, 'config.d')

    def hat_config_path(self) -> str:
        return os.path.join(self.config_d(), self.CONFIG_NAME)

    def hat_config(self) -> str:
        """ meshtasticd-Konfiguration des HATs (Pins in BCM-Nummerierung) """
        lines = ["# Erzeugt von nxrunner (nxrunner.hw.hats:WaveshareLoRaWanHat)",
                 "# Waveshare SX1262 LoRaWAN/GNSS HAT",
                 "Lora:",
                 "  Module: sx1262",
                 "  DIO2_AS_RF_SWITCH: true",
                 f"  spidev: {self.spidev}"]
        lines += [f"  {k}: {v}" for k, v in self.pins.items()]
        if self.gps:
            lines += ["GPS:", f"  SerialPath: {self.gps_port}"]
        return "\n".join(lines) + "\n"

    def service_state(self) -> tuple:
        """ -> (enabled, active) von meshtasticd laut systemctl """
        enabled = self.run_cmd(['systemctl', 'is-enabled', self.SERVICE])[1]
        active = self.run_cmd(['systemctl', 'is-active', self.SERVICE])[1]
        return enabled, active

    def api_reachable(self, timeout: float = 1.0) -> bool:
        try:
            with socket.create_connection(('localhost', self.API_PORT), timeout=timeout):
                return True
        except OSError:
            return False

    # ------------------------------------------------------------------
    # Pruefungen
    # ------------------------------------------------------------------

    def check_platform(self) -> dict:
        if sys.platform.startswith('linux'):
            return check_result("Linux", OK, "Laeuft unter Linux.")
        return check_result("Linux", ERROR, f"Plattform {sys.platform}: meshtasticd und der HAT benoetigen Linux.",
                            "nxrunner auf dem Raspberry Pi mit aufgestecktem HAT starten.")

    def check_raspberry_pi(self) -> dict:
        model = self.pi_model()
        if 'Raspberry Pi' in model:
            return check_result("Raspberry Pi", OK, f"Modell: {model}")
        return check_result("Raspberry Pi", WARN, f"Kein Raspberry Pi erkannt ({model or 'unbekannt'}).",
                            "Der HAT ist fuer die 40-Pin-Leiste des Raspberry Pi gebaut, Pins ggf. anpassen.")

    def check_boot_config(self) -> dict:
        path = self.boot_config_path()
        if path is None:
            return check_result("config.txt", WARN, "Keine config.txt unter /boot gefunden.",
                                "SPI und UART manuell aktivieren (raspi-config).")
        text = read_text(path)
        missing = [line for line in self.boot_lines() if line not in text.split()]
        if missing:
            return check_result("config.txt", ERROR, f"In {path} fehlt: {', '.join(missing)}",
                                "Zeilen eintragen, danach neu starten.", 'setup_boot')
        return check_result("config.txt", OK, f"SPI und UART sind in {path} aktiviert.")

    def check_spi(self) -> dict:
        dev = '/dev/' + self.spidev
        if os.path.exists(dev):
            return check_result("SPI", OK, f"{dev} vorhanden, der SX1262 ist ansprechbar.")
        if self.reboot_required or self.check_boot_config()['level'] == OK:
            return check_result("SPI", ERROR, f"{dev} fehlt, SPI ist nicht aktiv.",
                                "Neustart noetig, damit SPI aktiv wird.", 'reboot')
        return check_result("SPI", ERROR, f"{dev} fehlt, SPI ist nicht aktiv.",
                            "SPI aktivieren (dtparam=spi=on in config.txt) und neu starten.", 'setup_boot')

    def check_gpio(self) -> dict:
        chips = sorted(n for n in os.listdir('/dev') if n.startswith('gpiochip')) if os.path.isdir('/dev') else []
        if chips:
            return check_result("GPIO", OK, f"GPIO-Controller: {', '.join(chips)} (Pins {self.pins})")
        return check_result("GPIO", ERROR, "Kein /dev/gpiochip* gefunden, meshtasticd kann die Pins nicht steuern.",
                            "Kernel mit GPIO-Character-Device verwenden (Raspberry Pi OS Bookworm oder neuer).")

    def check_gps(self) -> dict:
        if not self.gps:
            return check_result("GNSS", OK, "GNSS ist abgeschaltet (Arg gps=False).")
        cmdline = next((read_text(p) for p in self.BOOT_CMDLINES if os.path.isfile(p)), '')
        if 'console=serial0' in cmdline or 'console=ttyS0' in cmdline or 'console=ttyAMA0' in cmdline:
            return check_result("GNSS", WARN, "Auf der seriellen Schnittstelle laeuft die Linux-Konsole.",
                                "Login-Shell auf der seriellen Schnittstelle abschalten, Hardware-UART an.",
                                'serial_console')
        if not os.path.exists(self.gps_port):
            boot_ok = self.check_boot_config()['level'] == OK
            return check_result("GNSS", WARN, f"{self.gps_port} fehlt, das GNSS-Modul wird nicht gelesen.",
                                "Neustart noetig, damit der UART aktiv wird." if boot_ok else
                                "enable_uart=1 in config.txt setzen und neu starten.",
                                'reboot' if boot_ok else 'setup_boot')
        return check_result("GNSS", OK, f"GNSS-Modul an {self.gps_port}.")

    def check_meshtasticd(self) -> dict:
        exe = shutil.which('meshtasticd') or ('/usr/bin/meshtasticd' if os.path.exists('/usr/bin/meshtasticd') else None)
        if exe:
            return check_result("meshtasticd", OK, f"Installiert: {exe}")
        if self.busy:
            return check_result("meshtasticd", WARN, f"meshtasticd ist nicht installiert ({self.busy} laeuft).",
                                "Fortschritt unter Meldungen.")
        return check_result("meshtasticd", ERROR, "meshtasticd ist nicht installiert.",
                            "Paket meshtasticd aus der Meshtastic-Paketquelle (OBS, beta) per apt installieren, "
                            "siehe https://meshtastic.org/docs/meshtasticd/installation/", 'install_meshtasticd')

    def check_hat_config(self) -> dict:
        path = self.hat_config_path()
        current = read_text(path, None)
        if current is None:
            return check_result("HAT-Konfiguration", ERROR, f"{path} fehlt.", "Datei anlegen.", 'setup')
        if current != self.hat_config():
            return check_result("HAT-Konfiguration", WARN, f"{path} weicht von den Pins des Runners ab.",
                                "Datei neu schreiben.", 'setup')
        return check_result("HAT-Konfiguration", OK, f"{path} passt (SX1262, Pins {self.pins}).")

    def check_conflicts(self) -> dict:
        d = self.config_d()
        files = [f for f in (os.listdir(d) if os.path.isdir(d) else []) if f.endswith('.yaml') and f != self.CONFIG_NAME]
        lora = [f for f in files if 'Lora:' in read_text(os.path.join(d, f))]
        main = read_text(os.path.join(self.CONFIG_DIR, 'config.yaml'))
        if any(line.startswith('  Module:') for line in main.splitlines()):
            lora.append('config.yaml')
        if lora:
            return check_result("Konflikte", WARN, f"Weitere LoRa-Konfigurationen: {', '.join(lora)}",
                                f"Nur eine LoRa-Konfiguration aktiv lassen, die anderen in {d} entfernen.")
        return check_result("Konflikte", OK, "Keine weiteren LoRa-Konfigurationen.")

    def check_service(self) -> dict:
        enabled, active = self.service_state()
        if active == 'active':
            return check_result("Dienst", OK, f"meshtasticd laeuft (enabled: {enabled}).")
        return check_result("Dienst", ERROR, f"meshtasticd laeuft nicht (active: {active}, enabled: {enabled}).",
                            "Dienst starten, das Log zeigt die Ursache.", 'restart')

    def check_api(self) -> dict:
        if self.api_reachable():
            return check_result("API", OK, f"Meshtastic-API auf localhost:{self.API_PORT} erreichbar.")
        return check_result("API", WARN, f"localhost:{self.API_PORT} nicht erreichbar.",
                            "meshtasticd starten; Clients (App, MeshtasticBot host=localhost) verbinden sich hier.",
                            'restart')

    def check_python_module(self) -> dict:
        import importlib.util
        if importlib.util.find_spec('meshtastic') is not None:
            return check_result("Python meshtastic", OK, "Modul meshtastic installiert (Region, Knoten-Infos).")
        return check_result("Python meshtastic", WARN, "Modul meshtastic fehlt.",
                            "pip install meshtastic (fuer Region, Knoten-Info und MeshtasticBot)",
                            'install_python_module')

    def run_checks(self) -> list:
        checks = [self.check_platform()]
        if checks[0]['level'] == ERROR:
            return checks
        for f in (self.check_raspberry_pi, self.check_boot_config, self.check_spi, self.check_gpio,
                  self.check_gps, self.check_meshtasticd, self.check_hat_config, self.check_conflicts,
                  self.check_service, self.check_api, self.check_python_module):
            try:
                checks.append(f())
            except Exception as e:
                checks.append(check_result(f.__name__, ERROR, f"Pruefung fehlgeschlagen: {e}"))
        return checks

    def report_checks(self) -> list:
        """ Pruefungen ausfuehren und jede mit Erklaerung melden """
        self.checks = self.run_checks()
        for c in self.checks:
            hint = f" -> {c['hint']}" if c['hint'] and c['level'] != OK else ''
            self.msg(c['level'], f"[{c['name']}] {c['message']}{hint}")
        failed = [c['name'] for c in self.checks if c['level'] == ERROR]
        if failed:
            self.msg(ERROR, f"Meshtastic auf dem HAT ist noch nicht betriebsbereit: {', '.join(failed)}")
        else:
            self.msg(OK, "Meshtastic auf dem Waveshare LoRaWAN HAT ist betriebsbereit.")
        return self.checks

    # ------------------------------------------------------------------
    # Einrichtung
    # ------------------------------------------------------------------

    def setup_boot_config(self) -> bool:
        """ fehlende Zeilen fuer SPI und UART an config.txt anhaengen, True wenn geaendert """
        path = self.boot_config_path()
        if path is None:
            self.msg(WARN, "Keine config.txt gefunden, SPI/UART bitte manuell aktivieren.")
            return False
        text = read_text(path)
        missing = [line for line in self.boot_lines() if line not in text.split()]
        if not missing:
            self.msg(OK, f"{path}: SPI und UART sind bereits aktiviert.")
            return False
        add = "\n# Waveshare LoRaWAN HAT (nxrunner)\n" + "".join(f"{line}\n" for line in missing)
        if not self.write_file(path, text.rstrip('\n') + "\n" + add):
            return False
        for line in missing:
            self.msg(WARN, f"{path}: '{line}' eingetragen ({self.boot_lines()[line]}).")
        self.reboot_required = True
        self.msg(WARN, "Neustart des Raspberry Pi erforderlich (sudo reboot), damit SPI/UART aktiv werden.")
        return True

    def setup_hat_config(self) -> bool:
        """ config.d/waveshare-lorawan-hat.yaml schreiben, True wenn geaendert """
        if not os.path.isdir(self.CONFIG_DIR):
            self.msg(ERROR, f"{self.CONFIG_DIR} fehlt: zuerst meshtasticd installieren, dann op=setup.")
            return False
        path = self.hat_config_path()
        if read_text(path, None) == self.hat_config():
            self.msg(OK, f"{path} ist aktuell.")
            return False
        if not os.path.isdir(self.config_d()):
            self.run_cmd(['mkdir', '-p', self.config_d()], root=True)
        if not self.write_file(path, self.hat_config()):
            return False
        self.msg(OK, f"{path} geschrieben: SX1262 an {self.spidev}, Pins {self.pins}"
                     + (f", GNSS an {self.gps_port}" if self.gps else '') + ".")
        return True

    def setup_service(self, changed: bool):
        """ meshtasticd aktivieren und bei geaenderter Konfiguration neu starten """
        if not shutil.which('systemctl'):
            self.msg(WARN, "systemctl fehlt, meshtasticd bitte manuell starten.")
            return
        enabled, active = self.service_state()
        if enabled != 'enabled':
            code, out = self.run_cmd(['systemctl', 'enable', self.SERVICE], root=True)
            self.msg(OK if code == 0 else ERROR,
                     "meshtasticd wird jetzt beim Booten gestartet." if code == 0 else f"enable fehlgeschlagen: {out}")
        if self.reboot_required:
            self.msg(WARN, "meshtasticd wird erst nach dem Neustart (SPI) sinnvoll laufen.")
        elif active != 'active' or (changed and self.restart_on_change):
            self.restart_service()

    def restart_service(self) -> bool:
        code, out = self.run_cmd(['systemctl', 'restart', self.SERVICE], root=True)
        if code == 0:
            self.msg(OK, "meshtasticd (neu) gestartet, die Konfiguration ist aktiv.")
        else:
            self.msg(ERROR, f"meshtasticd konnte nicht gestartet werden: {out}")
        return code == 0

    def load(self):
        """ beim Laden: Konfiguration einrichten, alle Pruefungen ausfuehren, ggf. Region setzen """
        self.msg(OK, "Waveshare LoRaWAN HAT: Einrichtung fuer Meshtastic (meshtasticd) startet.")
        if not sys.platform.startswith('linux'):
            self.msg(WARN, f"Plattform {sys.platform}: keine Einrichtung, nur unter Linux auf dem Raspberry Pi.")
            self.checks = self.run_checks()
            return
        self.setup_all()
        self.report_checks()
        if (self.region or self.tx_power is not None or self.bot) and not self.reboot_required:
            threading.Thread(target=self.background_setup, daemon=True, name='lora_hat_setup').start()
        elif self.bot:
            self.msg(WARN, "MeshtasticBot wird nicht angelegt: erst den Raspberry Pi neu starten.")

    def background_setup(self):
        """ nach dem Laden: Region setzen, danach ggf. den MeshtasticBot anlegen """
        if self.region or self.tx_power is not None:
            self.setup_lora_defaults()
        if self.bot:
            self.auto_create_bot()

    def setup_all(self):
        if self.boot_setup_enabled and self.check_raspberry_pi()['level'] == OK:
            self.setup_boot_config()
        if self.check_meshtasticd()['level'] != OK:
            self.msg(ERROR, "meshtasticd ist nicht installiert, siehe https://meshtastic.org/docs/software/linux/"
                            "installation/ - danach op=setup ausfuehren.")
            return
        changed = self.setup_hat_config()
        self.setup_service(changed)

    # ------------------------------------------------------------------
    # Abhilfen (Installation, Neustart, serielle Konsole)
    # ------------------------------------------------------------------

    def apt_dist(self) -> str:
        """ OBS-Distribution: Raspbian_12/13 fuer 32-Bit Raspberry Pi OS, sonst Debian_12/13 (auch 64-Bit Pi OS) """
        osr = dict(line.split('=', 1) for line in read_text('/etc/os-release').splitlines() if '=' in line)
        name, version = osr.get('NAME', '').strip('"'), osr.get('VERSION_ID', '').strip('"')
        if version not in ('12', '13'):
            raise ValueError(f"{name} {version} wird nicht unterstuetzt (nur Debian/Raspberry Pi OS 12 und 13)")
        return ('Raspbian_' if name.startswith('Raspbian') else 'Debian_') + version

    def start_background(self, name: str, func) -> dict:
        """ laengere Aktion im Hintergrund ausfuehren, danach alle Pruefungen erneut """
        if self.busy:
            return self.fail(f"{self.busy} laeuft bereits")
        self.busy = name

        def run():
            try:
                func()
            except Exception as e:
                self.msg(ERROR, f"{name} fehlgeschlagen: {e}")
            finally:
                self.busy = None
                self.report_checks()
        threading.Thread(target=run, daemon=True, name='lora_hat_background').start()
        return self.success(f"{name} gestartet, Fortschritt unter Meldungen", ui_reload=True)

    def run_step(self, text: str, cmd: list, timeout: int = 600, root: bool = True):
        """ Schritt einer Installation mit Meldung ausfuehren, bei Fehler RuntimeError """
        self.msg(OK, text + " ...")
        code, out = self.run_cmd(cmd, root=root, timeout=timeout)
        if code != 0:
            raise RuntimeError(f"{text}: {out[-500:]}")
        return out

    def install_meshtasticd_steps(self, channel: str = 'beta'):
        """ Paketquelle eintragen und meshtasticd per apt installieren, danach einrichten """
        fmt = dict(channel=channel, dist=self.apt_dist())
        self.msg(OK, f"meshtasticd wird aus der Meshtastic-Paketquelle {channel} ({fmt['dist']}) installiert.")
        if not self.write_file(self.APT_LIST.format(**fmt), f"deb {self.OBS_URL.format(**fmt)} /\n"):
            raise RuntimeError("Paketquelle konnte nicht eingetragen werden")
        key_cmd = (f"curl -fsSL {shlex.quote(self.OBS_KEY.format(**fmt))} | gpg --dearmor --yes "
                   f"-o {shlex.quote(self.APT_KEY.format(**fmt))}")
        self.run_step("Schluessel der Paketquelle laden", ['sh', '-c', key_cmd], 120)
        self.run_step("Paketlisten aktualisieren (apt-get update)", ['apt-get', 'update'], 900)
        self.run_step("meshtasticd installieren (apt-get install, dauert auf dem Pi Zero einige Minuten)",
                      ['sh', '-c', 'DEBIAN_FRONTEND=noninteractive apt-get install -y meshtasticd'], 1800)
        self.msg(OK, "meshtasticd ist installiert, jetzt wird der HAT eingerichtet.")
        self.setup_all()
        if self.bot and not self.reboot_required:
            self.auto_create_bot()

    def install_python_module_steps(self):
        """ Python-Modul meshtastic per pip installieren (ohne venv mit --user) """
        cmd = [sys.executable, '-m', 'pip', 'install', 'meshtastic']
        if sys.prefix == sys.base_prefix:
            cmd.insert(4, '--user')
        self.msg(OK, "Python-Modul meshtastic wird per pip installiert ...")
        code, out = self.run_cmd(cmd, timeout=1800)
        if code != 0 and 'externally-managed' in out:
            self.msg(WARN, "System-Python ist extern verwaltet (PEP 668), Installation mit --break-system-packages.")
            code, out = self.run_cmd(cmd + ['--break-system-packages'], timeout=1800)
        if code != 0:
            raise RuntimeError(out[-500:])
        importlib.invalidate_caches()
        self.msg(OK, "Python-Modul meshtastic installiert.")

    # ------------------------------------------------------------------
    # Meshtastic-API
    # ------------------------------------------------------------------

    def connect(self):
        import meshtastic.tcp_interface
        return meshtastic.tcp_interface.TCPInterface(hostname='localhost')

    def with_iface(self, fn):
        """
        fn(iface) ausfuehren. meshtasticd erlaubt nur einen TCP-Client (ein neuer trennt den alten), deshalb wird
        die Verbindung des MeshtasticBot genutzt, wenn es ihn gibt, sonst eine eigene, die danach geschlossen wird
        """
        d = self.dispatcher()
        bot = self.find_bot(d) if d is not None else None
        iface = getattr(bot, 'iface', None) if bot is not None else None
        if iface is not None:
            return fn(iface)
        iface = self.connect()
        try:
            return fn(iface)
        finally:
            iface.close()

    @staticmethod
    def lora_pb():
        return ms.lora_pb()
    @staticmethod
    def region_enum():
        return ms.region_enum()
    @staticmethod
    def preset_enum():
        return ms.preset_enum()
    def wait_for_api(self, timeout: int = 60) -> bool:
        end = time.time() + timeout
        while time.time() < end:
            if self.api_reachable():
                return True
            time.sleep(2)
        return False

    def setup_lora_defaults(self):
        """ beim Laden: Region und Sendeleistung aus den Args setzen, solange der Knoten Standardwerte hat """
        if not self.wait_for_api():
            self.msg(WARN, f"LoRa-Einstellungen nicht gesetzt: API localhost:{self.API_PORT} nicht erreichbar.")
            return
        try:
            self.with_iface(self.apply_lora_defaults)
        except Exception as e:
            self.msg(ERROR, f"LoRa-Einstellungen konnten nicht gesetzt werden: {e}")

    def apply_lora_defaults(self, iface):
        lora = iface.localNode.localConfig.lora
        changes = {}
        if self.region and lora.region == 0:
            changes['region'] = self.region_enum().Value(self.region.upper())
        elif self.region:
            self.msg(OK, f"Region ist bereits {self.region_enum().Name(lora.region)}.")
        if self.tx_power is not None and lora.tx_power == 0:
            changes['tx_power'] = self.tx_power
            self.msg(OK, f"Sendeleistung steht auf Maximum (22 dBm), lange Pakete (NodeInfo, > 60 Byte) kamen damit "
                         f"nicht an. Sie wird auf {self.tx_power} dBm gesetzt (Einstellungen).")
        if changes:
            self.write_lora(iface, changes)

    def lora_changes(self, tx_power='', modem_preset='', hop_limit='', region='') -> dict:
        return ms.lora_changes(tx_power, modem_preset, hop_limit, region)
    def write_lora(self, iface, changes: dict):
        ms.write_lora(iface.localNode, changes)
        self.msg(OK, f"LoRa-Einstellungen gesetzt ({ms.describe_lora(changes)}), der Knoten startet neu.")
    def describe_lora(self, values: dict) -> str:
        return ms.describe_lora(values)
    def read_settings(self, iface) -> dict:
        return ms.read_settings(iface)
    # ------------------------------------------------------------------
    # MeshtasticBot
    # ------------------------------------------------------------------

    def dispatcher(self):
        return self.getParentClass(r.LazyDispatcher)

    def find_bot(self, d):
        """ vorhandener MeshtasticBot: unter bot_type konfiguriert oder bereits geladen """
        runner = d.get_runner(self.bot_type)
        if runner is not None:
            return runner
        bots = d.get_runner_by_class('MeshtasticBot')
        return bots[0] if bots else None

    def bot_blockers(self) -> list:
        """ Gruende, warum der MeshtasticBot (noch) nicht angelegt werden kann """
        reasons = []
        if self.reboot_required:
            reasons.append("Neustart des Raspberry Pi erforderlich")
        reasons += [f"Pruefung {c['name']}: {c['message']}" for c in self.checks
                    if c['level'] == ERROR and c['name'] != 'Dienst']
        if not self.api_reachable():
            reasons.append(f"API localhost:{self.API_PORT} nicht erreichbar (laeuft meshtasticd?)")
        return reasons

    def create_meshtastic_bot(self) -> dict:
        """ MeshtasticBot(host="localhost") beim Dispatcher anlegen, vorhandene werden wiederverwendet """
        d = self.dispatcher()
        if d is None:
            return self.fail("Kein Dispatcher gefunden, der Runner ist (noch) nicht geladen.")
        existing = self.find_bot(d)
        if existing is not None:
            self.msg(OK, f"MeshtasticBot ist schon vorhanden (type {existing.type}).")
            return self.success(f"MeshtasticBot vorhanden: {existing.type}", bot_type=existing.type)
        blockers = self.bot_blockers()
        if blockers:
            self.msg(WARN, "MeshtasticBot nicht angelegt: " + "; ".join(blockers))
            return self.fail("Nicht bereit: " + "; ".join(blockers))
        from nxrunner.devices.meshtastic import MeshtasticBot
        bot = MeshtasticBot(host='localhost', **self.bot_args)
        bot.type = self.bot_type
        d.add_runner(bot)
        self.msg(OK, f"MeshtasticBot als type {self.bot_type} angelegt, verbunden mit meshtasticd (localhost).")
        return self.success(f"MeshtasticBot angelegt: {self.bot_type}", bot_type=self.bot_type, ui_reload=True)

    def auto_create_bot(self, timeout: int = 120):
        """ beim Laden: auf API und Dispatcher warten, dann den MeshtasticBot anlegen """
        if not self.wait_for_api(timeout):
            self.msg(WARN, f"MeshtasticBot nicht angelegt: API localhost:{self.API_PORT} nach {timeout} s "
                           f"nicht erreichbar. Spaeter mit op=create_bot anlegen.")
            return
        end = time.time() + 30
        while self.dispatcher() is None and time.time() < end:
            time.sleep(1)
        try:
            self.create_meshtastic_bot()
        except Exception as e:
            self.msg(ERROR, f"MeshtasticBot konnte nicht angelegt werden: {e}")

    def bot_link(self) -> str:
        d = self.dispatcher()
        bot = self.find_bot(d) if d is not None else None
        if bot is None:
            return ''
        return w.a(f"MeshtasticBot ({bot.type})", f"?type={bot.type}&{bot.type}=index",
                   hint="Seite des MeshtasticBot: Nachrichten, Jobs, Bilder")

    # ------------------------------------------------------------------
    # Operationen
    # ------------------------------------------------------------------

    @op("Alle Pruefungen (SPI, GPIO, GNSS, meshtasticd, Konfiguration, Dienst, API) ausfuehren",
        result={'success': 'bool', 'message': 'str', 'checks': 'list'})
    def check(self):
        checks = self.report_checks()
        failed = [c['name'] for c in checks if c['level'] == ERROR]
        msg = "Fehler: " + ", ".join(failed) if failed else "Alle Pruefungen ok"
        return {'success': not failed, 'message': msg, 'checks': checks}

    @op("Konfiguration einrichten: config.txt (SPI/UART), meshtasticd-Konfiguration des HATs, Dienst",
        result={'success': 'bool', 'message': 'str', 'reboot_required': 'bool', 'checks': 'list'})
    def setup(self):
        self.setup_all()
        checks = self.report_checks()
        return self.success("Einrichtung ausgefuehrt" + (", Neustart erforderlich" if self.reboot_required else ''),
                            reboot_required=self.reboot_required, checks=checks, ui_reload=True)

    @op("meshtasticd neu starten", result={'success': 'bool', 'message': 'str'})
    def restart(self):
        if self.restart_service():
            return self.success("meshtasticd neu gestartet")
        return self.fail("meshtasticd konnte nicht gestartet werden")

    @op("LoRa-Region setzen, z.B. EU_868, US, EU_433", result={'success': 'bool', 'message': 'str'})
    def set_region(self, region: str = 'EU_868'):
        return self.set_lora(region=region)

    @op("LoRa-Einstellungen setzen (leere Werte bleiben): tx_power in dBm (0 = Maximum), modem_preset "
        "(z.B. LONG_FAST), hop_limit (1-7), region. Der Knoten startet danach neu.",
        result={'success': 'bool', 'message': 'str'})
    def set_lora(self, tx_power: str = '', modem_preset: str = '', hop_limit: str = '', region: str = ''):
        try:
            changes = self.lora_changes(tx_power, modem_preset, hop_limit, region)
            if not changes:
                return self.fail("Keine Aenderung angegeben")
            self.with_iface(lambda iface: self.write_lora(iface, changes))
            return self.success("Gesetzt: " + self.describe_lora(changes), ui_reload=True)
        except Exception as e:
            return self.fail(f"LoRa-Einstellungen konnten nicht gesetzt werden: {e}")

    @op("Namen des Knotens setzen (short_name hoechstens 4 Zeichen), wird per NodeInfo im Mesh bekannt",
        result={'success': 'bool', 'message': 'str'})
    def set_owner(self, long_name: str = '', short_name: str = ''):
        try:
            ms.check_owner(long_name, short_name)
        except ValueError as e:
            return self.fail(str(e))
        try:
            self.with_iface(lambda iface: iface.localNode.setOwner(long_name=long_name.strip(),
                                                                   short_name=short_name.strip()))
            self.msg(OK, f"Knotenname gesetzt: {long_name} ({short_name}).")
            return self.success(f"Name gesetzt: {long_name} ({short_name})", ui_reload=True)
        except Exception as e:
            return self.fail(f"Name konnte nicht gesetzt werden: {e}")

    @op("Knoten-ID, Name, Region, Modem-Preset, Sendeleistung und Hop-Limit ueber die API (localhost:4403)",
        result={'success': 'bool', 'message': 'str', 'id': 'str', 'long_name': 'str', 'short_name': 'str',
                'region': 'str', 'modem_preset': 'str', 'tx_power': 'int', 'hop_limit': 'int'})
    def node_info(self):
        try:
            return self.success(**self.with_iface(self.read_settings))
        except Exception as e:
            return self.fail(f"API nicht erreichbar: {e}")

    @op("MeshtasticBot(host=localhost) als Runner bot_type anlegen, wenn der HAT eingerichtet ist",
        result={'success': 'bool', 'message': 'str', 'bot_type': 'str'})
    def create_bot(self):
        try:
            return self.create_meshtastic_bot()
        except Exception as e:
            return self.fail(f"MeshtasticBot konnte nicht angelegt werden: {e}")

    @op("meshtasticd aus der Meshtastic-Paketquelle (OBS) per apt installieren und einrichten, im Hintergrund",
        result={'success': 'bool', 'message': 'str'})
    def install_meshtasticd(self, channel: str = 'beta'):
        if channel not in ('beta', 'alpha'):
            return self.fail("channel muss beta oder alpha sein")
        return self.start_background("Installation meshtasticd", lambda: self.install_meshtasticd_steps(channel))

    @op("Python-Modul meshtastic per pip installieren, im Hintergrund", result={'success': 'bool', 'message': 'str'})
    def install_python_module(self):
        return self.start_background("Installation meshtastic (pip)", self.install_python_module_steps)

    @op("SPI- und UART-Zeilen in config.txt eintragen (danach Neustart)",
        result={'success': 'bool', 'message': 'str', 'reboot_required': 'bool'})
    def setup_boot(self):
        changed = self.setup_boot_config()
        self.report_checks()
        return self.success("config.txt geaendert, bitte neu starten" if changed else "config.txt ist aktuell",
                            reboot_required=self.reboot_required, ui_reload=True)

    @op("Linux-Konsole auf der seriellen Schnittstelle abschalten, Hardware-UART fuer GNSS aktivieren",
        result={'success': 'bool', 'message': 'str'})
    def serial_console(self):
        for args in (['do_serial_cons', '1'], ['do_serial_hw', '0']):
            code, out = self.run_cmd(['raspi-config', 'nonint'] + args, root=True, timeout=60)
            if code != 0:
                return self.fail(f"raspi-config {' '.join(args)}: {out}")
        self.reboot_required = True
        self.msg(WARN, "Serielle Konsole abgeschaltet, UART aktiv. Neustart erforderlich.")
        return self.success("Serielle Konsole abgeschaltet, bitte neu starten", ui_reload=True)

    @op("Raspberry Pi neu starten", result={'success': 'bool', 'message': 'str'})
    def reboot(self):
        self.msg(WARN, "Raspberry Pi wird neu gestartet.")
        code, out = self.run_cmd(['systemctl', 'reboot'], root=True)
        return self.success("Neustart ausgeloest") if code == 0 else self.fail(f"Neustart fehlgeschlagen: {out}")

    @op("Letzte Log-Zeilen von meshtasticd (journalctl)", result={'success': 'bool', 'message': 'str', 'log': 'str'})
    def journal(self, lines: int = 50):
        code, out = self.run_cmd(['journalctl', '-u', self.SERVICE, '-n', str(int(lines)), '--no-pager'], root=True)
        return self.success(log=out) if code == 0 else self.fail(out, log=out)

    # ------------------------------------------------------------------
    # HTML
    # ------------------------------------------------------------------

    def nav(self, p: b.Page, active: str):
        items = [("Uebersicht", self.link(self.part_index), "Pruefungen und Abhilfen"),
                 ("Einstellungen", self.link(self.part_settings), "Sendeleistung, Modem-Preset, Region, Name"),
                 ("Meldungen", self.link(self.part_messages), "Erklaerende Meldungen der Einrichtung"),
                 ("Konfiguration", self.link(self.part_config), "Erzeugte meshtasticd-Konfiguration und Log")]
        bot = self.bot_link()
        p.nav(*(items + ([bot] if bot else [])), active=active)

    def part_index(self, p: b.Page, params={}):
        self.nav(p, "Uebersicht")
        p.h2("Waveshare LoRaWAN HAT - Meshtastic")
        if self.reboot_required:
            p.alert_warn("Neustart erforderlich (sudo reboot), damit SPI/UART aktiv werden.")
        if self.busy:
            p.alert_info(f"{self.busy} laeuft im Hintergrund, Fortschritt unter Meldungen.")
        rows = [[w.badge(c['level'], LEVEL_KIND[c['level']], c['hint'] or None), c['name'], c['message'],
                 self.remedy_html(c)] for c in (self.checks or self.run_checks())]
        p(w.table([['Status', 'Pruefung', 'Ergebnis', 'Abhilfe']] + rows))
        p.div(" ".join([
            self.action_btn(dict(type=self.type, op='check', title="Pruefen",
                                 hint="Alle Pruefungen erneut ausfuehren")),
            self.action_btn(dict(type=self.type, op='setup', title="Einrichten",
                                 hint="config.txt, meshtasticd-Konfiguration und Dienst einrichten")),
            self.action_btn(dict(type=self.type, op='restart', title="Neustart Dienst",
                                 hint="meshtasticd neu starten")),
            self.action_btn(dict(type=self.type, op='node_info', title="Knoten-Info",
                                 hint="Knoten-ID, Name und Region ueber die API abfragen")),
            self.action_btn(dict(type=self.type, op='create_bot', title="MeshtasticBot anlegen",
                                 hint="MeshtasticBot (host=localhost) als Runner anlegen, wenn der HAT bereit ist")),
        ]))

    def action_button(self, op_name: str) -> str:
        label, hint = self.ACTIONS.get(op_name, (op_name, op_name))
        return self.action_btn(dict(type=self.type, op=op_name), label=label, hint=hint)

    def remedy_html(self, check: dict) -> str:
        """ Abhilfe-Spalte: Erklaerung und, falls moeglich, Button der behebenden Operation """
        text = w.htmlentities(check['hint']) if check['level'] != OK else ''
        action = check.get('action')
        if action and not self.busy:
            text += ' ' + self.action_button(action)
        return text

    def part_settings(self, p: b.Page, params={}):
        self.nav(p, "Einstellungen")
        p.h2("Einstellungen des Knotens")
        try:
            cur = self.with_iface(self.read_settings)
            p.div(f"Knoten {w.htmlentities(cur['id'])}: {w.htmlentities(cur['long_name'])} "
                  f"({w.htmlentities(cur['short_name'])})")
        except Exception as e:
            cur = {}
            p.alert_error(w.htmlentities(f"API localhost:{self.API_PORT} nicht erreichbar: {e}"))
        self.part_lora_form(p, cur)
        self.part_owner_form(p, cur)
        p.h3("Erkenntnisse")
        p.ul([w.htmlentities(x) for x in self.FINDINGS])

    def part_lora_form(self, p: b.Page, cur: dict):
        p.h3("LoRa")
        ms.lora_form(p, self, cur, 'hat_')
    def part_owner_form(self, p: b.Page, cur: dict):
        p.h3("Name")
        ms.owner_form(p, self, cur, 'hat_')
    def part_messages(self, p: b.Page, params={}):
        self.nav(p, "Meldungen")
        p.h2("Meldungen")
        for level, text in reversed(self.messages):
            p.div(w.badge(level, LEVEL_KIND.get(level, 'default')) + ' ' + w.htmlentities(text))

    def part_config(self, p: b.Page, params={}):
        self.nav(p, "Konfiguration")
        p.h2(self.hat_config_path())
        p.pre(self.hat_config(), escape=True)
        p.h2("Journal")
        p.pre(self.journal().get('log', ''), escape=True)
