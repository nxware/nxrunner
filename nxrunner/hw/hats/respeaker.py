"""
Seeed ReSpeaker 2-Mics Pi HAT v1.0 (Codec WM8960) als Soundkarte am Raspberry Pi

    Config (runners):
        respeaker_hat: nxrunner.hw.hats:Respeaker2MicHat()
        respeaker_hat: nxrunner.hw.hats:Respeaker2MicHat(leds=False, capture=45, speaker=110)
"""
import array
import importlib
import os
import re
import shutil
import sys
import tempfile
import wave

from nwebclient import base as b
from nwebclient import web as w
from nwebclient.runner import op

from nxrunner.hw.hats.base import PiHat, check_result, read_text, OK, WARN, ERROR, LEVEL_KIND
from nxrunner.hw.hats.waveshare import WaveshareLoRaWanHat

RESOURCES = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')), 'resources')


def is_true(value) -> bool:
    return str(value).lower() not in ('false', '0', 'no')


class Respeaker2MicHat(PiHat):
    """
      Seeed ReSpeaker 2-Mics Pi HAT v1.0: zwei Mikrofone, Kopfhoerer- und Lautsprecherausgang (Codec WM8960),
      Taster (GPIO 17), drei RGB-LEDs APA102 (SPI) und zwei Grove-Buchsen. Nicht fuer v2 (Codec TLV320AIC3104).

      Der Codec-Treiber ist im Kernel enthalten, es fehlt nur das Device-Tree-Overlay. Beim Laden wird geprueft
      und eingerichtet:
        - config.txt: dtoverlay=respeaker-2mic-v1_0 (sobald das Overlay installiert ist), dtparam=spi=on (leds=True)
        - Mixer: Mikrofone und Wiedergabe einschalten, Pegel setzen, solange sie noch ausgeschaltet sind
      Pakete und Overlay werden erst auf Knopfdruck installiert (op=install_packages, op=install_overlay).

      op=check                       alle Pruefungen ausfuehren
      op=setup                       config.txt und Mixer (erneut) einrichten
      op=install_packages            alsa-utils, device-tree-compiler und libportaudio2 per apt installieren
      op=install_overlay             Overlay uebersetzen, nach overlays/ kopieren und in config.txt eintragen
      op=install_python_module       Python-Modul sounddevice per pip installieren
      op=setup_boot                  Zeilen in config.txt eintragen
      op=setup_mixer                 Mixer auf die Standardwerte des Runners setzen
      op=set_volume [capture] [headphone] [speaker]   Pegel setzen (Rohwerte des WM8960)
      op=audio_group                 Benutzer in die Gruppe audio aufnehmen
      op=record_test [seconds]       Testaufnahme, liefert den Pegel
      op=play_test                   Testaufnahme auf dem HAT abspielen
      op=soundcard_runners           Runner, die die Soundkarte nutzen koennen
      op=connect_runner [runner]     Runner anlegen bzw. auf die Soundkarte des HATs umstellen
      op=reboot                      Raspberry Pi neu starten
    """

    MODULES = ['sounddevice']

    HAT_NAME = 'ReSpeaker 2-Mics Pi HAT v1.0'
    BOOT_FEATURES = 'Overlay und SPI'
    CARD = 'seeed2micvoicec'  # Name der Karte laut Overlay (simple-audio-card,name)
    OVERLAY = 'respeaker-2mic-v1_0'
    OVERLAY_SOURCE = os.path.join(RESOURCES, 'respeaker-2mic-v1_0-overlay.dts')
    SCHEMATIC = os.path.join(RESOURCES, 'respeaker-2mic-hat.svg')
    PACKAGES = {'arecord': 'alsa-utils', 'dtc': 'device-tree-compiler'}  # Programm -> Paket
    PORTAUDIO = 'libportaudio2'

    ASOUND = '/proc/asound'
    SND_DEV = '/dev/snd'
    I2C_DEVICE = '/sys/bus/i2c/devices/1-001a'
    SPI_DEVICE = '/dev/spidev0.0'

    # Overlays, die ebenfalls I2S (GPIO 18-21) bzw. den Codec belegen
    CONFLICTS = ('seeed-', 'respeaker-', 'wm8960-soundcard', 'hifiberry-', 'googlevoicehat', 'i2s-dac',
                 'iqaudio-', 'allo-', 'justboom-', 'max98357a', 'adau7002', 'audioinjector-')

    # Schalter des WM8960, ohne die Aufnahme bzw. Wiedergabe stumm bleibt (Mikrofone an LINPUT1/RINPUT1)
    SWITCHES = ('Left Boost Mixer LINPUT1 Switch', 'Right Boost Mixer RINPUT1 Switch',
                'Left Input Mixer Boost Switch', 'Right Input Mixer Boost Switch', 'Capture Switch',
                'Left Output Mixer PCM Playback Switch', 'Right Output Mixer PCM Playback Switch')
    BOOST = ('Left Input Boost Mixer LINPUT1 Volume', 'Right Input Boost Mixer RINPUT1 Volume')
    # Name -> (Regler, Maximum)
    VOLUMES = {'capture': ('Capture Volume', 63), 'headphone': ('Headphone Playback Volume', 127),
               'speaker': ('Speaker Playback Volume', 127)}

    # Runner, die eine Soundkarte nutzen: type -> Klasse und Verwendung
    SOUNDCARD_RUNNERS = {
        'morse_soundcard': {'class': 'MorseSoundcard', 'py': 'nxrunner.audio:MorseSoundcard',
                            'uses': 'Mikrofon und Ausgang',
                            'purpose': 'Morse-Code ueber das Mikrofon empfangen und als Ton ausgeben'},
    }

    # (Stift, GPIO, Funktion) laut Schaltplan v1.0
    PINS = [
        ('3 / 5', 'GPIO 2 / 3', 'I2C-1: Steuerung des WM8960 (Adresse 0x1a) und Grove-Buchse J3'),
        ('12', 'GPIO 18', 'I2S Bittakt'),
        ('35', 'GPIO 19', 'I2S Worttakt (LRCLK)'),
        ('38', 'GPIO 20', 'I2S Aufnahme (ADC)'),
        ('40', 'GPIO 21', 'I2S Wiedergabe (DAC)'),
        ('11', 'GPIO 17', 'Taster, gedrueckt = low (Pull-up auf dem HAT)'),
        ('19 / 23', 'GPIO 10 / 11', 'SPI: Daten und Takt der drei LEDs APA102'),
        ('32 / 33', 'GPIO 12 / 13', 'frei, auf der Grove-Buchse J4'),
    ]

    ACTIONS = {
        'install_packages': ("Pakete installieren", "alsa-utils, device-tree-compiler und libportaudio2 per apt "
                                                    "installieren"),
        'install_overlay': ("Overlay installieren", "Device-Tree-Overlay uebersetzen, nach overlays/ kopieren und in "
                                                    "config.txt eintragen (danach Neustart)"),
        'setup_boot': ("config.txt einrichten", "Overlay- und SPI-Zeile in config.txt eintragen (danach Neustart)"),
        'setup_mixer': ("Mixer einrichten", "Mikrofone und Wiedergabe einschalten, Pegel setzen und speichern"),
        'audio_group': ("Gruppe audio", "Benutzer in die Gruppe audio aufnehmen (danach Neustart)"),
        'install_python_module': ("sounddevice installieren", "Python-Modul sounddevice per pip installieren"),
        'reboot': ("Pi neu starten", "Raspberry Pi neu starten, damit das Overlay geladen wird"),
    }

    def __init__(self, setup: bool = True, setup_boot: bool = True, leds: bool = True, capture: int = 39,
                 headphone: int = 105, speaker: int = 110, boost: int = 2, args=None):
        """
        :param setup: beim Laden pruefen und einrichten
        :param setup_boot: dabei auch config.txt aendern
        :param leds: SPI fuer die drei LEDs aktivieren
        :param capture: Aufnahmepegel 0-63
        :param headphone: Kopfhoererpegel 0-127
        :param speaker: Lautsprecherpegel 0-127
        :param boost: Vorverstaerkung der Mikrofone 0-3
        """
        super().__init__('respeaker_hat')
        self.leds = is_true(leds)
        self.boot_setup_enabled = is_true(setup_boot)
        self.levels = {'capture': int(capture), 'headphone': int(headphone), 'speaker': int(speaker)}
        self.boost = int(boost)
        self.test_file = os.path.join(tempfile.gettempdir(), 'nxrunner_respeaker_test.wav')
        if is_true(setup):
            self.load()

    # ------------------------------------------------------------------
    # Hilfsfunktionen
    # ------------------------------------------------------------------

    def boot_lines(self) -> dict:
        lines = {f'dtoverlay={self.OVERLAY}': "Soundkarte WM8960 des HATs"}
        if self.leds:
            lines['dtparam=spi=on'] = "SPI fuer die LEDs APA102"
        return lines

    def overlay_path(self):
        """ Ziel des Overlays neben config.txt, None ohne config.txt """
        config = self.boot_config_path()
        return os.path.join(os.path.dirname(config), 'overlays', self.OVERLAY + '.dtbo') if config else None

    def card_index(self):
        """ Nummer der Soundkarte des HATs oder None """
        m = re.search(r'^\s*(\d+)\s+\[' + self.CARD + r'\s*\]', read_text(os.path.join(self.ASOUND, 'cards')), re.M)
        return int(m.group(1)) if m else None

    def alsa_device(self) -> str:
        return f'plughw:CARD={self.CARD},DEV=0'

    def mixer_get(self, name: str):
        """ Werte eines Reglers als Liste, z.B. ['on', 'on'], None wenn nicht lesbar """
        code, out = self.run_cmd(['amixer', '-c', self.CARD, 'cget', f'name={name}'])
        m = re.search(r'^\s*: values=(\S+)', out, re.M)
        return m.group(1).split(',') if code == 0 and m else None

    def mixer_set(self, name: str, value) -> bool:
        code, out = self.run_cmd(['amixer', '-q', '-c', self.CARD, 'cset', f'name={name}', str(value)])
        if code != 0:
            self.msg(ERROR, f"Mixer '{name}' konnte nicht gesetzt werden: {out}")
        return code == 0

    def switches_off(self) -> list:
        """ noetige Schalter, die nicht eingeschaltet (oder nicht lesbar) sind """
        return [name for name in self.SWITCHES if 'off' in (self.mixer_get(name) or ['off'])]

    # ------------------------------------------------------------------
    # Pruefungen
    # ------------------------------------------------------------------

    def check_methods(self) -> list:
        return [self.check_raspberry_pi, self.check_packages, self.check_overlay, self.check_boot_config,
                self.check_conflicts, self.check_codec, self.check_soundcard, self.check_access, self.check_mixer,
                self.check_leds, self.check_python_module]

    def check_packages(self) -> dict:
        missing = [pkg for exe, pkg in self.PACKAGES.items() if not shutil.which(exe)]
        if missing:
            return check_result("Pakete", ERROR, f"Es fehlt: {', '.join(missing)}", "Pakete per apt installieren.",
                                'install_packages')
        return check_result("Pakete", OK, f"Installiert: {', '.join(self.PACKAGES.values())}")

    def check_overlay(self) -> dict:
        path = self.overlay_path()
        if path is None:
            return check_result("Overlay", WARN, "Keine config.txt unter /boot gefunden.",
                                f"{self.OVERLAY}.dtbo manuell installieren.")
        if not os.path.isfile(path):
            return check_result("Overlay", ERROR, f"{path} fehlt.",
                                "Overlay von Seeed uebersetzen und kopieren.", 'install_overlay')
        return check_result("Overlay", OK, f"{path} vorhanden.")

    def check_conflicts(self) -> dict:
        path = self.boot_config_path()
        lines = [line.strip() for line in read_text(path).splitlines()] if path else []
        found = [line for line in lines if line.startswith('dtoverlay=')
                 and line.split('=', 1)[1].startswith(self.CONFLICTS) and line not in self.boot_lines()]
        if found:
            return check_result("Konflikte", ERROR, f"Andere Audio-Overlays in {path}: {', '.join(found)}",
                                "Zeilen entfernen, es kann nur ein Overlay I2S (GPIO 18-21) nutzen.")
        if os.path.isfile(os.path.join(WaveshareLoRaWanHat.CONFIG_DIR, 'config.d', WaveshareLoRaWanHat.CONFIG_NAME)):
            return check_result("Konflikte", ERROR, "Der Waveshare LoRaWAN HAT ist auf diesem Pi eingerichtet.",
                                "Beide HATs brauchen GPIO 18, 20 und 21 und laufen nicht zusammen auf einem Pi.")
        if self.leds and 'dtoverlay=spi0-0cs' in lines:
            return check_result("Konflikte", WARN, "dtoverlay=spi0-0cs ist eingetragen.",
                                "Die Zeile stammt meist vom Waveshare LoRaWAN HAT und kann dann entfernt werden.")
        return check_result("Konflikte", OK, "Keine anderen Audio-Overlays oder HATs an I2S.")

    def check_codec(self) -> dict:
        if os.path.exists(os.path.join(self.I2C_DEVICE, 'driver')):
            return check_result("Codec", OK, "WM8960 an I2C-1 (0x1a) vom Kernel-Treiber erkannt.")
        if os.path.exists(self.I2C_DEVICE):
            return check_result("Codec", ERROR, "Das Overlay ist geladen, aber der WM8960 (0x1a) antwortet nicht.",
                                "Sitz des HATs pruefen. Version 2 hat einen anderen Codec (TLV320AIC3104, 0x18) und "
                                "braucht das Overlay respeaker-2mic-v2_0.")
        return self.missing_after_boot("Codec", "Das Overlay ist nicht geladen.")

    def missing_after_boot(self, name: str, message: str) -> dict:
        """ Fehler, der nach Overlay, config.txt und Neustart behoben ist: naechster Schritt als Abhilfe """
        if self.check_overlay()['level'] != OK:
            return check_result(name, ERROR, message, "Zuerst das Overlay installieren.", 'install_overlay')
        if self.check_boot_config()['level'] != OK:
            return check_result(name, ERROR, message, "Zuerst config.txt einrichten.", 'setup_boot')
        return check_result(name, ERROR, message, "Neustart noetig; bleibt der Fehler, 'dmesg' pruefen.", 'reboot')

    def check_soundcard(self) -> dict:
        index = self.card_index()
        if index is None:
            return self.missing_after_boot("Soundkarte", f"Keine Soundkarte {self.CARD}.")
        return check_result("Soundkarte", OK, f"Karte {index}: {self.CARD}, ALSA-Geraet {self.alsa_device()}")

    def check_access(self) -> dict:
        index = self.card_index()
        if index is None:
            return check_result("Zugriff", WARN, "Nicht pruefbar, die Soundkarte fehlt.", "Zuerst Soundkarte einrichten.")
        if os.access(os.path.join(self.SND_DEV, f'controlC{index}'), os.R_OK | os.W_OK):
            return check_result("Zugriff", OK, "Der Benutzer des Runners darf die Soundkarte nutzen.")
        return check_result("Zugriff", ERROR, "Keine Rechte auf die Soundkarte.",
                            "Benutzer in die Gruppe audio aufnehmen und neu starten.", 'audio_group')

    def check_mixer(self) -> dict:
        if self.card_index() is None:
            return check_result("Mixer", WARN, "Nicht pruefbar, die Soundkarte fehlt.", "Zuerst Soundkarte einrichten.")
        off = self.switches_off()
        if off:
            return check_result("Mixer", ERROR, f"Ausgeschaltet oder nicht lesbar: {', '.join(off)}",
                                "Ohne diese Schalter bleibt Aufnahme bzw. Wiedergabe stumm.", 'setup_mixer')
        return check_result("Mixer", OK, "Mikrofone und Wiedergabe sind eingeschaltet.")

    def check_leds(self) -> dict:
        if not self.leds:
            return check_result("LEDs", OK, "SPI fuer die LEDs wird nicht eingerichtet (Arg leds=False).")
        if os.path.exists(self.SPI_DEVICE):
            return check_result("LEDs", OK, f"{self.SPI_DEVICE} vorhanden (3x APA102).")
        boot_ok = self.check_boot_config()['level'] == OK
        return check_result("LEDs", WARN, f"{self.SPI_DEVICE} fehlt, die LEDs sind nicht ansprechbar.",
                            "Neustart noetig, damit SPI aktiv wird." if boot_ok else "SPI in config.txt aktivieren.",
                            'reboot' if boot_ok else 'setup_boot')

    def check_python_module(self) -> dict:
        try:
            importlib.import_module('sounddevice')
        except ImportError:
            return check_result("Python sounddevice", WARN, "Modul sounddevice fehlt.",
                                "Runner wie MorseSoundcard brauchen es.", 'install_python_module')
        except OSError as e:  # PortAudio library not found
            return check_result("Python sounddevice", WARN, f"PortAudio fehlt: {e}",
                                f"Paket {self.PORTAUDIO} installieren.", 'install_packages')
        return check_result("Python sounddevice", OK, "sounddevice und PortAudio sind verfuegbar.")

    # ------------------------------------------------------------------
    # Einrichtung
    # ------------------------------------------------------------------

    def load(self):
        """ beim Laden: einrichten, was ohne Installation geht, und alle Pruefungen ausfuehren """
        self.msg(OK, f"{self.HAT_NAME}: Einrichtung als Soundkarte startet.")
        if not sys.platform.startswith('linux'):
            self.msg(WARN, f"Plattform {sys.platform}: keine Einrichtung, nur unter Linux auf dem Raspberry Pi.")
            self.checks = self.run_checks()
            return
        self.setup_all()
        self.report_checks()

    def setup_all(self):
        if self.boot_setup_enabled and self.check_raspberry_pi()['level'] == OK:
            self.setup_boot_if_ready()
        if self.card_index() is None:
            self.msg(WARN, "Soundkarte noch nicht vorhanden, der Mixer wird nach dem Neustart eingerichtet.")
        elif self.switches_off():
            self.apply_mixer()
        else:
            self.msg(OK, "Mixer ist bereits eingerichtet, die Pegel bleiben unveraendert.")

    def setup_boot_if_ready(self) -> bool:
        """ config.txt nur aendern, wenn das Overlay vorhanden ist und kein anderes Audio-Overlay stoert """
        for check in (self.check_overlay(), self.check_conflicts()):
            if check['level'] == ERROR:
                self.msg(ERROR, f"config.txt wird nicht geaendert: {check['message']} {check['hint']}")
                return False
        return self.setup_boot_config()

    def apply_mixer(self) -> bool:
        """ Schalter und Pegel setzen und fuer den naechsten Start speichern """
        values = [(name, 'on') for name in self.SWITCHES] + [(name, self.boost) for name in self.BOOST]
        values += [(self.VOLUMES[key][0], level) for key, level in self.levels.items()]
        ok = all([self.mixer_set(name, value) for name, value in values])  # Liste: alle setzen, auch nach Fehlern
        if ok:
            self.msg(OK, f"Mixer eingerichtet: {self.levels}, Vorverstaerkung {self.boost}.")
        self.store_mixer()
        return ok

    def store_mixer(self):
        code, out = self.run_cmd(['alsactl', 'store', self.CARD], root=True)
        if code != 0:
            self.msg(WARN, f"Pegel gelten nur bis zum Neustart, alsactl store: {out}")

    def install_packages_steps(self):
        packages = sorted(set(self.PACKAGES.values())) + [self.PORTAUDIO]
        self.run_step("Paketlisten aktualisieren (apt-get update)", ['apt-get', 'update'], 900)
        self.run_step(f"{', '.join(packages)} installieren (apt-get install)",
                      ['sh', '-c', 'DEBIAN_FRONTEND=noninteractive apt-get install -y ' + ' '.join(packages)], 1800)
        self.msg(OK, "Pakete installiert.")

    def install_overlay_steps(self):
        """ Overlay uebersetzen und nach overlays/ kopieren, dann config.txt und Mixer einrichten """
        target = self.overlay_path()
        if target is None:
            raise RuntimeError("keine config.txt unter /boot gefunden")
        if not shutil.which('dtc'):
            self.install_packages_steps()
        with tempfile.TemporaryDirectory() as tmp:
            dtbo = os.path.join(tmp, self.OVERLAY + '.dtbo')
            self.run_step("Overlay uebersetzen (dtc)", ['dtc', '-@', '-q', '-I', 'dts', '-O', 'dtb', '-o', dtbo,
                                                        self.OVERLAY_SOURCE], 60, root=False)
            self.run_step(f"Overlay nach {target} kopieren", ['cp', dtbo, target], 60)
        self.reboot_required = True
        self.setup_all()

    # ------------------------------------------------------------------
    # Operationen: Einrichtung
    # ------------------------------------------------------------------

    @op("Alle Pruefungen (Pakete, Overlay, config.txt, Konflikte, Codec, Soundkarte, Mixer, LEDs) ausfuehren",
        result={'success': 'bool', 'message': 'str', 'checks': 'list'})
    def check(self):
        checks = self.report_checks()
        failed = [c['name'] for c in checks if c['level'] == ERROR]
        msg = "Fehler: " + ", ".join(failed) if failed else "Alle Pruefungen ok"
        return {'success': not failed, 'message': msg, 'checks': checks}

    @op("config.txt und Mixer einrichten", result={'success': 'bool', 'message': 'str', 'reboot_required': 'bool',
                                                   'checks': 'list'})
    def setup(self):
        self.setup_all()
        checks = self.report_checks()
        return self.success("Einrichtung ausgefuehrt" + (", Neustart erforderlich" if self.reboot_required else ''),
                            reboot_required=self.reboot_required, checks=checks, ui_reload=True)

    @op("alsa-utils, device-tree-compiler und libportaudio2 per apt installieren, im Hintergrund",
        result={'success': 'bool', 'message': 'str'})
    def install_packages(self):
        return self.start_background("Installation der Pakete", self.install_packages_steps)

    @op("Overlay respeaker-2mic-v1_0 uebersetzen, installieren und in config.txt eintragen, im Hintergrund",
        result={'success': 'bool', 'message': 'str'})
    def install_overlay(self):
        return self.start_background("Installation des Overlays", self.install_overlay_steps)

    @op("Python-Modul sounddevice per pip installieren, im Hintergrund", result={'success': 'bool', 'message': 'str'})
    def install_python_module(self):
        return self.start_background("Installation sounddevice (pip)", lambda: self.pip_install('sounddevice'))

    @op("Overlay- und SPI-Zeile in config.txt eintragen (danach Neustart)",
        result={'success': 'bool', 'message': 'str', 'reboot_required': 'bool'})
    def setup_boot(self):
        changed = self.setup_boot_if_ready()
        self.report_checks()
        if not changed and self.check_boot_config()['level'] != OK:
            return self.fail("config.txt wurde nicht geaendert, siehe Meldungen")
        return self.success("config.txt geaendert, bitte neu starten" if changed else "config.txt ist aktuell",
                            reboot_required=self.reboot_required, ui_reload=True)

    @op("Benutzer des Runners in die Gruppe audio aufnehmen (danach Neustart)",
        result={'success': 'bool', 'message': 'str'})
    def audio_group(self):
        import getpass
        code, out = self.run_cmd(['usermod', '-aG', 'audio', getpass.getuser()], root=True)
        if code != 0:
            return self.fail(f"usermod: {out}")
        self.reboot_required = True
        return self.success("Benutzer in Gruppe audio aufgenommen, bitte neu starten", ui_reload=True)

    # ------------------------------------------------------------------
    # Operationen: Mixer und Test
    # ------------------------------------------------------------------

    @op("Mixer auf die Standardwerte des Runners setzen (Schalter ein, Pegel) und speichern",
        result={'success': 'bool', 'message': 'str'})
    def setup_mixer(self):
        if self.card_index() is None:
            return self.fail(f"Keine Soundkarte {self.CARD}")
        ok = self.apply_mixer()
        self.report_checks()
        return self.success("Mixer eingerichtet", ui_reload=True) if ok else self.fail("Mixer: siehe Meldungen")

    @op("Pegel setzen (leere Werte bleiben): capture 0-63, headphone 0-127, speaker 0-127",
        result={'success': 'bool', 'message': 'str'})
    def set_volume(self, capture: str = '', headphone: str = '', speaker: str = ''):
        values = {k: str(v).strip() for k, v in dict(capture=capture, headphone=headphone, speaker=speaker).items()}
        values = {k: v for k, v in values.items() if v != ''}
        if not values:
            return self.fail("Kein Pegel angegeben")
        for key, value in values.items():
            if not value.isdigit() or int(value) > self.VOLUMES[key][1]:
                return self.fail(f"{key} muss zwischen 0 und {self.VOLUMES[key][1]} liegen")
        if not all([self.mixer_set(self.VOLUMES[key][0], value) for key, value in values.items()]):
            return self.fail("Pegel konnten nicht gesetzt werden, siehe Meldungen")
        self.store_mixer()
        return self.success("Pegel gesetzt: " + ", ".join(f"{k} {v}" for k, v in values.items()), ui_reload=True)

    @staticmethod
    def wav_peaks(path: str) -> list:
        """ Spitzenpegel je Kanal in Prozent (16 Bit) """
        with wave.open(path, 'rb') as f:
            channels, data = f.getnchannels(), array.array('h', f.readframes(f.getnframes()))
        if sys.byteorder == 'big':
            data.byteswap()
        return [round(max((abs(x) for x in data[c::channels]), default=0) / 327.68, 1) for c in range(channels)]

    @op("Testaufnahme mit beiden Mikrofonen (1-30 s), liefert den Spitzenpegel je Mikrofon in Prozent",
        result={'success': 'bool', 'message': 'str', 'peaks': 'list'})
    def record_test(self, seconds: int = 5):
        seconds = int(seconds)
        if not 1 <= seconds <= 30:
            return self.fail("seconds muss zwischen 1 und 30 liegen")
        code, out = self.run_cmd(['arecord', '-q', '-D', self.alsa_device(), '-f', 'S16_LE', '-r', '16000', '-c', '2',
                                  '-d', str(seconds), self.test_file], timeout=seconds + 15)
        if code != 0:
            return self.fail(f"Aufnahme fehlgeschlagen: {out}")
        peaks = self.wav_peaks(self.test_file)
        hint = '' if min(peaks) > 0.5 else " - mindestens ein Mikrofon ist (fast) stumm, Mixer pruefen"
        return self.success(f"Aufnahme ok, Spitzenpegel {' / '.join(f'{x} %' for x in peaks)}{hint}", peaks=peaks,
                            ui_reload=True)

    @op("Testaufnahme ueber Kopfhoerer und Lautsprecher des HATs abspielen",
        result={'success': 'bool', 'message': 'str'})
    def play_test(self):
        if not os.path.isfile(self.test_file):
            return self.fail("Noch keine Testaufnahme, zuerst op=record_test")
        code, out = self.run_cmd(['aplay', '-q', '-D', self.alsa_device(), self.test_file], timeout=45)
        return self.success("Abgespielt") if code == 0 else self.fail(f"Wiedergabe fehlgeschlagen: {out}")

    # ------------------------------------------------------------------
    # Runner fuer die Soundkarte
    # ------------------------------------------------------------------

    def uses_card(self, runner) -> bool:
        """ True, wenn Ein- und Ausgang des Runners auf die Karte des HATs zeigen """
        names = [str(getattr(runner, a, '') or '').lower() for a in ('device', 'out_device')]
        return all(name and not name.isdigit() and name in self.CARD for name in names)

    def find_runner(self, cls_name: str):
        d = self.dispatcher()
        found = d.get_runner_by_class(cls_name) if d is not None else []
        return found[0] if found else None

    @op("Runner, die die Soundkarte des HATs nutzen koennen, mit Zustand (connected: nutzt den HAT)",
        result={'success': 'bool', 'message': 'str', 'runners': 'list'})
    def soundcard_runners(self):
        res = []
        for name, spec in self.SOUNDCARD_RUNNERS.items():
            runner = self.find_runner(spec['class'])
            res.append({'name': name, 'py': spec['py'], 'purpose': spec['purpose'], 'uses': spec['uses'],
                        'type': runner.type if runner is not None else '', 'loaded': runner is not None,
                        'connected': runner is not None and self.uses_card(runner),
                        'config': f'{name}: {spec["py"]}(device="{self.CARD}", out_device="{self.CARD}")'})
        return self.success(f"{len(res)} Runner", runners=res)

    @op("Runner mit der Soundkarte des HATs anlegen, ein geladener wird umgestellt (gilt bis zum Neustart von "
        "nxrunner, dauerhaft per Konfiguration)", result={'success': 'bool', 'message': 'str', 'runner_type': 'str'})
    def connect_runner(self, runner: str = 'morse_soundcard'):
        spec = self.SOUNDCARD_RUNNERS.get(runner)
        if spec is None:
            return self.fail(f"Unbekannter Runner {runner}, moeglich: {', '.join(self.SOUNDCARD_RUNNERS)}")
        d = self.dispatcher()
        if d is None:
            return self.fail("Kein Dispatcher gefunden, der Runner ist (noch) nicht geladen.")
        existing = self.find_runner(spec['class']) or d.get_runner(runner)  # get_runner laedt konfigurierte
        if existing is not None:
            existing.device = existing.out_device = self.CARD
            self.msg(OK, f"{existing.type} nutzt die Soundkarte {self.CARD}, sobald er das naechste Mal startet.")
            return self.success(f"{existing.type} auf {self.CARD} umgestellt", runner_type=existing.type, ui_reload=True)
        module, cls_name = spec['py'].split(':')
        obj = getattr(importlib.import_module(module), cls_name)(type=runner, device=self.CARD, out_device=self.CARD)
        d.add_runner(obj)
        self.msg(OK, f"{runner} mit Soundkarte {self.CARD} angelegt.")
        return self.success(f"{runner} angelegt", runner_type=runner, ui_reload=True)

    # ------------------------------------------------------------------
    # HTML
    # ------------------------------------------------------------------

    def nav(self, p: b.Page, active: str):
        p.nav(("Uebersicht", self.link(self.part_index), "Pruefungen und Abhilfen"),
              ("Audio-Test", self.link(self.part_audio), "Pegel einstellen, aufnehmen und abspielen"),
              ("Runner", self.link(self.part_runners), "Runner, die die Soundkarte nutzen koennen"),
              ("Anschluesse", self.link(self.part_pins), "Schema der Buchsen und belegte GPIOs"),
              ("Meldungen", self.link(self.part_messages), "Erklaerende Meldungen der Einrichtung"), active=active)

    def btn(self, op_name: str, label: str, hint: str, **args) -> str:
        return self.action_btn(dict(type=self.type, op=op_name, **args), label=label, hint=hint)

    def part_index(self, p: b.Page, params={}):
        self.nav(p, "Uebersicht")
        p.h2(self.HAT_NAME)
        if self.reboot_required:
            p.alert_warn("Neustart erforderlich (sudo reboot), damit die Aenderungen aktiv werden.")
        if self.busy:
            p.alert_info(f"{self.busy} laeuft im Hintergrund, Fortschritt unter Meldungen.")
        rows = [[w.badge(c['level'], LEVEL_KIND[c['level']], c['hint'] or None), c['name'],
                 w.htmlentities(c['message']), self.remedy_html(c)] for c in (self.checks or self.run_checks())]
        p(w.table([['Status', 'Pruefung', 'Ergebnis', 'Abhilfe']] + rows))
        p.div(" ".join([self.btn('check', "Pruefen", "Alle Pruefungen erneut ausfuehren"),
                        self.btn('setup', "Einrichten", "config.txt und Mixer einrichten")]))

    def part_audio(self, p: b.Page, params={}):
        self.nav(p, "Audio-Test")
        p.h2("Audio-Test")
        if self.card_index() is None:
            p.alert_error("Soundkarte nicht gefunden, siehe Uebersicht.")
            return
        self.part_volume_form(p)
        p.h3("Aufnahme und Wiedergabe")
        p.div(" ".join([self.btn('record_test', "5 s aufnehmen", "5 Sekunden mit beiden Mikrofonen aufnehmen", seconds=5),
                        self.btn('play_test', "Abspielen", "Aufnahme ueber Kopfhoerer und Lautsprecher abspielen")]))
        if os.path.isfile(self.test_file):
            peaks = self.wav_peaks(self.test_file)
            p.div("Spitzenpegel der letzten Aufnahme (links / rechts): " + " / ".join(f"{x} %" for x in peaks))
            src = self.dispatcher_link(self.page_recording) + f'&t={int(os.path.getmtime(self.test_file))}'
            p(w.tag('audio', '', controls='controls', src=w.htmlentities(src), title='Letzte Testaufnahme im Browser'))
        p.pre('', id='result')

    def part_volume_form(self, p: b.Page):
        p.h3("Pegel")
        labels = {'capture': "Aufnahme", 'headphone': "Kopfhoerer", 'speaker': "Lautsprecher"}
        for key, (control, maximum) in self.VOLUMES.items():
            value = (self.mixer_get(control) or [''])[0]
            p.form_input(f'rs_{key}', labels[key], id=f'rs_{key}', type='number', value=value, min='0',
                         max=str(maximum), hint=f"{control}, 0 bis {maximum}")
        p(self.action_btn_parametric("Setzen", dict(type=self.type, op='set_volume', capture='#rs_capture',
                                                    headphone='#rs_headphone', speaker='#rs_speaker'),
                                     hint="Pegel setzen und fuer den naechsten Start speichern"))

    def page_recording(self, params={}):
        from flask import send_file
        if not os.path.isfile(self.test_file):
            return "Keine Aufnahme", 404
        return send_file(self.test_file, mimetype='audio/wav')

    def part_runners(self, p: b.Page, params={}):
        self.nav(p, "Runner")
        p.h2("Runner fuer die Soundkarte")
        runners = self.soundcard_runners()['runners']
        rows = []
        for x in runners:
            kind, state = ('success', 'nutzt den HAT') if x['connected'] else \
                ('warn', 'anderes Geraet') if x['loaded'] else ('default', 'nicht geladen')
            name = w.a(x['type'], f"?type={x['type']}", hint="Seite des Runners oeffnen") if x['loaded'] else x['name']
            button = '' if x['connected'] else self.btn(
                'connect_runner', "Umstellen" if x['loaded'] else "Anlegen",
                "Runner mit der Soundkarte des HATs verbinden", runner=x['name'])
            rows.append([name, x['purpose'], x['uses'], w.badge(state, kind), button])
        p(w.table([['Runner', 'Zweck', 'Nutzt', 'Zustand', '']] + rows))
        p.h3("Dauerhaft in der Konfiguration (runners)")
        p.pre("\n".join(x['config'] for x in runners), escape=True)
        p.div("Andere Programme nutzen das ALSA-Geraet " + w.tag('code', self.alsa_device()) + ".")
        p.pre('', id='result')

    def part_pins(self, p: b.Page, params={}):
        self.nav(p, "Anschluesse")
        p.h2("Anschluesse")
        p.div(w.svg_inline(self.SCHEMATIC), style="max-width: 900px;")
        p.h3("Vom HAT belegte Pins")
        p(w.table([['Stift', 'GPIO (BCM)', 'Funktion']] + [list(x) for x in self.PINS]))
