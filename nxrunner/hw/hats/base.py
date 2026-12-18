"""
Gemeinsame Basis der HATs fuer den Raspberry Pi
"""
import importlib
import os
import shutil
import subprocess
import sys
import threading

from nwebclient import runner as r
from nwebclient import base as b
from nwebclient import web as w
from nwebclient.runner import op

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


class PiHat(r.BaseJobExecutor):
    """
      Basis fuer HATs am Raspberry Pi: Meldungen, Pruefungen mit Abhilfe-Buttons, config.txt, Befehle per sudo,
      Installationen im Hintergrund. Unterklassen setzen HAT_NAME, BOOT_FEATURES, BOOT_LINES und ACTIONS und
      ueberschreiben check_methods.
    """

    HAT_NAME = 'HAT'
    BOOT_FEATURES = 'Schnittstellen'  # was BOOT_LINES aktiviert, fuer Meldungen
    BOOT_CONFIGS = ['/boot/firmware/config.txt', '/boot/config.txt']
    BOOT_LINES = {}  # Zeile in config.txt -> Erklaerung
    ACTIONS = {}  # Operation -> (Beschriftung, Tooltip) der Buttons in der Abhilfe-Spalte

    def __init__(self, type='hat'):
        super().__init__(type)
        self.messages = []
        self.checks = []
        self.reboot_required = False
        self.busy = None  # laufende Hintergrund-Aktion (z.B. Installation)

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

    def make_dirs(self, path: str) -> bool:
        """ Verzeichnis anlegen, ohne Rechte per 'sudo -n mkdir -p' """
        try:
            os.makedirs(path, exist_ok=True)
            return True
        except PermissionError:
            code, out = self.run_cmd(['mkdir', '-p', path], root=True)
            if code != 0:
                self.msg(ERROR, f"Keine Rechte fuer {path}: nxrunner als root starten oder sudo ohne Passwort "
                                f"erlauben ({out})")
            return code == 0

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

    def boot_lines(self) -> dict:
        """ benoetigte Zeilen in config.txt -> Erklaerung """
        return dict(self.BOOT_LINES)

    def missing_boot_lines(self, path: str) -> list:
        present = [line.strip() for line in read_text(path).splitlines()]
        return [line for line in self.boot_lines() if line not in present]

    def dispatcher(self):
        return self.getParentClass(r.LazyDispatcher)

    # ------------------------------------------------------------------
    # Pruefungen
    # ------------------------------------------------------------------

    def check_methods(self) -> list:
        """ Pruefungen nach check_platform, in dieser Reihenfolge """
        return [self.check_raspberry_pi, self.check_boot_config]

    def check_platform(self) -> dict:
        if sys.platform.startswith('linux'):
            return check_result("Linux", OK, "Laeuft unter Linux.")
        return check_result("Linux", ERROR, f"Plattform {sys.platform}: {self.HAT_NAME} benoetigt Linux.",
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
                                f"{self.BOOT_FEATURES} manuell aktivieren (raspi-config).")
        missing = self.missing_boot_lines(path)
        if missing:
            return check_result("config.txt", ERROR, f"In {path} fehlt: {', '.join(missing)}",
                                "Zeilen eintragen, danach neu starten.", 'setup_boot')
        return check_result("config.txt", OK, f"{self.BOOT_FEATURES}: in {path} eingetragen.")

    def run_checks(self) -> list:
        checks = [self.check_platform()]
        if checks[0]['level'] == ERROR:
            return checks
        for f in self.check_methods():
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
            self.msg(ERROR, f"{self.HAT_NAME} ist noch nicht betriebsbereit: {', '.join(failed)}")
        else:
            self.msg(OK, f"{self.HAT_NAME} ist betriebsbereit.")
        return self.checks

    # ------------------------------------------------------------------
    # Einrichtung
    # ------------------------------------------------------------------

    def setup_boot_config(self) -> bool:
        """ fehlende Zeilen aus boot_lines an config.txt anhaengen, True wenn geaendert """
        path = self.boot_config_path()
        if path is None:
            self.msg(WARN, f"Keine config.txt gefunden, {self.BOOT_FEATURES} bitte manuell aktivieren.")
            return False
        missing = self.missing_boot_lines(path)
        if not missing:
            self.msg(OK, f"{path}: {self.BOOT_FEATURES} sind bereits eingetragen.")
            return False
        text = read_text(path)
        sections = [line.strip() for line in text.splitlines() if line.strip().startswith('[')]
        add = "\n" + ("[all]\n" if sections and sections[-1] != '[all]' else '')  # nicht in z.B. [cm5] landen
        add += f"# {self.HAT_NAME} (nxrunner)\n" + "".join(f"{line}\n" for line in missing)
        if not self.write_file(path, text.rstrip('\n') + "\n" + add):
            return False
        for line in missing:
            self.msg(WARN, f"{path}: '{line}' eingetragen ({self.boot_lines()[line]}).")
        self.reboot_required = True
        self.msg(WARN, f"Neustart des Raspberry Pi erforderlich (sudo reboot), damit {self.BOOT_FEATURES} aktiv werden.")
        return True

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
        threading.Thread(target=run, daemon=True, name=f'{self.type}_background').start()
        return self.success(f"{name} gestartet, Fortschritt unter Meldungen", ui_reload=True)

    def run_step(self, text: str, cmd: list, timeout: int = 600, root: bool = True):
        """ Schritt einer Installation mit Meldung ausfuehren, bei Fehler RuntimeError """
        self.msg(OK, text + " ...")
        code, out = self.run_cmd(cmd, root=root, timeout=timeout)
        if code != 0:
            raise RuntimeError(f"{text}: {out[-500:]}")
        return out

    def pip_install(self, module: str):
        """ Python-Modul per pip installieren (ohne venv mit --user) """
        cmd = [sys.executable, '-m', 'pip', 'install', module]
        if sys.prefix == sys.base_prefix:
            cmd.insert(4, '--user')
        self.msg(OK, f"Python-Modul {module} wird per pip installiert ...")
        code, out = self.run_cmd(cmd, timeout=1800)
        if code != 0 and 'externally-managed' in out:
            self.msg(WARN, "System-Python ist extern verwaltet (PEP 668), Installation mit --break-system-packages.")
            code, out = self.run_cmd(cmd + ['--break-system-packages'], timeout=1800)
        if code != 0:
            raise RuntimeError(out[-500:])
        importlib.invalidate_caches()
        self.msg(OK, f"Python-Modul {module} installiert.")

    @op("Raspberry Pi neu starten", result={'success': 'bool', 'message': 'str'})
    def reboot(self):
        self.msg(WARN, "Raspberry Pi wird neu gestartet.")
        code, out = self.run_cmd(['systemctl', 'reboot'], root=True)
        return self.success("Neustart ausgeloest") if code == 0 else self.fail(f"Neustart fehlgeschlagen: {out}")

    # ------------------------------------------------------------------
    # HTML
    # ------------------------------------------------------------------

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

    def part_messages(self, p: b.Page, params={}):
        self.nav(p, "Meldungen")
        p.h2("Meldungen")
        for level, text in reversed(self.messages):
            p.div(w.badge(level, LEVEL_KIND.get(level, 'default')) + ' ' + w.htmlentities(text))
