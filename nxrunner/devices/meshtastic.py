"""
Meshtastic-Knoten (verschoben aus nxbot.network)

    Config (runners):
        mb: nxrunner.devices.meshtastic:MeshtasticBot(port="/dev/ttyACM0")
        mb: nxrunner.devices.meshtastic:MeshtasticBot(host="192.168.178.50")
        mb: nxrunner.devices.meshtastic:MeshtasticBot(port="/dev/ttyACM0", automations_file="mb_automations.json")

Jobs ueber das Mesh (Port 256 mit Kennung nJ, siehe docs/Meshtastic.md):
    {type: mb, op: send, dest: '!a1b2c3d4', job: {type: ..., ...}}
Job-JSON wird mit raw deflate komprimiert, ueber den CryptRunner (type crypt) verschluesselt und bei Bedarf
in mehrere Pakete zerlegt. Der Empfaenger fuehrt den Job aus und schickt das Ergebnis verschluesselt als
Job {type: mb, op: d, ref: <id>, r: <ergebnis>} zurueck.
"""
import base64
import hashlib
import json
import os
import secrets
import struct
import threading
import time
import zlib
from collections import OrderedDict, deque
from datetime import datetime

from nwebclient import runner as r
from nwebclient import base
from nwebclient import web as w
from nwebclient import dev

from nxrunner.devices.meshtastic_airtime import LoraAirtime, DEFAULT_PRESET
from nxrunner.devices.meshtastic_ui import MeshtasticRadioPages
from nxrunner.devices.meshtastic_settings import MeshtasticSettingsPages
from nxrunner.devices.meshtastic_chat import MeshtasticChatPages
from nxrunner.devices.meshtastic_image import partial_variants
from nxrunner.devices.meshtastic_ops import MeshtasticOpsPages
from nxrunner.devices.meshtastic_remote import MeshtasticRemotePages
from nxrunner.devices.meshtastic_node import MeshtasticNodePages

MDNS_SERVICE = '_meshtastic._tcp.local.'
MAX_MESSAGES = 25
MAX_PACKETS = 200                   # Eintraege im Paket-Log
MAX_DUTY_RETRIES = 60                # Wiederholungen je Paket nach DUTY_CYCLE_LIMIT (bei 60 s Pause ca. 1 h)
MAX_TRACKED = 1000                  # gemerkte IDs gesendeter Pakete (Zuordnung von Routing-Fehlern)
PACKET_OK, PACKET_WARN, PACKET_ERROR = 'ok', 'warn', 'error'
PACKET_LEVEL = {PACKET_OK: 0, PACKET_WARN: 1, PACKET_ERROR: 2}

# Jobs und Bilder laufen auf PRIVATE_APP (256): eigene Portnummern (z.B. 370) kennt die Android-App nicht, sie
# sendet und liest sie als Port 0. Eine 2-Byte-Kennung am Paketanfang trennt Jobs, Bilder und andere private Apps.
PRIVATE_PORT = 256
TEXT_PORT = 1  # TEXT_MESSAGE_APP
PORT_NAMES = {'TEXT_MESSAGE_APP': TEXT_PORT, 'PRIVATE_APP': PRIVATE_PORT}
DATA_PAYLOAD_LEN = 233              # Byte fuer das ganze Data-Protobuf (Meshtastic-Firmware)
MAX_PAYLOAD = 225                   # davon ab: Portnummer (3), Laengenfeld (3) und bitfield (2, setzt neuere Firmware);
                                    # 227 Byte werden ohne Fehlermeldung nicht gesendet (gemessen mit size_test)
PKC_OVERHEAD = 12                   # Direktnachrichten verschluesselt die Firmware per PKI (Nonce + Tag), sonst TOO_LARGE
BROADCAST = ('^all', '!ffffffff', 0xffffffff, None, '')

JOB_PORT = PRIVATE_PORT
JOB_MAGIC = b'nJ'
PROTO_VERSION = 1                   # 1 = raw deflate + Fernet (CryptRunner)
FRAGMENT_HEADER = struct.Struct('<BHBB')   # Version, Nachrichten-ID, Index, Anzahl
FRAGMENT_DATA = MAX_PAYLOAD - len(JOB_MAGIC) - FRAGMENT_HEADER.size
FRAGMENT_TIMEOUT = 300              # s, unvollstaendige Nachrichten verwerfen
MIN_PERIODIC_INTERVAL = 10          # s, kuerzestes Intervall periodischer Nachrichten (Funkzeit)
MAX_TEXT = 200                      # Zeichen, laengere periodische Nachrichten werden gekuerzt
MAX_JOBS = 25                       # gemerkte gesendete/empfangene Jobs

IMAGE_PORT = PRIVATE_PORT
IMAGE_MAGIC = b'nI'
IMAGE_VERSION = 1                   # 1 = progressive JPEG, unverschluesselt
IMAGE_HEADER = struct.Struct('<BHHH')      # Version, Bild-ID, Index, Anzahl
IMAGE_DATA = MAX_PAYLOAD - len(IMAGE_MAGIC) - IMAGE_HEADER.size
IMAGE_RESEND = 2                    # Typ-Byte einer Nachforderung
RESEND_HEADER = struct.Struct('<BH')       # 2, Bild-ID, danach Bereiche
RESEND_RANGE = struct.Struct('<HH')        # erstes fehlendes Paket, Anzahl
MAX_RESEND_RANGES = (MAX_PAYLOAD - len(IMAGE_MAGIC) - RESEND_HEADER.size) // RESEND_RANGE.size
IMAGE_MAX_EDGE = 600
MAX_IMAGES = 10                     # gemerkte gesendete/empfangene Bilder

TEST_MAGIC = b'nT'                   # Groessentest: Kennung, 2 Byte Laenge, Fuellbytes
TEST_SIZES = (50, 100, 150, 200, 220, 223, 224, 225, 226, 227)


def deflate(data: bytes) -> bytes:
    c = zlib.compressobj(9, zlib.DEFLATED, -15)
    return c.compress(data) + c.flush()


def inflate(data: bytes) -> bytes:
    return zlib.decompress(data, -15)


def split_fragments(token: bytes, msg_id: int, chunk: int = FRAGMENT_DATA) -> list:
    """ Nachricht in Pakete mit FRAGMENT_HEADER zerlegen, chunk = Nutzdaten je Paket """
    chunks = [token[i:i + chunk] for i in range(0, len(token), chunk)] or [b'']
    if len(chunks) > 255:
        raise ValueError(f"Nachricht zu gross: {len(token)} Byte")
    return [JOB_MAGIC + FRAGMENT_HEADER.pack(PROTO_VERSION, msg_id, i, len(chunks)) + c
            for i, c in enumerate(chunks)]


def to_ranges(indices) -> list:
    """ sortierte Indizes -> [(start, anzahl), ...], z.B. [2, 3, 4, 9] -> [(2, 3), (9, 1)] """
    ranges = []
    for i in indices:
        if ranges and ranges[-1][0] + ranges[-1][1] == i:
            ranges[-1] = (ranges[-1][0], ranges[-1][1] + 1)
        else:
            ranges.append((i, 1))
    return ranges


def image_fragment(img_id: int, jpeg: bytes, idx: int, count: int, chunk: int = IMAGE_DATA) -> bytes:
    return (IMAGE_MAGIC + IMAGE_HEADER.pack(IMAGE_VERSION, img_id, idx, count)
            + jpeg[idx * chunk:(idx + 1) * chunk])


def size_test_packet(size: int) -> bytes:
    """ Paket fuer den Groessentest: genau size Byte, die Laenge steht im Paket """
    size = max(len(TEST_MAGIC) + 2, min(int(size), DATA_PAYLOAD_LEN))
    head = TEST_MAGIC + struct.pack('<H', size)
    return head + bytes(i % 251 for i in range(size - len(head)))


def prepare_image(data: bytes, max_edge=IMAGE_MAX_EDGE, quality=30, max_bytes=None) -> tuple:
    """
    Bild auf max_edge (laengste Kante) verkleinern und als progressive JPEG ohne Metadaten speichern.
    Ist das Ergebnis groesser als max_bytes, wird die Qualitaet in 5er-Schritten bis 10 gesenkt.

    :return: (jpeg_bytes, (breite, hoehe), qualitaet)
    """
    import io
    from PIL import Image, ImageOps
    im = Image.open(io.BytesIO(data))
    im = ImageOps.exif_transpose(im)          # Handyfotos richtig drehen, danach EXIF verwerfen
    if im.mode not in ('RGB', 'L'):
        im = im.convert('RGB')
    im.thumbnail((max_edge, max_edge), Image.LANCZOS)
    q = int(quality)
    while True:
        out = io.BytesIO()
        im.save(out, 'JPEG', quality=q, progressive=True, optimize=True)
        jpeg = out.getvalue()
        if max_bytes is None or len(jpeg) <= max_bytes or q <= 10:
            return jpeg, im.size, q
        q = max(10, q - 5)


def preview_jpeg(data: bytes):
    """
    Bisher empfangenen Anfang einer progressive JPEG als vollstaendige JPEG liefern (unscharfe Vorschau),
    None wenn noch nichts dekodierbar ist.
    """
    import io
    from PIL import Image, ImageFile
    old = ImageFile.LOAD_TRUNCATED_IMAGES
    ImageFile.LOAD_TRUNCATED_IMAGES = True
    try:
        im = Image.open(io.BytesIO(data))
        im.load()
        out = io.BytesIO()
        im.convert('RGB').save(out, 'JPEG', quality=85)
        return out.getvalue()
    except Exception:
        return None
    finally:
        ImageFile.LOAD_TRUNCATED_IMAGES = old


class MeshtasticBot(MeshtasticRadioPages, MeshtasticSettingsPages, MeshtasticChatPages, MeshtasticOpsPages,
                    MeshtasticRemotePages, MeshtasticNodePages, r.BaseJobExecutor):
    """
    Verbindet sich per Serial, TCP oder BLE mit einem Meshtastic-Knoten, sendet Textnachrichten und meldet
    empfangene Pakete als Event. Fuehrt verschluesselte Jobs anderer MeshtasticBots aus (Port 256).
    """

    MODULES = ['meshtastic']

    gpio = {1: 0x2, 2: 0x4, 3: 0x8, 4: 0x10, 5: 0x20, 6: 0x40, 7: 0x80, 8: 0x100, 9: 0x200, 10: 0x400, 11: 0x800,
            12: 0x1000, 13: 0x2000, 14: 0x4000, 15: 0x8000, 16: 0x10000, 17: 0x20000, 18: 0x40000, 19: 0x80000,
            20: 0x100000, 21: 0x200000, 22: 0x400000, 23: 0x800000, 24: 0x1000000, 25: 0x2000000, 26: 0x4000000,
            27: 0x8000000, 28: 0x10000000, 29: 0x20000000, 30: 0x40000000, 31: 0x80000000, 32: 0x100000000,
            33: 0x200000000, 34: 0x400000000, 35: 0x800000000, 36: 0x1000000000, 37: 0x2000000000, 38: 0x4000000000,
            39: 0x8000000000, 40: 0x10000000000, 41: 0x20000000000, 42: 0x40000000000, 43: 0x80000000000,
            44: 0x100000000000}

    def __init__(self, host=None, port=None, max_fragments=16, max_age=600, fragment_delay=3.0,
                 image_quality=30, max_image_fragments=200, image_resend_timeout=20, image_min_complete=0.9,
                 image_max_rounds=3, automations_file=None, max_payload=MAX_PAYLOAD,
                 duty_pause=60):
        """
        :param max_fragments: maximale Pakete je Nachricht (Job oder Ergebnis)
        :param max_age: s, aeltere Nachrichten (Fernet-Zeitstempel des Senders) werden verworfen, None = aus
        :param fragment_delay: s Pause zwischen den Paketen einer Nachricht; ein volles Paket braucht auf LongFast ca.
                               2,5 s Funkzeit, bei kuerzerer Pause laeuft die Sendewarteschlange ueber (ohne Fehler)
        :param image_quality: JPEG-Qualitaet fuer Bilder, 1-95
        :param max_image_fragments: maximale Pakete je Bild (je 216 Byte), die Qualitaet wird notfalls gesenkt
        Jobs und Bilder laufen auf Port 256 (PRIVATE_APP), getrennt durch die Kennung nJ bzw. nI.
        :param image_resend_timeout: s ohne neues Paket, nach denen ein unvollstaendiges Bild geprueft wird
        :param image_min_complete: Anteil des lueckenlosen Anfangs (0-1), ab dem nichts nachgefordert wird
        :param image_max_rounds: maximale Nachforderungen je Bild (Empfaenger) bzw. je Bild und Anfrager (Sender)
        :param automations_file: JSON-Datei fuer die Automations (periodische Nachrichten), None = nur im Speicher
        :param max_payload: Byte je Paket auf Port 256 (hoechstens 225); kleiner waehlen, wenn grosse Pakete nicht
                            ankommen, die Grenze misst op size_test. Empfaenger brauchen keine Einstellung.
        :param duty_pause: s, die nach DUTY_CYCLE_LIMIT des Geraets mit dem Senden gewartet wird; abgelehnte Pakete
                           werden danach erneut gesendet (die Pruefung macht allein die Firmware)
        """
        super().__init__('mb')
        self.iface = None
        self.target = None
        self.connect_error = None
        self.last = ''
        self.messages = deque(maxlen=MAX_MESSAGES)
        self.packet_log = deque(maxlen=MAX_PACKETS)  # alle eingehenden Pakete, neueste zuerst
        self.packet_errors = 0
        self._tracked = OrderedDict()           # Paket-ID -> dict(label, track), fuer Routing-Fehler
        self.receive_count = 0
        self.max_fragments = int(max_fragments)
        self.max_payload = max(32, min(int(max_payload), MAX_PAYLOAD))
        self.airtime = LoraAirtime()             # nur Anzeige der Sendezeit je Paket
        self.duty_pause = float(duty_pause)
        self.duty_paused_until = 0.0
        self.duty_errors = 0
        self._duty_retry = []                   # nach DUTY_CYCLE_LIMIT erneut zu sendende Pakete (tracked-Infos)
        self._duty_retry_running = False
        self.radio_stats = {}                   # letzte Telemetrie des eigenen Knotens je Art
        self.fragment_chunk = self.max_payload - len(JOB_MAGIC) - FRAGMENT_HEADER.size
        self.image_chunk = self.max_payload - len(IMAGE_MAGIC) - IMAGE_HEADER.size
        self.max_age = max_age
        self.fragment_delay = float(fragment_delay)
        self.sent_jobs = OrderedDict()          # msg_id -> dict(time, dest, job, fragments, replies)
        self.received_jobs = deque(maxlen=MAX_JOBS)
        self._partial = {}                      # (from, msg_id) -> dict(time, count, parts)
        self._seen = {}                         # sha256(token) -> time, gegen Wiederholung
        self.image_quality = int(image_quality)
        self.max_image_fragments = int(max_image_fragments)
        self.image_resend_timeout = float(image_resend_timeout)
        self.image_min_complete = float(image_min_complete)
        self.image_max_rounds = int(image_max_rounds)
        self._image_watch_running = False
        self.sent_images = OrderedDict()        # img_id -> dict(time, dest, jpeg, size, fragments, sent)
        self.received_images = OrderedDict()    # (from, img_id) -> dict(time, src, count, parts, done)
        self._lock = threading.Lock()
        self.automations_file = automations_file
        self.periodic_items = []                # dict(id, interval, mode, text, job_type, job_op, job_key, dest, ...)
        self._periodic_thread = None
        self._periodic_stop = threading.Event()
        self.load_automations()
        self.define_vars('receive_count')
        self.define_event('on_message')
        self.define_event('on_result')
        self.define_event('on_image')
        self.define_sig(dev.PStr('message', 'Hello Node')).set_description('Sendet eine Textnachricht über Meshtastic').r(success=bool, message=str)
        self.define_sig(dev.PStr('op', 'send'), dev.PStr('dest', '^all'), dev.PStr('job', '{"type": "ping"}')).set_description(
            f'Job verschlüsselt über Port {JOB_PORT} an einen anderen MeshtasticBot senden').r(success=bool, message=str, id=int, fragments=int)
        if port is not None:
            self.connect_serial(port)
        if host is not None:
            self.connect_tcp(host)

    def sendText(self, message, dest='^all'):
        if not self.is_connected():
            return self.fail("Nicht verbunden")
        self.iface.sendText(message, destinationId=dest or '^all')
        self.chat_sent(message, dest or '^all')
        return self.success()

    # --- Automations: periodische Nachrichten -------------------------------------------------------

    def load_automations(self):
        if not self.automations_file or not os.path.exists(self.automations_file):
            return
        try:
            with open(self.automations_file, encoding='utf-8') as f:
                items = json.load(f).get('periodic', [])
        except (OSError, ValueError) as e:
            self.error(f"Automations aus {self.automations_file} nicht lesbar: {e}")
            return
        now = time.time()
        for item in items:
            item.update(next=now + float(item['interval']), last=None, last_text=None, last_error=None, count=0)
        self.periodic_items = items
        if items:
            self._start_periodic()

    def save_automations(self):
        if not self.automations_file:
            return
        keep = ('id', 'interval', 'mode', 'text', 'job_type', 'job_op', 'job_key', 'dest', 'active')
        with self._lock:
            items = [{k: item.get(k) for k in keep} for item in self.periodic_items]
        try:
            with open(self.automations_file, 'w', encoding='utf-8') as f:
                json.dump({'periodic': items}, f, indent=2, ensure_ascii=False)
        except OSError as e:
            self.error(f"Automations nicht speicherbar: {e}")

    def _start_periodic(self):
        """ ein Thread fuer alle periodischen Nachrichten, prueft jede Sekunde, was faellig ist """
        if self._periodic_thread is not None and self._periodic_thread.is_alive():
            return
        self._periodic_stop.clear()
        self._periodic_thread = threading.Thread(target=self._periodic_loop, name='mb_periodic', daemon=True)
        self._periodic_thread.start()

    def _periodic_loop(self):
        while not self._periodic_stop.wait(1):
            if self.periodic_paused:
                continue  # Ops: periodisches Senden angehalten
            now = time.time()
            with self._lock:
                due = [item for item in self.periodic_items if item.get('active', True) and item['next'] <= now]
                for item in due:
                    item['next'] = now + float(item['interval'])
            for item in due:
                self.run_periodic_item(item)

    def _periodic_item(self, item_id):
        with self._lock:
            return next((item for item in self.periodic_items if item['id'] == item_id), None)

    def periodic_job(self, item) -> dict:
        """ Job-Daten: job_op ist das Label einer direkt aufrufbaren Signatur (siehe ui_form_job), sonst op """
        dispatcher = self.getParentClass(r.LazyDispatcher)
        if dispatcher is not None:
            try:
                runner = dispatcher.get_runner(item['job_type'])
                for sig in getattr(runner, 'signatures', None) or []:
                    if sig.is_direct_callable() and sig.label() == item['job_op']:
                        return {**sig.job(), 'type': item['job_type']}
            except Exception:
                pass
        return {'type': item['job_type'], 'op': item['job_op']}

    def periodic_text(self, item) -> str:
        """ Text der Nachricht: fest oder {value} im Text durch das Feld job_key des Job-Ergebnisses ersetzt """
        if item['mode'] != 'job':
            return item['text']
        result = self.getRoot().execute(self.periodic_job(item))
        if item.get('job_key'):
            if not isinstance(result, dict) or item['job_key'] not in result:
                raise ValueError(f"Feld {item['job_key']} fehlt im Ergebnis: {self.short_text(result)}")
            value = result[item['job_key']]
        else:
            value = result
        if not isinstance(value, str):
            value = json.dumps(value, default=str, ensure_ascii=False)
        template = item.get('text') or '{value}'
        return template.replace('{value}', value) if '{value}' in template else f"{template} {value}"

    @staticmethod
    def short_text(value, limit=80) -> str:
        text = value if isinstance(value, str) else json.dumps(value, default=str, ensure_ascii=False)
        return text if len(text) <= limit else text[:limit] + '…'

    def run_periodic_item(self, item):
        try:
            text = self.periodic_text(item)[:MAX_TEXT]
            res = self.sendText(text, item.get('dest'))
            error = None if res.get('success') else res.get('message', 'Fehler')
        except Exception as e:
            text, error = None, str(e)
        with self._lock:
            item.update(last=datetime.now(), last_text=text, last_error=error)
            if error is None:
                item['count'] = item.get('count', 0) + 1
        if error is not None:
            self.error(f"Periodische Nachricht {item['id']}: {error}")
            return self.fail(error)
        return self.success(f"gesendet: {text}", text=text)

    def execute_add_periodic(self, data):
        try:
            interval = float(data.get('interval') or 0)
        except ValueError:
            return self.fail("interval muss eine Zahl (Sekunden) sein")
        if interval < MIN_PERIODIC_INTERVAL:
            return self.fail(f"Intervall mindestens {MIN_PERIODIC_INTERVAL} s")
        mode = data.get('mode') or 'text'
        if mode not in ('text', 'job'):
            return self.fail("mode muss text oder job sein")
        item = dict(id=secrets.token_hex(4), interval=interval, mode=mode, text=str(data.get('text') or '').strip(),
                    job_type=str(data.get('job_type') or '').strip(), job_op=str(data.get('job_op') or '').strip(),
                    job_key=str(data.get('job_key') or '').strip(), dest=str(data.get('dest') or '^all').strip(),
                    active=True, next=time.time() + interval, last=None, last_text=None, last_error=None, count=0)
        if mode == 'text' and not item['text']:
            return self.fail("Text fehlt")
        if mode == 'job' and not (item['job_type'] and item['job_op']):
            return self.fail("Job (Type und Aufruf) auswählen")
        with self._lock:
            self.periodic_items.append(item)
        self.save_automations()
        self._start_periodic()
        return self.success("Periodische Nachricht angelegt", id=item['id'], ui_reload=True)

    def execute_remove_periodic(self, data):
        item = self._periodic_item(data.get('id'))
        if item is None:
            return self.fail("Unbekannte id")
        with self._lock:
            self.periodic_items.remove(item)
        self.save_automations()
        return self.success("entfernt", ui_reload=True)

    def execute_toggle_periodic(self, data):
        item = self._periodic_item(data.get('id'))
        if item is None:
            return self.fail("Unbekannte id")
        with self._lock:
            item['active'] = not item.get('active', True)
            item['next'] = time.time() + float(item['interval'])
        self.save_automations()
        return self.success("aktiv" if item['active'] else "pausiert", ui_reload=True)

    def execute_run_periodic(self, data):
        """ Nachricht sofort senden (zum Testen), der Takt bleibt """
        item = self._periodic_item(data.get('id'))
        if item is None:
            return self.fail("Unbekannte id")
        return {**self.run_periodic_item(item), 'ui_reload': True}

    @staticmethod
    def portnum(packet):
        """ Portnummer als int, bekannte Ports liefert meshtastic als Namen (z.B. TEXT_MESSAGE_APP) """
        pn = packet.get('decoded', {}).get('portnum')
        if isinstance(pn, int):
            return pn
        if pn in PORT_NAMES:
            return PORT_NAMES[pn]
        try:
            return int(pn)
        except (TypeError, ValueError):
            pass
        raw = packet.get('raw')
        if raw is not None and hasattr(raw, 'decoded'):
            return int(raw.decoded.portnum)
        return pn

    def onReceive(self, packet, interface=None):
        """called when a packet arrives"""
        if interface is not None and self.iface is not None and interface is not self.iface:
            return  # Paket eines anderen Interfaces im selben Prozess
        entry = None
        try:
            self.receive_count += 1
            self.last = str(packet)
            self.info(f"Received: {packet}")
            entry = self.log_packet(packet)
            self.dispatch_packet(packet, entry)
        except Exception as e:
            self.error(e)
            if entry is not None:
                self.mark_packet(entry, PACKET_ERROR, f"{type(e).__name__}: {e}")

    def dispatch_packet(self, packet, entry):
        """ Paket je nach Port verarbeiten, entry ist der Eintrag im Paket-Log """
        pn = self.portnum(packet)
        if pn == PRIVATE_PORT:
            self.dispatch_private(packet, entry)
        elif pn == TEXT_PORT:
            entry['kind'] = 'Text'
            message = packet['decoded']['payload'].decode('utf-8')
            from_id = packet.get('fromId')
            self.last = message
            self.messages.appendleft(dict(time=datetime.now(), from_id=from_id, sender=self.node_name(from_id),
                                          text=message, snr=packet.get('rxSnr'), rssi=packet.get('rxRssi')))
            self.chat_received(packet, message)
            self.emit_event('on_message', message=f'{message}')
        else:
            self.check_routing(packet, entry)
            self.check_telemetry(packet)
            self.emit_event('on_message', message=f'{packet}')

    def check_telemetry(self, packet):
        """ letzte Telemetrie des eigenen Knotens fuer die Seite Funkstatus merken """
        decoded = packet.get('decoded') or {}
        if decoded.get('portnum') != 'TELEMETRY_APP' or packet.get('from') != self.my_node_num():
            return
        telemetry = decoded.get('telemetry') or {}
        for key in ('localStats', 'deviceMetrics'):
            stats = telemetry.get(key)
            if not stats:
                continue
            self.radio_stats[key] = dict(stats, time=datetime.now())

    def check_routing(self, packet, entry):
        """ ROUTING_APP mit errorReason: das Funkmodul meldet, dass ein Paket nicht gesendet/zugestellt wurde """
        decoded = packet.get('decoded') or {}
        if decoded.get('portnum') != 'ROUTING_APP':
            return
        entry['kind'] = 'Routing'
        reason = (decoded.get('routing') or {}).get('errorReason')
        if reason and reason != 'NONE':
            request_id = decoded.get('requestId')
            info = self.reject_packet(request_id, reason)
            note = f"Routing-Fehler {reason} für " + (info['label'] if info else f"Paket {request_id}")
            if reason == 'DUTY_CYCLE_LIMIT':
                self.duty_limit_hit()
                if info is not None and self.retry_later(info):
                    note += f", wird nach der Pause erneut gesendet"
            self.mark_packet(entry, PACKET_ERROR, note)

    def track_packet(self, packet_id, label, track=None, resend=None, retries=0):
        """
        ID eines gesendeten Pakets merken, um spaetere Routing-Fehler zuordnen zu koennen
        :param resend: (Paket, Ziel, Port) zum erneuten Senden nach DUTY_CYCLE_LIMIT
        """
        if packet_id is None:
            return
        with self._lock:
            self._tracked[packet_id] = dict(label=label, track=track, resend=resend, retries=retries)
            while len(self._tracked) > MAX_TRACKED:
                self._tracked.popitem(last=False)

    def reject_packet(self, packet_id, reason):
        """ Routing-Fehler beim gesendeten Paket vermerken, :return: dessen tracked-Info oder None """
        with self._lock:
            info = self._tracked.get(packet_id)
            if info is None:
                return None
            track = info['track']
            if track is not None:
                rejected = track.setdefault('rejected', {})
                rejected[reason] = rejected.get(reason, 0) + 1
        return info

    # --- Duty Cycle: die Firmware prueft, der Bot wartet nur -----------------------------------------

    def duty_limit_hit(self):
        """ DUTY_CYCLE_LIMIT vom Geraet: duty_pause lang nichts senden """
        with self._lock:
            self.duty_errors += 1
            self.duty_paused_until = max(self.duty_paused_until, time.time() + self.duty_pause)
        self.info(f"DUTY_CYCLE_LIMIT: Senden pausiert bis {datetime.fromtimestamp(self.duty_paused_until):%H:%M:%S}")

    def duty_wait(self) -> float:
        """ s bis zum Ende der Pause, 0 = senden erlaubt """
        return max(0.0, self.duty_paused_until - time.time())

    def wait_for_duty(self):
        while self.duty_wait() > 0:
            time.sleep(min(self.duty_wait(), 1.0))

    def retry_later(self, info) -> bool:
        """ abgelehntes Paket nach der Pause erneut senden, :return: False bei zu vielen Versuchen """
        if info.get('resend') is None or info.get('retries', 0) >= MAX_DUTY_RETRIES:
            return False
        with self._lock:
            self._duty_retry.append(info)
            if self._duty_retry_running:
                return True
            self._duty_retry_running = True
        threading.Thread(target=self._duty_retry_loop, name='mb_duty_retry', daemon=True).start()
        return True

    def _duty_retry_loop(self):
        while True:
            self.wait_for_duty()
            with self._lock:
                if not self._duty_retry:
                    self._duty_retry_running = False
                    return
                info = self._duty_retry.pop(0)
            frag, dest, port = info['resend']
            try:
                sent = self.iface.sendData(frag, destinationId=dest, portNum=port)
                self.track_packet(getattr(sent, 'id', None), info['label'], info['track'], info['resend'],
                                  info.get('retries', 0) + 1)
            except Exception as e:
                self.error(f"Wiederholung von {info['label']} fehlgeschlagen: {e}")
            if self.fragment_delay > 0:
                time.sleep(self.fragment_delay)

    def duty_text(self) -> str:
        """ Hinweis fuer die Oberflaeche, leer wenn nicht pausiert und nichts wartet """
        waiting = len(self._duty_retry)
        if self.duty_wait() <= 0 and not waiting:
            return ''
        until = datetime.fromtimestamp(self.duty_paused_until).strftime('%H:%M:%S')
        return w.badge(f"DUTY_CYCLE_LIMIT: Senden pausiert bis {until}, {waiting} Pakete warten", kind='warn',
                       hint="Die Firmware hat die erlaubte Sendezeit erreicht; danach wird erneut gesendet")

    @staticmethod
    def rejected_text(entry) -> str:
        """ Badge mit der Anzahl abgelehnter Pakete und den Gruenden, leer ohne Ablehnungen """
        rejected = dict(entry.get('rejected') or {})
        if not rejected:
            return ''
        reasons = ', '.join(f"{w.s(k)} {v}" for k, v in rejected.items())
        return ' ' + w.badge(f"{sum(rejected.values())} vom Funkmodul abgelehnt", kind='error',
                             hint="Das Funkmodul hat diese Pakete per Routing-Fehler zurückgewiesen") + f" ({reasons})"

    def dispatch_private(self, packet, entry):
        """ Port 256: Jobs (nJ), Bilder (nI), sonst andere private App """
        payload = packet['decoded'].get('payload', b'')
        if payload.startswith(JOB_MAGIC):
            entry['kind'] = 'Job'
            note = self.receive_fragment(packet, entry)
        elif payload.startswith(IMAGE_MAGIC):
            entry['kind'] = 'Bild'
            note = self.receive_image_fragment(packet)
        elif payload.startswith(TEST_MAGIC):
            entry['kind'] = 'Größentest'
            self.mark_packet(entry, PACKET_OK, f"{len(payload)} Byte angekommen")
            note = None
        else:
            entry['kind'] = 'privat'
            note = f"unbekannte Kennung {payload[:2]!r}, ignoriert"
        if note:
            self.mark_packet(entry, PACKET_WARN, note)

    # --- Paket-Log ------------------------------------------------------------------------------------

    @staticmethod
    def payload_size(packet):
        decoded = packet.get('decoded') or {}
        data = decoded.get('payload')
        if data is None:
            data = getattr(packet.get('raw'), 'encrypted', None) or packet.get('encrypted')
            if isinstance(data, str):     # MessageToDict liefert bytes als Base64
                return len(data) * 3 // 4
        return len(data) if isinstance(data, (bytes, bytearray, str)) else None

    @staticmethod
    def packet_text(packet, limit=2000) -> str:
        text = str({k: v for k, v in packet.items() if k != 'raw'})
        return text if len(text) <= limit else text[:limit] + '…'

    @staticmethod
    def hops(packet):
        start, limit = packet.get('hopStart'), packet.get('hopLimit')
        return start - limit if isinstance(start, int) and isinstance(limit, int) else None

    def log_packet(self, packet) -> dict:
        """ Paket im Paket-Log vermerken, Pakete ohne decoded (nicht entschluesselbar) gelten als fehlerhaft """
        decoded = packet.get('decoded') or {}
        entry = dict(time=datetime.now(), id=packet.get('id'), from_id=packet.get('fromId') or packet.get('from'),
                     to_id=packet.get('toId') or packet.get('to'), port=decoded.get('portnum'), kind='',
                     size=self.payload_size(packet), snr=packet.get('rxSnr'), rssi=packet.get('rxRssi'),
                     hops=self.hops(packet), channel=packet.get('channel'), status=PACKET_OK, notes=[],
                     raw=self.packet_text(packet))
        with self._lock:
            self.packet_log.appendleft(entry)
        if not decoded:
            self.mark_packet(entry, PACKET_ERROR, "nicht entschlüsselt (anderer Kanal/Schlüssel?)"
                             if 'encrypted' in packet else "ohne Inhalt (decoded fehlt)")
        return entry

    def mark_packet(self, entry, status, note):
        """ Status nur verschaerfen (ok -> warn -> error), Hinweise sammeln """
        if entry is None:
            return
        with self._lock:
            if PACKET_LEVEL[status] > PACKET_LEVEL[entry['status']]:
                if status == PACKET_ERROR:
                    self.packet_errors += 1
                entry['status'] = status
            entry['notes'].append(str(note))

    def execute_clear_packets(self, data):
        with self._lock:
            self.packet_log.clear()
            self.packet_errors = 0
        return self.success("Paket-Log geleert", ui_reload=True)

    def execute_size_test(self, data):
        """
        Groessentest: Pakete verschiedener Groesse auf Port 256 senden. Der Empfaenger zeigt im Paket-Log,
        welche angekommen sind (Art Groessentest); die groesste angekommene Groesse ist ein gutes max_payload.
        sizes = Byte-Zahlen mit Komma, delay = s zwischen den Paketen (Standard 3, damit die Sendewarteschlange
        des Funkmoduls nicht ueberlaeuft)
        """
        if not self.is_connected():
            return self.fail("Nicht verbunden")
        try:
            sizes = [int(x) for x in str(data.get('sizes') or '').replace(' ', '').split(',') if x] or list(TEST_SIZES)
            delay = float(3 if data.get('delay') in (None, '') else data['delay'])
        except ValueError:
            return self.fail("sizes: Zahlen mit Komma, delay: Sekunden")
        frags = [size_test_packet(n) for n in sizes]
        dest = data.get('dest') or '^all'
        threading.Thread(target=self._send_fragments,
                         args=(frags, dest, PRIVATE_PORT, None, None, "Größentest", delay), daemon=True).start()
        return self.success(f"{len(frags)} Testpakete an {dest}: {', '.join(str(len(f)) for f in frags)} Byte, "
                            f"Dauer ca. {round(len(frags) * delay)} s", sizes=[len(f) for f in frags])

    # --- Jobs ueber das Mesh (Port 256, Kennung nJ) ---------------------------------------------------

    def has_crypt(self) -> bool:
        root = self.getRoot()
        try:
            return 'crypt' in getattr(root, 'jobexecutor', root)
        except TypeError:
            return False

    def crypt(self, op: str, data: bytes) -> bytes:
        """ Bytes ueber den CryptRunner ver-/entschluesseln (op encrypt_file / decrypt_file) """
        root = self.getRoot()
        ex = getattr(root, 'jobexecutor', root)
        res = ex.execute(dict(type='crypt', op=op, data=base64.b64encode(data).decode('ascii')))
        if not isinstance(res, dict) or not res.get('success', False):
            raise RuntimeError(f"crypt {op}: " + str(res.get('message') if isinstance(res, dict) else res))
        return base64.b64decode(res['value'])

    def encode_message(self, job: dict) -> bytes:
        """ Job -> raw deflate -> Fernet, Ergebnis ist der Fernet-Token als Binaerdaten (ohne Base64) """
        token_b64url = self.crypt('encrypt_file', deflate(json.dumps(job, separators=(',', ':'), default=str).encode()))
        return base64.urlsafe_b64decode(token_b64url)

    def decode_message(self, token: bytes) -> dict:
        """ Umkehrung von encode_message, wirft bei falschem Schluessel, zu alter Nachricht oder ungueltigem JSON """
        plain = self.crypt('decrypt_file', base64.urlsafe_b64encode(token))
        if self.max_age is not None:
            sent = struct.unpack('>Q', token[1:9])[0]  # Fernet-Zeitstempel, durch das HMAC geschuetzt
            if abs(time.time() - sent) > float(self.max_age):
                raise ValueError(f"Nachricht zu alt ({int(time.time() - sent)} s)")
        job = json.loads(inflate(plain).decode('utf-8'))
        if not isinstance(job, dict):
            raise ValueError("Job ist kein JSON-Objekt")
        return job

    def send_job(self, job: dict, dest='^all', ref=None):
        """
        Job verschluesselt an dest senden, das Senden der Pakete laeuft im Hintergrund.

        :param ref: bei Antworten die ID des beantworteten Jobs (nur zur Anzeige)
        :return: dict mit id und fragments
        """
        if not self.is_connected():
            return self.fail("Nicht verbunden")
        try:
            token = self.encode_message(job)
        except Exception as e:
            return self.fail(str(e))
        msg_id = secrets.randbits(16)
        frags = split_fragments(token, msg_id, self.chunk_for(dest, self.fragment_chunk))
        if len(frags) > self.max_fragments:
            return self.fail(f"Nachricht zu gross: {len(frags)} Pakete, erlaubt {self.max_fragments}",
                             fragments=len(frags))
        entry = None
        if ref is None:
            entry = dict(time=datetime.now(), dest=dest, job=job, fragments=len(frags), size=len(token), replies=[])
            with self._lock:
                self.sent_jobs[msg_id] = entry
                while len(self.sent_jobs) > MAX_JOBS:
                    self.sent_jobs.popitem(last=False)
        label = f"Job {msg_id}" if ref is None else f"Ergebnis zu Job {ref}"
        threading.Thread(target=self._send_fragments, args=(frags, dest, JOB_PORT, None, entry, label),
                         daemon=True).start()
        return self.success(id=msg_id, fragments=len(frags), size=len(token))

    @staticmethod
    def is_broadcast(dest) -> bool:
        return dest in BROADCAST

    @classmethod
    def chunk_for(cls, dest, chunk: int) -> int:
        """ Nutzdaten je Paket: Direktnachrichten sind wegen der PKI-Verschluesselung 12 Byte kleiner """
        return chunk if cls.is_broadcast(dest) else chunk - PKC_OVERHEAD

    def _send_fragments(self, frags, dest, port=JOB_PORT, progress=None, track=None, label='', delay=None):
        """
        :param delay: s Pause zwischen den Paketen, None = fragment_delay
        :param progress: dict, dessen Feld sent die Anzahl an das Funkmodul uebergebener Pakete bekommt
        :param track: dict, das abgelehnte Pakete (Routing-Fehler) gezaehlt bekommt, Standard progress
        :param label: Beschreibung der Nachricht fuer das Paket-Log, z.B. Bild 1234
        """
        track = progress if track is None else track
        delay = self.fragment_delay if delay is None else float(delay)
        generation = self.transfer_begin()
        try:
            self._send_fragment_list(frags, dest, port, progress, track, label, delay, generation)
        finally:
            self.transfer_end()

    def _send_fragment_list(self, frags, dest, port, progress, track, label, delay, generation):
        for i, frag in enumerate(frags):
            if i > 0 and delay > 0:
                time.sleep(delay)
            if self.transfer_cancelled(generation):
                self.info(f"{label}: abgebrochen nach {i}/{len(frags)} Paketen (Ops)")
                if progress is not None:
                    progress['error'] = f"abgebrochen nach {i}/{len(frags)} Paketen"
                return
            try:
                self.wait_for_duty()
                sent = self.iface.sendData(frag, destinationId=dest, portNum=port)
                self.track_packet(getattr(sent, 'id', None), f"{label} Paket {i + 1}/{len(frags)}", track,
                                  (frag, dest, port))
            except Exception as e:
                self.error(f"Senden von Paket {i + 1}/{len(frags)} fehlgeschlagen: {e}")
                if progress is not None:
                    progress['error'] = str(e)
                return
            if progress is not None:
                progress['sent'] = i + 1

    # --- Bilder (Port 256, Kennung nI) ----------------------------------------------------------------

    def send_image(self, data: bytes, dest='^all', quality=None):
        """
        Bild verkleinern (laengste Kante 600 px), als progressive JPEG komprimieren und in Paketen senden.
        Die Pakete gehen in Reihenfolge raus, der Empfaenger zeigt schon nach den ersten eine unscharfe Vorschau.
        """
        if not self.is_connected():
            return self.fail("Nicht verbunden")
        chunk = self.chunk_for(dest, self.image_chunk)
        try:
            jpeg, size, q = prepare_image(data, quality=quality or self.image_quality,
                                          max_bytes=self.max_image_fragments * chunk)
        except Exception as e:
            return self.fail(f"Bild nicht lesbar: {e}")
        count = -(-len(jpeg) // chunk)
        if count > self.max_image_fragments:
            return self.fail(f"Bild zu gross: {count} Pakete, erlaubt {self.max_image_fragments}")
        img_id = secrets.randbits(16)
        frags = [image_fragment(img_id, jpeg, i, count, chunk) for i in range(count)]
        entry = dict(time=datetime.now(), dest=dest, jpeg=jpeg, size=size, quality=q, fragments=count, sent=0,
                     resent=0, requests={}, chunk=chunk)
        with self._lock:
            self.sent_images[img_id] = entry
            while len(self.sent_images) > MAX_IMAGES:
                self.sent_images.popitem(last=False)
        threading.Thread(target=self._send_fragments, args=(frags, dest, IMAGE_PORT, entry, None, f"Bild {img_id}"),
                         daemon=True).start()
        return self.success(id=img_id, bytes=len(jpeg), fragments=count, width=size[0], height=size[1], quality=q,
                            seconds=round(count * max(self.fragment_delay, 0.1)),
                            airtime=round(count * self.airtime.packet_airtime(self.max_payload, dest not in BROADCAST)))

    def execute_send_image(self, data):
        """ data = Bild als Base64 oder Data-URL """
        raw = data.get('data')
        if not raw:
            return self.fail("Parameter data fehlt (Bild als Base64)")
        if isinstance(raw, str):
            if raw.startswith('data:') and ',' in raw:
                raw = raw.split(',', 1)[1]
            try:
                raw = base64.b64decode(raw)
            except ValueError as e:
                return self.fail(f"data ist kein Base64: {e}")
        q = data.get('quality')
        return self.send_image(raw, dest=data.get('dest') or '^all', quality=int(q) if q else None)

    def receive_image_fragment(self, packet):
        payload = packet['decoded'].get('payload', b'')
        """ :return: None oder Grund, warum das Paket verworfen wurde """
        if not payload.startswith(IMAGE_MAGIC):
            return "keine Bild-Kennung"  # andere private App auf Port 256
        payload = payload[len(IMAGE_MAGIC):]
        if payload[:1] == bytes([IMAGE_RESEND]):
            return self.handle_resend_request(packet, payload)
        if len(payload) < IMAGE_HEADER.size:
            return f"Bild-Paket zu kurz ({len(payload)} Byte)"
        ver, img_id, idx, count = IMAGE_HEADER.unpack(payload[:IMAGE_HEADER.size])
        if ver != IMAGE_VERSION or count == 0 or idx >= count or count > self.max_image_fragments:
            note = f"Bild-Paket verworfen: ver={ver} idx={idx} count={count}"
            self.info(note)
            return note
        sender = packet.get('from', packet.get('fromId'))
        with self._lock:
            entry = self.received_images.get((sender, img_id))
            if entry is None or entry['count'] != count:
                entry = dict(time=datetime.now(), src=packet.get('fromId'), sender=sender, id=img_id, count=count,
                             parts={}, done=False, state=None, rounds=0, requested=0)
                self.received_images[(sender, img_id)] = entry
                while len(self.received_images) > MAX_IMAGES:
                    self.received_images.popitem(last=False)
            entry['parts'][idx] = payload[IMAGE_HEADER.size:]
            entry['last'] = datetime.now()
            entry['last_ts'] = time.time()
            complete = not entry['done'] and len(entry['parts']) == count
            if complete:
                entry['done'] = True
            finished = not complete and entry['state'] is not None
        if complete:
            self.emit_event('on_image', src=entry['src'], id=img_id, bytes=len(self.image_data(entry)))
        elif finished:
            self.finish_partial_image(entry)  # spaetes Paket nach Abschluss: aufgefuelltes Bild erneuern
        else:
            self._start_image_watch()

    # Nachforderung: Der Empfaenger prueft unvollstaendige Bilder, sobald image_resend_timeout lang kein Paket
    # kam. Ist der lueckenlose Anfang kleiner als image_min_complete, fordert er die fehlenden Pakete beim
    # Sender an (hoechstens image_max_rounds mal), sonst gibt er sich mit der Vorschau zufrieden.

    def _start_image_watch(self):
        with self._lock:
            if self._image_watch_running:
                return
            self._image_watch_running = True
        threading.Thread(target=self._image_watch, daemon=True).start()

    def _image_watch(self):
        while True:
            time.sleep(max(0.05, min(1.0, self.image_resend_timeout / 4)))
            now = time.time()
            with self._lock:
                pending = [e for e in self.received_images.values() if not e['done'] and e['state'] is None]
                if not pending:
                    self._image_watch_running = False
                    return
                due = [e for e in pending if now - e['last_ts'] >= self.image_resend_timeout]
            for entry in due:
                self.check_image(entry)

    def check_image(self, entry):
        """ unvollstaendiges Bild bewerten und bei zu vielen Verlusten fehlende Pakete nachfordern """
        with self._lock:
            count, parts = entry['count'], entry['parts']
            usable = self.contiguous_parts(entry) / count
            if entry['done'] or entry['state'] is not None:
                return
            if usable >= self.image_min_complete:
                entry['state'] = 'accepted'
            elif entry['rounds'] >= self.image_max_rounds:
                entry['state'] = 'given_up'
            finished = entry['state'] is not None
        if finished:
            self.finish_partial_image(entry)
            return
        with self._lock:
            ranges = to_ranges(i for i in range(count) if i not in parts)[:MAX_RESEND_RANGES]
            entry['rounds'] += 1
            entry['requested'] += sum(n for _, n in ranges)
            entry['last_ts'] = time.time()       # naechste Pruefung erst nach erneutem Timeout
        request = IMAGE_MAGIC + RESEND_HEADER.pack(IMAGE_RESEND, entry['id']) + b''.join(RESEND_RANGE.pack(*r) for r in ranges)
        self.info(f"Bild {entry['id']} von {entry['src']}: {int(usable * 100)} % nutzbar, fordere "
                  f"{sum(n for _, n in ranges)} Pakete nach (Runde {entry['rounds']})")
        try:
            self.iface.sendData(request, destinationId=entry['sender'], portNum=IMAGE_PORT)
        except Exception as e:
            self.error(f"Nachforderung fehlgeschlagen: {e}")

    def handle_resend_request(self, packet, payload: bytes):
        """ Sender: angeforderte Pakete eines gesendeten Bildes erneut an den Anfrager senden """
        if len(payload) < RESEND_HEADER.size:
            return "Nachforderung zu kurz"
        _, img_id = RESEND_HEADER.unpack(payload[:RESEND_HEADER.size])
        requester = packet.get('from', packet.get('fromId'))
        body = payload[RESEND_HEADER.size:]
        with self._lock:
            entry = self.sent_images.get(img_id)
            if entry is None:
                note = f"Nachforderung für unbekanntes Bild {img_id}"
                self.info(f"{note} von {packet.get('fromId')}")
                return note
            rounds = entry['requests'].get(requester, 0)
            if rounds >= self.image_max_rounds:
                return f"Nachforderung für Bild {img_id}: mehr als {self.image_max_rounds} Runden"
            entry['requests'][requester] = rounds + 1
            count = entry['fragments']
            indices = []
            for i in range(0, len(body) - RESEND_RANGE.size + 1, RESEND_RANGE.size):
                start, n = RESEND_RANGE.unpack(body[i:i + RESEND_RANGE.size])
                indices.extend(range(start, min(start + n, count)))
            indices = sorted(set(indices))[:count]
            target = '^all' if self.is_broadcast(entry['dest']) else requester
            entry['resent'] += len(indices)
            frags = [image_fragment(img_id, entry['jpeg'], i, count, entry.get('chunk', IMAGE_DATA)) for i in indices]
        self.info(f"Sende {len(frags)} Pakete von Bild {img_id} erneut an {packet.get('fromId')}")
        threading.Thread(target=self._send_fragments,
                         args=(frags, target, IMAGE_PORT, None, entry, f"Bild {img_id} (nachgesendet)"),
                         daemon=True).start()

    @staticmethod
    def contiguous_parts(entry) -> int:
        """ Anzahl der lueckenlos ab Paket 0 empfangenen Pakete """
        i = 0
        while i in entry['parts']:
            i += 1
        return i

    @classmethod
    def image_data(cls, entry) -> bytes:
        """ zusammenhaengender Anfang der empfangenen Pakete (nur der ist fuer progressive JPEG nutzbar) """
        return b''.join(entry['parts'][i] for i in range(cls.contiguous_parts(entry)))

    def finish_partial_image(self, entry):
        """
        Abgeschlossenes, unvollstaendiges Bild (ausreichend oder aufgegeben): aus den empfangenen Paketen die
        Varianten der Strategien in meshtastic_image erzeugen; angezeigt wird die erste (beste) dekodierbare.
        """
        with self._lock:
            parts, count = dict(entry['parts']), entry['count']
        variants = partial_variants(parts, count, IMAGE_DATA)
        with self._lock:
            entry['variants'] = variants
            entry['missing'] = count - len(parts)
        if variants:
            self.info(f"Bild {entry['id']} von {entry['src']}: {entry['missing']} Pakete fehlen, "
                      f"angezeigt: {variants[0][1]}")

    def receive_fragment(self, packet, log_entry=None):
        """
        :param log_entry: Eintrag im Paket-Log, bekommt Fehler beim Entschluesseln
        :return: None oder Grund, warum das Paket verworfen wurde
        """
        payload = packet['decoded'].get('payload', b'')
        if not payload.startswith(JOB_MAGIC):
            return "keine Job-Kennung"
        payload = payload[len(JOB_MAGIC):]
        if len(payload) < FRAGMENT_HEADER.size:
            return f"Job-Paket zu kurz ({len(payload)} Byte)"
        ver, msg_id, idx, count = FRAGMENT_HEADER.unpack(payload[:FRAGMENT_HEADER.size])
        if ver != PROTO_VERSION or count == 0 or idx >= count or count > self.max_fragments:
            note = f"Job-Paket verworfen: ver={ver} idx={idx} count={count}"
            self.info(note)
            return note
        sender = packet.get('from', packet.get('fromId'))
        now = time.time()
        with self._lock:
            for key in [k for k, v in self._partial.items() if now - v['time'] > FRAGMENT_TIMEOUT]:
                del self._partial[key]
            entry = self._partial.setdefault((sender, msg_id), dict(time=now, count=count, parts={}))
            if entry['count'] != count:
                del self._partial[(sender, msg_id)]
                return f"Paketanzahl passt nicht zu Nachricht {msg_id}, verworfen"
            entry['parts'][idx] = payload[FRAGMENT_HEADER.size:]
            if len(entry['parts']) < count:
                return
            del self._partial[(sender, msg_id)]
        token = b''.join(entry['parts'][i] for i in range(count))
        threading.Thread(target=self.handle_message, args=(token, sender, packet.get('fromId'), msg_id, log_entry),
                         daemon=True).start()

    def handle_message(self, token: bytes, sender, from_id, msg_id: int, log_entry=None):
        """ vollstaendige Nachricht entschluesseln, Job ausfuehren und das Ergebnis zuruecksenden """
        digest = hashlib.sha256(token).digest()
        now = time.time()
        with self._lock:
            ttl = float(self.max_age or FRAGMENT_TIMEOUT)
            for key in [k for k, t in self._seen.items() if now - t > ttl]:
                del self._seen[key]
            if digest in self._seen:
                self.info(f"Wiederholte Nachricht von {from_id} verworfen")
                self.mark_packet(log_entry, PACKET_WARN, f"Wiederholung von Nachricht {msg_id}, verworfen")
                return
            self._seen[digest] = now
        try:
            job = self.decode_message(token)
        except Exception as e:
            self.error(f"Job von {from_id} verworfen: {e}")
            self.mark_packet(log_entry, PACKET_ERROR, f"Job nicht entschlüsselbar: {type(e).__name__}: {e}")
            return
        is_reply = job.get('type') == self.type and job.get('op') == 'd'
        try:
            if is_reply:
                result = self.execute(dict(job, src=from_id))
            elif job.get('type') == self.type and job.get('op') == 'image_request':
                result = self.execute(dict(job, src=from_id or sender))  # Antwort (Bild/Text) an den Anfrager
            else:
                result = self.getRoot().execute(job)
        except Exception as e:
            result = self.fail(f"{type(e).__name__}: {e}")
        if not isinstance(result, dict):
            result = dict(result=result)
        self.received_jobs.appendleft(dict(time=datetime.now(), src=from_id, id=msg_id, job=job,
                                           success=result.get('success')))
        if is_reply:
            return  # auf Ergebnisse wird nicht geantwortet
        reply = self.send_job(dict(type=self.type, op='d', ref=msg_id, r=result), dest=sender, ref=msg_id)
        if not reply.get('success') and reply.get('fragments'):
            self.send_job(dict(type=self.type, op='d', ref=msg_id, r=self.fail(reply['message'])),
                          dest=sender, ref=msg_id)

    def execute_send(self, data):
        job = data.get('job')
        if isinstance(job, str):
            try:
                job = json.loads(job)
            except ValueError as e:
                return self.fail(f"job ist kein gültiges JSON: {e}")
        if not isinstance(job, dict):
            return self.fail("Parameter job fehlt (JSON-Objekt)")
        return self.send_job(job, dest=data.get('dest') or '^all')

    def execute_d(self, data):
        """ Ergebnis eines entfernt ausgefuehrten Jobs: ref = ID des gesendeten Jobs, r = Ergebnis """
        ref, result, src = data.get('ref'), data.get('r'), data.get('src')
        with self._lock:
            entry = self.sent_jobs.get(ref)
            if entry is not None:
                entry['replies'].append(dict(time=datetime.now(), src=src, r=result))
        self.emit_event('on_result', ref=ref, src=src, r=result)
        return self.success()

    # -------------------------------------------------------------------------------------------------

    def _connect(self, target, factory):
        from pubsub import pub
        if self.iface is not None:
            self.disconnect()
        self.target = target
        self.connect_error = None
        try:
            self.iface = factory()
            pub.subscribe(self.onReceive, "meshtastic.receive")
            self.read_lora_config()
            return self.success()
        except Exception as e:
            self.iface = None
            self.connect_error = str(e)
            self.error(f"Verbindung zu {target} fehlgeschlagen: {e}")
            return self.fail(str(e))

    def read_lora_config(self):
        """ Region und Preset des Knotens fuer die Sendezeit-Schaetzung """
        try:
            try:
                from meshtastic.protobuf import config_pb2
            except ImportError:
                from meshtastic import config_pb2
            enum = config_pb2.Config.LoRaConfig
            lora = self.iface.localNode.localConfig.lora
            region = enum.RegionCode.Name(lora.region)
            if lora.use_preset:
                self.airtime.configure(region, preset=enum.ModemPreset.Name(lora.modem_preset))
            else:
                self.airtime.configure(region, preset='custom',
                                       params=(lora.spread_factor, lora.bandwidth, lora.coding_rate))
            self.info(f"LoRa: {self.airtime.status()}")
        except Exception as e:
            self.info(f"LoRa-Konfiguration nicht lesbar, nehme {DEFAULT_PRESET} an: {e}")

    def my_node_num(self):
        try:
            return self.iface.myInfo.my_node_num
        except AttributeError:
            return None

    def connect_serial(self, port='/dev/ttyACM0'):
        import meshtastic.serial_interface as serial_interface
        return self._connect(f"Serial {port}", lambda: serial_interface.SerialInterface(port))

    def connect_tcp(self, host):
        import meshtastic.tcp_interface as tcp
        return self._connect(f"TCP {host}", lambda: tcp.TCPInterface(hostname=host))

    def connect_ble(self, address):
        from meshtastic.ble_interface import BLEInterface
        return self._connect(f"BLE {address}", lambda: BLEInterface(address))

    def disconnect(self):
        """ Verbindung zum Geraet schliessen """
        iface, self.iface = self.iface, None
        if iface is None:
            return self.fail("Nicht verbunden")
        try:
            from pubsub import pub
            if pub.isSubscribed(self.onReceive, "meshtastic.receive"):
                pub.unsubscribe(self.onReceive, "meshtastic.receive")
        except Exception as e:
            self.error(f"unsubscribe: {e}")
        try:
            iface.close()
        except Exception as e:
            self.error(f"Trennen von {self.target} fehlgeschlagen: {e}")
        self.info(f"Getrennt von {self.target}")
        self.target = None
        self.connect_error = None
        return self.success()

    def execute_disconnect(self, data):
        return self.disconnect()

    def is_connected(self) -> bool:
        if self.iface is None:
            return False
        ev = getattr(self.iface, 'isConnected', None)
        return ev.is_set() if ev is not None else True

    def node_name(self, node_id) -> str:
        """ Kurz-/Langname eines Knotens aus der Node-DB, sonst die ID """
        try:
            user = (self.iface.nodes or {}).get(node_id, {}).get('user', {})
            if user:
                return f"{user.get('longName', '')} ({user.get('shortName', '')})"
        except Exception:
            pass
        return str(node_id)

    def my_node_name(self) -> str:
        try:
            info = self.iface.getMyNodeInfo() or {}
            user = info.get('user', {})
            return f"{user.get('longName', '?')} ({user.get('id', '?')})"
        except Exception:
            return '?'

    def find_devices(self) -> list:
        """ Serielle Ports, an denen ein Meshtastic-Geraet erkannt wurde """
        from meshtastic import util
        return list(util.findPorts(eliminate_duplicates=True))

    def find_tcp_devices(self, timeout: float = 3.0) -> list:
        """ Meshtastic-Knoten im Netz per mDNS (_meshtastic._tcp) """
        from zeroconf import Zeroconf, ServiceBrowser, ServiceListener
        names = []

        class Listener(ServiceListener):
            def add_service(self, zc, type_, name):
                names.append(name)

            def update_service(self, zc, type_, name):
                pass

            def remove_service(self, zc, type_, name):
                pass

        zc = Zeroconf()
        try:
            browser = ServiceBrowser(zc, MDNS_SERVICE, Listener())
            time.sleep(timeout)
            browser.cancel()
            result = []
            for name in dict.fromkeys(names):
                info = zc.get_service_info(MDNS_SERVICE, name, timeout=1000)
                if info is None or not info.parsed_addresses():
                    continue
                result.append(dict(name=name.replace('.' + MDNS_SERVICE, ''),
                                   host=info.parsed_addresses()[0], port=info.port))
            return result
        finally:
            zc.close()

    def find_ble_devices(self) -> list:
        """ Meshtastic-Geraete per Bluetooth LE (Scan dauert ca. 10 s) """
        from meshtastic.ble_interface import BLEInterface
        return [dict(name=d.name, address=d.address) for d in BLEInterface.scan()]

    def execute(self, data):
        if 'op' in data:
            return super().execute(data)
        if 'message' in data:
            return self.sendText(data['message'])
        if 'connect_serial' in data:
            return self.connect_serial(data['connect_serial'])
        if 'connect_tcp' in data:
            return self.connect_tcp(data['connect_tcp'])
        if 'connect_ble' in data:
            return self.connect_ble(data['connect_ble'])
        return super().execute(data)

    # --- UI ------------------------------------------------------------------------------------------

    def nav(self, p: base.Page, active=None):
        """ obere Navigation, active = Titel der aktuellen Seite """
        p.nav(("Übersicht", self.link(self.part_index), "Verbindungsstatus und Nachrichten"),
              ("Chat", self.link(self.part_chat), "Kanal und Direktnachrichten senden und lesen"),
              ("Messages", self.link(self.part_messages), f"Die letzten {MAX_MESSAGES} empfangenen Nachrichten"),
              ("Pakete", self.link(self.part_packets), f"Log der letzten {MAX_PACKETS} eingehenden Pakete, auch fehlerhafte"),
              ("Jobs", self.link(self.part_jobs), f"Verschlüsselte Jobs über Port {JOB_PORT}"),
              ("Bilder", self.link(self.part_images), f"Bilder über Port {IMAGE_PORT} senden und empfangen"),
              ("Automations", self.link(self.part_automations), "Periodische Nachrichten"),
              ("Nodes", self.link(self.part_nodes), "Alle bekannten Knoten, erreichbare markiert"),
              ("Funkstatus", self.link(self.part_radio), "LoRa-Einstellungen, Sendezeit und Telemetrie"),
              ("Devices", self.link(self.part_devices), "Verfügbare Meshtastic-Geräte"),
              ("GPIO", self.link(self.part_gpios), "Remote Hardware"),
              ("Einstellungen", self.link(self.part_settings), "Sendeleistung, Preset, Name, Bild-Nachforderungen"),
              ("Ops", self.link(self.part_ops), "Periodisches Senden anhalten, Übertragungen abbrechen"),
              active=active)

    def part_status(self, p: base.Page):
        if self.is_connected():
            p.prop("Verbindung", w.badge("verbunden", kind='success') + ' ' + w.s(self.target))
            p.prop("Knoten", w.s(self.my_node_name()))
        elif self.iface is not None:
            p.prop("Verbindung", w.badge("verbindet...", kind='warn') + ' ' + w.s(self.target))
        elif self.connect_error is not None:
            p.prop("Verbindung", w.badge("Fehler", kind='error') + ' ' + w.s(self.target))
            p(w.alert_error(self.connect_error, escape=True))
        else:
            p.prop("Verbindung", w.badge("nicht verbunden", kind='default'))

    # Spaltenkoepfe mit Tooltip (title), Texte ohne Anfuehrungszeichen, da w.tag Attribute nicht escaped
    HINT_SNR = ("Signal-Rausch-Abstand in dB beim Empfang des letzten Hops. Über 0 dB ist das Signal stärker als das "
                "Rauschen, LoRa dekodiert je nach Preset noch bis etwa -7 bis -20 dB.")
    HINT_RSSI = ("Empfangsstärke in dBm beim letzten Hop. Näher an 0 ist stärker: -60 sehr gut, -90 mäßig, unter etwa "
                 "-115 kaum noch empfangbar.")

    @staticmethod
    def hint_header(label: str, hint: str) -> str:
        return w.tag('span', label, title=hint, style='cursor: help; text-decoration: underline dotted;')

    def part_messages(self, p: base.Page, params={}):
        self.nav(p, "Messages")
        with p.section(h=f"Letzte {MAX_MESSAGES} Nachrichten"):
            if not self.messages:
                p(w.alert_info("Noch keine Nachrichten empfangen."))
                return
            rows = [['Zeit', 'Von', 'Nachricht', self.hint_header('SNR', self.HINT_SNR),
                     self.hint_header('RSSI', self.HINT_RSSI)]]
            for m in list(self.messages):
                rows.append([m['time'].strftime('%d.%m. %H:%M:%S'), w.s(m['sender']), w.s(m['text']),
                             '' if m['snr'] is None else m['snr'], '' if m['rssi'] is None else m['rssi']])
            p(w.table(rows))

    @staticmethod
    def short_json(value, limit=120) -> str:
        text = json.dumps(value, default=str, ensure_ascii=False)
        return w.s(text if len(text) <= limit else text[:limit] + '…')

    PACKET_BADGE = {PACKET_OK: ('ok', 'success'), PACKET_WARN: ('verworfen', 'warn'),
                    PACKET_ERROR: ('fehlerhaft', 'error')}

    @staticmethod
    def port_label(port) -> str:
        return {TEXT_PORT: 'TEXT_MESSAGE_APP', PRIVATE_PORT: 'PRIVATE_APP'}.get(port, '-' if port is None else str(port))

    def packet_row(self, e) -> list:
        label, kind = self.PACKET_BADGE[e['status']]
        status = w.badge(label, kind=kind) + ''.join('<br>' + w.s(n) for n in e['notes'])
        signal = ' / '.join('' if v is None else str(v) for v in (e['snr'], e['rssi']))
        details = f'<details><summary>roh</summary>{w.pre(e["raw"], escape=True)}</details>'
        return [e['time'].strftime('%d.%m. %H:%M:%S'), w.s(self.node_name(e['from_id'])), w.s(e['to_id']),
                w.s(self.port_label(e['port'])) + (f" ({w.s(e['kind'])})" if e['kind'] else ''),
                '' if e['size'] is None else f"{e['size']} B", signal, '' if e['hops'] is None else e['hops'],
                status, details]

    def part_size_test(self, p: base.Page):
        """ Formular fuer op size_test """
        p(w.tag('details', w.tag('summary', "Größentest (Paketgrenze des Funkmoduls messen)") +
                w.div(f"Sendet Pakete verschiedener Größe auf Port {PRIVATE_PORT}. Auf dem Empfänger erscheinen "
                      f"die angekommenen hier als Größentest; die größte angekommene Größe als max_payload "
                      f"eintragen (aktuell {self.max_payload}).")))
        p.form_input('dest', "Ziel (!id oder ^all)", id='mb_test_dest', value='^all')
        p.form_input('sizes', "Größen (Byte)", id='mb_test_sizes', value=','.join(map(str, TEST_SIZES)))
        p.form_input('delay', "Pause (s)", id='mb_test_delay', value='3')
        p(self.action_btn_parametric("Größentest senden", dict(
            type=self.type, op='size_test', dest='#mb_test_dest', sizes='#mb_test_sizes', delay='#mb_test_delay'),
            hint="Testpakete senden; auf dem Empfänger unter Pakete prüfen, welche Größen ankommen"))

    def part_packets(self, p: base.Page, params={}):
        """ Log aller eingehenden Pakete, filter=errors zeigt nur fehlerhafte und verworfene """
        self.nav(p, "Pakete")
        only_errors = params.get('filter') == 'errors'
        with self._lock:
            entries = [dict(e, notes=list(e['notes'])) for e in self.packet_log]
        bad = [e for e in entries if e['status'] != PACKET_OK]
        with p.section(h=f"Eingehende Pakete (letzte {MAX_PACKETS})"):
            p.prop("Empfangen", self.receive_count)
            p.prop("Fehlerhaft", self.packet_errors)
            if self.duty_text():
                p(self.duty_text())
            p(w.a("Alle", self.link(self.part_packets), hint="Alle eingehenden Pakete anzeigen") + ' | ' +
              w.a(f"Nur fehlerhafte/verworfene ({len(bad)})", self.link(self.part_packets, filter='errors'),
                  hint="Nur Pakete mit Fehler oder Warnung anzeigen") + ' ' +
              self.action_btn({'type': self.type, 'op': 'clear_packets', 'title': "Leeren"},
                              hint="Paket-Log leeren"))
            shown = bad if only_errors else entries
            self.part_size_test(p)
            if not shown:
                p(w.alert_info("Keine fehlerhaften Pakete." if only_errors else "Noch keine Pakete empfangen."))
                return
            signal = self.hint_header('SNR', self.HINT_SNR) + ' / ' + self.hint_header('RSSI', self.HINT_RSSI)
            p(w.table([['Zeit', 'Von', 'An', 'Port', 'Größe', signal, 'Hops', 'Status', '']] +
                      [self.packet_row(e) for e in shown]))

    def part_jobs(self, p: base.Page, params={}):
        self.nav(p, "Jobs")
        with p.section(h="Job senden"):
            if not self.has_crypt():
                p(w.alert_warn("Kein CryptRunner (type crypt) eingerichtet, Jobs können nicht verschlüsselt werden."))
            p.form_input('dest', "Ziel (!id oder ^all)", id='mb_dest', value='^all')
            p.form_input('job', "Job (JSON)", id='mb_job', value='{"type": "ping"}')
            p(self.action_btn_parametric("Senden", dict(type=self.type, op='send', dest='#mb_dest', job='#mb_job')))
        with p.section(h="Gesendete Jobs"):
            with self._lock:
                sent = list(self.sent_jobs.items())[::-1]
            if not sent:
                p(w.alert_info("Noch keine Jobs gesendet."))
            else:
                rows = [['Zeit', 'ID', 'Ziel', 'Job', 'Pakete', 'Ergebnis']]
                for msg_id, e in sent:
                    res = '<br>'.join(f"{w.s(rp['src'])}: {self.short_json(rp['r'])}" for rp in e['replies'])
                    rows.append([e['time'].strftime('%d.%m. %H:%M:%S'), msg_id, w.s(e['dest']),
                                 self.short_json(e['job']), f"{e['fragments']} ({e['size']} B)" + self.rejected_text(e),
                                 res or w.badge("wartet", kind='warn')])
                p(w.table(rows))
        with p.section(h="Empfangene Jobs"):
            if not self.received_jobs:
                p(w.alert_info("Noch keine Jobs empfangen."))
            else:
                rows = [['Zeit', 'Von', 'ID', 'Job', 'Erfolg']]
                for e in list(self.received_jobs):
                    rows.append([e['time'].strftime('%d.%m. %H:%M:%S'), w.s(e['src']), e['id'],
                                 self.short_json(e['job']), w.s(e['success'])])
                p(w.table(rows))

    # Dateiauswahl als Ergaenzung zur Dropzone (Handy: Galerie oder Kamera), schreibt Base64 in #image_data
    JS_IMAGE_PICK = """
        function mb_image_pick(input) {
            const file = input.files[0];
            if (!file) return;
            const reader = new FileReader();
            reader.onload = () => {
                document.getElementById('image_data').value = String(reader.result).split(',', 2)[1] || '';
                document.getElementById('mb_image_name').textContent = file.name;
            };
            reader.readAsDataURL(file);
        }
    """

    def part_received_image(self, p: base.Page, e: dict, data: bytes):
        """ empfangenes Bild: vollstaendig, nach Abschluss die beste Variante (weitere eingeklappt) oder Vorschau """
        if e['done']:
            p(self.img_tag(data))
        elif e.get('variants'):
            key, title, hint, jpeg = e['variants'][0]
            p.div(f"{e.get('missing', 0)} Pakete fehlen – angezeigt: " + w.tag('span', title, title=hint))
            p(self.img_tag(jpeg))
            if len(e['variants']) > 1:
                others = ''.join(w.tag('figure', self.img_tag(j, style='max-width: 200px;') +
                                       w.tag('figcaption', t, title=h), style='display: inline-block;')
                                 for _, t, h, j in e['variants'][1:])
                p(w.tag('details', w.tag('summary', "Andere Varianten") + others))
        elif data:
            preview = preview_jpeg(data)
            if preview:
                p(self.img_tag(preview))

    @staticmethod
    def img_tag(jpeg: bytes, **attrs) -> str:
        style = attrs.pop('style', 'max-width: 100%;')
        return f'<img src="data:image/jpeg;base64,{base64.b64encode(jpeg).decode("ascii")}" style="{style}">'

    def part_images(self, p: base.Page, params={}):
        """ Formular nach ImageExecutor.ui_imageform: Dropzone fuellt das versteckte Feld image_data """
        self.nav(p, "Bilder")
        with p.section(h="Bild senden"):
            p.div(f"Das Bild wird auf {IMAGE_MAX_EDGE} px (längste Kante) verkleinert, als progressive JPEG "
                  f"stark komprimiert und in Paketen zu {self.image_chunk} Byte über Port {IMAGE_PORT} gesendet "
                  f"(max_payload {self.max_payload}).")
            p.prop("Sendezeit", w.s(self.airtime.status(self.max_payload)) + ' ' + self.duty_text())
            p.js_ready('nx_initFileDragArea("dropZone", "image_data");')
            p.dropzone('dropZone', "Bild hier ablegen")
            p(f'<div><input type="file" accept="image/*" onchange="mb_image_pick(this)"> '
              f'<span id="mb_image_name"></span></div>')
            p.script(self.JS_IMAGE_PICK)
            p.hidden('image_data', '', 'image_data')
            p.form_input('dest', "Ziel (!id oder ^all)", id='mb_image_dest', value='^all')
            p.form_input('quality', "JPEG-Qualität", id='mb_image_quality', value=str(self.image_quality))
            p.form_elem(self.action_btn_parametric("Senden", dict(
                type=self.type, op='send_image', data='#image_data', dest='#mb_image_dest',
                quality='#mb_image_quality')))
        active = False
        with p.section(h="Empfangene Bilder"):
            with self._lock:
                received = [dict(e, parts=dict(e['parts'])) for e in self.received_images.values()][::-1]
            if not received:
                p(w.alert_info("Noch keine Bilder empfangen."))
            for e in received:
                data = self.image_data(e)
                n = self.contiguous_parts(e)
                active = active or (not e['done'] and e['state'] is None)
                if e['done']:
                    state = w.badge("vollständig", kind='success')
                elif e['state'] == 'accepted':
                    state = w.badge(f"ausreichend ({int(100 * n / e['count'])} % nutzbar)", kind='info')
                elif e['state'] == 'given_up':
                    state = w.badge(f"unvollständig ({int(100 * n / e['count'])} % nutzbar)", kind='error')
                else:
                    state = w.badge(f"{len(e['parts'])}/{e['count']} Pakete", kind='warn')
                    if n < len(e['parts']):
                        state += f" – Paket {n + 1} fehlt, Vorschau nur bis dahin"
                if e['rounds']:
                    state += f" – {e['rounds']}× nachgefordert ({e['requested']} Pakete)"
                p.div(f"{e['time'].strftime('%d.%m. %H:%M:%S')} von {w.s(e['src'])} {state}")
                self.part_received_image(p, e, data)
        with p.section(h="Gesendete Bilder"):
            with self._lock:
                sent = list(self.sent_images.items())[::-1]
            if not sent:
                p(w.alert_info("Noch keine Bilder gesendet."))
            for img_id, e in sent:
                active = active or e['sent'] < e['fragments']
                state = w.badge("Fehler", kind='error') if e.get('error') else \
                    w.badge(f"{e['sent']}/{e['fragments']} Pakete", kind='success' if e['sent'] == e['fragments'] else 'warn',
                            hint="An das Funkmodul übergeben; ob sie gefunkt wurden, zeigen erst Routing-Fehler")
                state += self.rejected_text(e)
                p.div(f"{e['time'].strftime('%d.%m. %H:%M:%S')} an {w.s(e['dest'])} – {e['size'][0]}×{e['size'][1]} px, "
                      f"Qualität {e['quality']}, {len(e['jpeg'])} Byte {state}"
                      + (f" – {e['resent']} Pakete nachgesendet" if e['resent'] else ''))
                p(self.img_tag(e['jpeg'], style='max-width: 300px;'))
        if active:
            p.script("setTimeout(() => location.reload(), 10000);")

    TARGET_PREFIX = {'connect_serial': 'Serial', 'connect_tcp': 'TCP', 'connect_ble': 'BLE'}

    PERIODIC_FORM = 'mb_periodic'

    @staticmethod
    def format_interval(seconds: float) -> str:
        seconds = int(seconds)
        if seconds % 3600 == 0:
            return f"{seconds // 3600} h"
        if seconds % 60 == 0:
            return f"{seconds // 60} min"
        return f"{seconds} s"

    def periodic_row(self, item) -> list:
        if item['mode'] == 'job':
            source = f"Job {w.s(item['job_type'])}/{w.s(item['job_op'])}" + \
                     (f".{w.s(item['job_key'])}" if item['job_key'] else '') + \
                     (f" – Text {w.s(item['text'])}" if item['text'] else '')
        else:
            source = w.s(item['text'])
        if item.get('last') is None:
            last = '-'
        elif item.get('last_error'):
            last = item['last'].strftime('%H:%M:%S') + ' ' + w.badge("Fehler", kind='error') + \
                   ' ' + w.s(item['last_error'])
        else:
            last = item['last'].strftime('%H:%M:%S') + ' ' + w.s(item['last_text'])
        active = item.get('active', True)
        buttons = ' '.join(self.action_btn({'type': self.type, 'op': op, 'id': item['id'], 'title': title})
                           for op, title in (('run_periodic', "Jetzt senden"),
                                             ('toggle_periodic', "Pausieren" if active else "Fortsetzen"),
                                             ('remove_periodic', "Löschen")))
        interval = self.format_interval(item['interval'])
        if not active:
            interval += ' ' + w.badge("pausiert", kind='default')
        return [interval, w.s(item['dest']), source, last, item.get('count', 0), buttons]

    def part_automations(self, p: base.Page, params={}):
        self.nav(p, "Automations")
        f = self.PERIODIC_FORM
        with p.section(h="Periodic"):
            p.div(f"Sendet eine Textnachricht in festem Takt (mindestens {MIN_PERIODIC_INTERVAL} s). "
                  "Inhalt: fester Text oder ein Feld aus dem Ergebnis eines Jobs; im Text wird {value} durch "
                  "den Wert ersetzt (ohne {value} wird er angehängt).")
            if not self.is_connected():
                p(w.alert_warn("Kein Gerät verbunden, Nachrichten werden erst nach dem Verbinden gesendet."))
            with self._lock:
                items = [dict(item) for item in self.periodic_items]
            if items:
                p(w.table([['Intervall', 'Ziel', 'Inhalt', 'Zuletzt', 'Gesendet', '']] +
                          [self.periodic_row(item) for item in items]))
            else:
                p(w.alert_info("Noch keine periodischen Nachrichten."))
        with p.section(h="Periodische Nachricht anlegen"):
            toggle = (f"document.getElementById('{f}_jobbox').style.display = "
                      f"this.value === 'job' ? '' : 'none';")
            p.form_input('interval', "Intervall (s)", id=f'{f}_interval', value='600', type='number',
                         min=str(MIN_PERIODIC_INTERVAL))
            p.form_input('dest', "Ziel (!id oder ^all)", id=f'{f}_dest', value='^all')
            p.form_select('mode', "Inhalt", {'text': "fester Text", 'job': "Feld eines Jobs"}, 'text',
                          id=f'{f}_mode', onchange=toggle)
            p.form_input('text', "Text", id=f'{f}_text', placeholder="z.B. Temperatur: {value} °C",
                         hint="Bei Feld eines Jobs optional, {value} = Wert")
            p(w.div(self.ui_form_job(f), id=f'{f}_jobbox', style='display: none;'))
            p(self.action_btn_parametric("Anlegen", dict(
                type=self.type, op='add_periodic', interval=f'#{f}_interval', dest=f'#{f}_dest', mode=f'#{f}_mode',
                text=f'#{f}_text', job_type=f'#{f}_type', job_op=f'#{f}_op', job_key=f'#{f}_key')))

    def connect_btn(self, op: str, target: str):
        if self.iface is not None and self.target == f"{self.TARGET_PREFIX[op]} {target}":
            return w.badge("verbunden" if self.is_connected() else "verbindet...",
                           kind='success' if self.is_connected() else 'warn')
        return self.action_btn({'type': self.type, op: target, 'title': "Verbinden"}, hint=f"Mit {target} verbinden")

    def disconnect_btn(self):
        return self.action_btn({'type': self.type, 'op': 'disconnect', 'title': "Trennen"},
                               hint=f"Verbindung zu {self.target} trennen")

    def _device_list(self, p: base.Page, finder, empty_msg: str, header: list, row):
        try:
            devices = finder()
        except Exception as e:
            p(w.alert_error(f"Suche fehlgeschlagen: {e}", escape=True))
            return
        if not devices:
            p(w.alert_info(empty_msg))
            return
        p(w.table([header] + [row(d) for d in devices]))

    def part_devices(self, p: base.Page, params={}):
        self.nav(p, "Devices")
        scan = params.get('scan')
        with p.section(h="Verbundenes Gerät"):
            self.part_status(p)
            if self.iface is not None:
                p.prop("Empfangene Pakete", self.receive_count)
                p(self.disconnect_btn())
        with p.section(h="Serial"):
            self._device_list(p, self.find_devices, "Kein Meshtastic-Gerät an einem seriellen Port gefunden.",
                              ['Port', ''], lambda port: [w.s(port), self.connect_btn('connect_serial', port)])
        with p.section(h="TCP (mDNS)"):
            if scan == 'tcp':
                self._device_list(p, self.find_tcp_devices, "Kein Meshtastic-Knoten im Netz gefunden.",
                                  ['Name', 'Host', 'Port', ''],
                                  lambda d: [w.s(d['name']), w.s(d['host']), d['port'],
                                             self.connect_btn('connect_tcp', d['host'])])
            p(w.a("Netzwerk durchsuchen", self.link(self.part_devices, scan='tcp')))
        with p.section(h="Bluetooth LE"):
            if scan == 'ble':
                self._device_list(p, self.find_ble_devices, "Kein Meshtastic-Gerät per BLE gefunden.",
                                  ['Name', 'Adresse', ''],
                                  lambda d: [w.s(d['name']), w.s(d['address']),
                                             self.connect_btn('connect_ble', d['address'])])
            p(w.a("BLE scannen (ca. 10 s)", self.link(self.part_devices, scan='ble')))

    def part_gpios(self, p: base.Page, params={}):
        self.nav(p, "GPIO")
        p("GPIOs")
        from meshtastic.remote_hardware import RemoteHardwareClient
        # meshtastic/remote_hardware.

    def part_index(self, p: base.Page, params={}):
        self.nav(p, "Übersicht")
        with p.section(h="Meshtastic"):
            self.part_status(p)
            p.prop("Receive Count", self.receive_count)
            p.prop("Sendezeit", w.s(self.airtime.status(self.max_payload)) + ' ' + self.duty_text())
            p.form_input('message', "Message", id='message')
            p(self.action_btn_parametric("Send", dict(type=self.type, message='#message')))
            p(w.s(self.last))
        with p.section(h="Meshtastic"):
            p("Io25 ist die grüne blink led")
