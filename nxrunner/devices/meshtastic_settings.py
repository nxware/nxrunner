"""
Einstellungen eines Meshtastic-Knotens (LoRa, Name), gemeinsam fuer MeshtasticBot und WaveshareLoRaWanHat

    op=set_lora [tx_power] [modem_preset] [hop_limit] [region]   leere Werte bleiben, der Knoten startet neu
    op=set_owner long_name short_name
"""
from nwebclient import base
from nwebclient import web as w
from nwebclient.runner import op

MODEM_PRESETS = ['LONG_FAST', 'LONG_SLOW', 'LONG_MODERATE', 'MEDIUM_FAST', 'MEDIUM_SLOW', 'SHORT_FAST',
                 'SHORT_SLOW', 'SHORT_TURBO']
REGIONS = ['EU_868', 'EU_433', 'US', 'UA_868', 'UK_868', 'ANZ', 'JP', 'CN', 'KR', 'TW', 'IN', 'RU']

TX_POWER_HINT = ("0 = Maximum des Moduls. Bei kurzer Entfernung 10 dBm: mit hoher Leistung kamen lange Pakete "
                 "(NodeInfo, Bilder) mit CRC-Fehlern an, kurze Texte nicht.")

# Erkenntnisse aus den Tests HAT (SX1262, meshtasticd) <-> TLORA V2.1 (SX1276), LongFast EU_868, kurze Entfernung
FINDINGS = [
    "Mit hoher Sendeleistung (HAT 22 dBm, TLORA 27 -> 20 dBm) kamen nur kurze Pakete an (20/60 Byte); 120 Byte, "
    "NodeInfo (80 Byte) und Bildpakete (227 Byte) gingen verloren (Empfaenger: error=-7 CRC bei SNR 1,5-5,5 "
    "statt 9-12; Sender: busyRx, err=5 MAX_RETRANSMIT).",
    "Mit 10 dBm auf beiden Seiten kamen 120 Byte, NodeInfo und ein Bild mit 9 Paketen vollstaendig an.",
    "Ein Knoten erscheint auf der Gegenseite erst nach seiner NodeInfo (hoechstens alle 600 s, 30 s nach dem "
    "Start); Textnachrichten kommen auch ohne an.",
    "Ohne Region (UNSET) sendet ein Knoten nichts ('lora tx disabled: Region unset').",
]


# Einstellungen des MeshtasticBot selbst: Attribut -> (Titel, Typ, Minimum, Maximum, Tooltip)
BOT_SETTINGS = {
    'image_max_rounds': ("Nachforderungen je Bild", int, 0, 20,
                         "Wie oft fehlende Bildpakete nachgefordert (Empfaenger) bzw. je Anfrager nachgesendet "
                         "(Sender) werden"),
    'image_resend_timeout': ("Wartezeit bis Nachforderung (s)", float, 5, 600,
                             "Sekunden ohne neues Bildpaket, nach denen fehlende Pakete nachgefordert werden"),
    'image_min_complete': ("Mindestanteil ohne Nachforderung", float, 0, 1,
                           "Anteil des lueckenlosen Bildanfangs (0-1), ab dem nichts mehr nachgefordert wird"),
    'image_quality': ("JPEG-Qualitaet", int, 1, 95, "Qualitaet gesendeter Bilder, kleiner = weniger Pakete"),
    'max_image_fragments': ("Max. Pakete je Bild", int, 1, 1000, "Groessere Bilder werden staerker komprimiert"),
    'fragment_delay': ("Pause zwischen Paketen (s)", float, 0, 60,
                       "Ein volles Paket braucht auf LongFast ca. 2,5 s Funkzeit"),
}


def bot_setting_changes(values: dict) -> dict:
    """ Eingaben fuer BOT_SETTINGS pruefen und umwandeln, leere Werte werden uebergangen """
    changes = {}
    for key, (title, typ, low, high, hint) in BOT_SETTINGS.items():
        raw = str(values.get(key, '') if values.get(key) is not None else '').strip()
        if raw == '':
            continue
        value = typ(raw.replace(',', '.'))
        if not low <= value <= high:
            raise ValueError(f"{title} ({key}) muss zwischen {low} und {high} liegen")
        changes[key] = value
    return changes


def lora_pb():
    try:
        from meshtastic.protobuf import config_pb2
    except ImportError:
        from meshtastic import config_pb2
    return config_pb2.Config.LoRaConfig


def region_enum():
    return lora_pb().RegionCode


def preset_enum():
    return lora_pb().ModemPreset


def lora_changes(tx_power='', modem_preset='', hop_limit='', region='') -> dict:
    """ Eingaben pruefen und in Felder von LoRaConfig umwandeln, leere Werte werden uebergangen """
    changes = {}
    if str(tx_power).strip() != '':
        changes['tx_power'] = int(tx_power)
        if not 0 <= changes['tx_power'] <= 30:
            raise ValueError("tx_power muss zwischen 0 (Maximum) und 30 dBm liegen")
    if str(hop_limit).strip() != '':
        changes['hop_limit'] = int(hop_limit)
        if not 1 <= changes['hop_limit'] <= 7:
            raise ValueError("hop_limit muss zwischen 1 und 7 liegen")
    if str(modem_preset).strip():
        changes['modem_preset'] = preset_enum().Value(str(modem_preset).strip().upper())
    if str(region).strip():
        changes['region'] = region_enum().Value(str(region).strip().upper())
    return changes


def write_lora(node, changes: dict):
    """ Aenderungen in die LoRa-Konfiguration des Knotens schreiben (der Knoten startet danach neu) """
    lora = node.localConfig.lora
    for key, value in changes.items():
        setattr(lora, key, value)
    if 'modem_preset' in changes:
        lora.use_preset = True
    node.writeConfig('lora')


def describe_lora(values: dict) -> str:
    names = {'region': region_enum().Name, 'modem_preset': preset_enum().Name}
    return ', '.join(f"{k}={names[k](v) if k in names else v}" for k, v in values.items())


def read_settings(iface) -> dict:
    lora = iface.localNode.localConfig.lora
    user = iface.getMyUser() or {}
    return {'id': user.get('id', ''), 'long_name': user.get('longName', ''), 'short_name': user.get('shortName', ''),
            'region': region_enum().Name(lora.region), 'modem_preset': preset_enum().Name(lora.modem_preset),
            'tx_power': lora.tx_power, 'hop_limit': lora.hop_limit}


def check_owner(long_name: str, short_name: str):
    if not long_name.strip() or not 0 < len(short_name.strip()) <= 4:
        raise ValueError("long_name angeben, short_name mit 1-4 Zeichen")


def lora_form(p: base.Page, runner, cur: dict, prefix: str = 'ms_'):
    """ Formular fuer op=set_lora des Runners """
    p.div("Speichern startet den Knoten neu (ca. 10 s). Leere Felder bleiben unveraendert.")
    p.form_input('tx_power', "Sendeleistung (dBm)", id=prefix + 'tx_power', value=cur.get('tx_power', ''),
                 type='number', min=0, max=30, hint=TX_POWER_HINT)
    p.form_input('modem_preset', "Modem-Preset", id=prefix + 'modem_preset', value=cur.get('modem_preset', ''),
                 suggestions=MODEM_PRESETS, hint="Muss bei allen Knoten des Mesh gleich sein (LONG_FAST)")
    p.form_input('hop_limit', "Hop-Limit", id=prefix + 'hop_limit', value=cur.get('hop_limit', ''), type='number',
                 min=1, max=7, hint="Wie oft ein Paket weitergeleitet wird (Standard 3)")
    p.form_input('region', "Region", id=prefix + 'region', value=cur.get('region', ''), suggestions=REGIONS,
                 hint="Ohne Region (UNSET) sendet der Knoten nicht")
    p(runner.action_btn_parametric("LoRa speichern", dict(
        type=runner.type, op='set_lora', tx_power='#' + prefix + 'tx_power',
        modem_preset='#' + prefix + 'modem_preset', hop_limit='#' + prefix + 'hop_limit',
        region='#' + prefix + 'region'),
        hint="Sendeleistung, Modem-Preset, Hop-Limit und Region am Knoten speichern"))


def owner_form(p: base.Page, runner, cur: dict, prefix: str = 'ms_'):
    """ Formular fuer op=set_owner des Runners """
    p.form_input('long_name', "Name", id=prefix + 'long_name', value=cur.get('long_name', ''),
                 hint="Langer Name, erscheint in der Knotenliste der anderen")
    p.form_input('short_name', "Kurzname", id=prefix + 'short_name', value=cur.get('short_name', ''), maxlength=4,
                 hint="1-4 Zeichen")
    p(runner.action_btn_parametric("Name speichern", dict(
        type=runner.type, op='set_owner', long_name='#' + prefix + 'long_name',
        short_name='#' + prefix + 'short_name'),
        hint="Namen setzen; andere Knoten sehen ihn mit der naechsten NodeInfo"))


def settings_sections(p: base.Page, runner, cur: dict, prefix: str = 'ms_'):
    """ LoRa und Name als Abschnitte einer Einstellungsseite """
    p.h3("LoRa")
    lora_form(p, runner, cur, prefix)
    p.h3("Name")
    owner_form(p, runner, cur, prefix)


def findings_section(p: base.Page):
    p.h3("Erkenntnisse")
    p.ul([w.htmlentities(x) for x in FINDINGS])


def bot_settings_form(p: base.Page, runner, prefix: str = 'mb_set_'):
    """ Formular fuer op=set_bot_settings mit den aktuellen Werten des Runners """
    p.div("Gelten sofort, bis zum Neustart des Runners; dauerhaft als Argumente des MeshtasticBot eintragen.")
    job = dict(type=runner.type, op='set_bot_settings')
    for key, (title, typ, low, high, hint) in BOT_SETTINGS.items():
        p.form_input(key, title, id=prefix + key, value=getattr(runner, key, ''), type='number', min=low, max=high,
                     step='any' if typ is float else 1, hint=hint)
        job[key] = '#' + prefix + key
    p(runner.action_btn_parametric("Bot-Einstellungen speichern", job,
                                   hint="Bild- und Paket-Einstellungen des MeshtasticBot uebernehmen"))


class MeshtasticSettingsPages:
    """
    Mixin fuer den MeshtasticBot: Einstellungsseite und op=set_lora, op=set_owner ueber die bestehende Verbindung.
    Erwartet self.iface, self.nav(p, active), self.success, self.fail, self.info.
    """

    def settings_iface(self):
        if getattr(self, 'iface', None) is None or getattr(self.iface, 'localNode', None) is None:
            raise RuntimeError("Kein Geraet verbunden")
        return self.iface

    @op("LoRa-Einstellungen setzen (leere Werte bleiben): tx_power in dBm (0 = Maximum), modem_preset "
        "(z.B. LONG_FAST), hop_limit (1-7), region. Der Knoten startet danach neu.",
        result={'success': 'bool', 'message': 'str'})
    def set_lora(self, tx_power: str = '', modem_preset: str = '', hop_limit: str = '', region: str = ''):
        try:
            changes = lora_changes(tx_power, modem_preset, hop_limit, region)
            if not changes:
                return self.fail("Keine Aenderung angegeben")
            write_lora(self.settings_iface().localNode, changes)
            self.info("LoRa-Einstellungen gesetzt: " + describe_lora(changes))
            return self.success("Gesetzt: " + describe_lora(changes) + " (Knoten startet neu)", ui_reload=True)
        except Exception as e:
            return self.fail(f"LoRa-Einstellungen konnten nicht gesetzt werden: {e}")

    @op("Namen des Knotens setzen (short_name hoechstens 4 Zeichen), wird per NodeInfo im Mesh bekannt",
        result={'success': 'bool', 'message': 'str'})
    def set_owner(self, long_name: str = '', short_name: str = ''):
        try:
            check_owner(long_name, short_name)
            self.settings_iface().localNode.setOwner(long_name=long_name.strip(), short_name=short_name.strip())
            return self.success(f"Name gesetzt: {long_name} ({short_name})", ui_reload=True)
        except Exception as e:
            return self.fail(f"Name konnte nicht gesetzt werden: {e}")

    @op("Bild- und Paket-Einstellungen des MeshtasticBot setzen (bis zum Neustart): image_max_rounds, "
        "image_resend_timeout, image_min_complete, image_quality, max_image_fragments, fragment_delay",
        result={'success': 'bool', 'message': 'str'})
    def set_bot_settings(self, image_max_rounds: str = '', image_resend_timeout: str = '',
                         image_min_complete: str = '', image_quality: str = '', max_image_fragments: str = '',
                         fragment_delay: str = ''):
        try:
            changes = bot_setting_changes(dict(
                image_max_rounds=image_max_rounds, image_resend_timeout=image_resend_timeout,
                image_min_complete=image_min_complete, image_quality=image_quality,
                max_image_fragments=max_image_fragments, fragment_delay=fragment_delay))
        except ValueError as e:
            return self.fail(str(e))
        if not changes:
            return self.fail("Keine Aenderung angegeben")
        for key, value in changes.items():
            setattr(self, key, value)
        return self.success("Gesetzt: " + ', '.join(f"{k}={v}" for k, v in changes.items()), ui_reload=True)

    def part_settings(self, p: base.Page, params={}):
        self.nav(p, "Einstellungen")
        try:
            cur = read_settings(self.settings_iface())
            p.div(f"Knoten {w.htmlentities(cur['id'])}: {w.htmlentities(cur['long_name'])} "
                  f"({w.htmlentities(cur['short_name'])})")
        except Exception as e:
            cur = {}
            p(w.alert_error(f"Einstellungen nicht lesbar: {e}", escape=True))
        settings_sections(p, self, cur, 'mb_set_')
        p.h3("Bilder und Pakete")
        bot_settings_form(p, self)
        findings_section(p)
