"""
Seiten Funkstatus und Nodes des MeshtasticBot (als Mixin, nutzt iface, airtime, radio_stats und nav des Bots)
"""
import time

from nwebclient import base
from nwebclient import web as w

ACTIVE_SECONDS = 2 * 3600       # Knoten, die in dieser Zeit gehoert wurden, gelten als erreichbar
AIRTIME_SIZES = (20, 50, 100, 150, 200, 225)


def proto_value(message, field):
    """ Feldwert eines Protobuf-Objekts lesbar: Enums als Name, Listen mit Komma """
    value = getattr(message, field.name)
    if field.enum_type is not None and isinstance(value, int):
        enum_value = field.enum_type.values_by_number.get(value)
        return enum_value.name if enum_value is not None else value
    if hasattr(value, 'ListFields'):
        return ', '.join(f"{f.name}={v}" for f, v in value.ListFields())
    if not isinstance(value, (str, bytes)) and hasattr(value, '__iter__'):
        return ', '.join(map(str, value))
    return value


def proto_rows(message) -> list:
    """ alle Felder (auch mit Standardwert) als [Name, Wert], ohne DESCRIPTOR die Attribute """
    descriptor = getattr(message, 'DESCRIPTOR', None)
    if descriptor is None:
        return [[k, v] for k, v in vars(message).items()]
    return [[f.name, proto_value(message, f)] for f in descriptor.fields]


def ago(timestamp) -> str:
    """ 'vor 3 min' fuer einen Unix-Zeitstempel """
    if not timestamp:
        return '-'
    seconds = max(0, int(time.time() - timestamp))
    for unit, size in (('d', 86400), ('h', 3600), ('min', 60)):
        if seconds >= size:
            return f"vor {seconds // size} {unit}"
    return f"vor {seconds} s"


class MeshtasticRadioPages:

    # --- Funkstatus ----------------------------------------------------------------------------------

    def part_radio(self, p: base.Page, params={}):
        self.nav(p, "Funkstatus")
        with p.section(h="Sendezeit"):
            self.part_airtime(p)
        with p.section(h="LoRa-Einstellungen"):
            self.part_lora_config(p)
        with p.section(h="Kanäle"):
            self.part_channels(p)
        with p.section(h="Telemetrie des eigenen Knotens"):
            self.part_own_telemetry(p)

    def part_airtime(self, p: base.Page):
        a = self.airtime
        p.prop("Preset", w.s(a.preset) + f" (SF {a.params[0]}, {a.params[1]:g} kHz, CR 4/{a.params[2]})")
        p.prop("Region", w.s(a.region or 'unbekannt'))
        limit = a.limit()
        p.prop("Limit", "keins" if limit is None else f"{limit:g} % je Stunde ({int(limit * 36)} s)")
        p.prop("Genutzt (letzte Stunde)", f"ca. {int(a.used())} s (eigene Pakete {int(a.own_seconds())} s, "
                                          f"Telemetrie {int(a.telemetry_seconds())} s)")
        if limit is not None:
            left = a.left()
            kind = 'success' if left > 120 else ('warn' if left > 0 else 'error')
            p.prop("Frei", w.badge(f"ca. {int(left)} s ≈ {a.packets_left(self.max_payload)} volle Pakete", kind=kind,
                                   hint="Mit 90 % Sicherheitsabstand; nach DUTY_CYCLE_LIMIT 2 min gesperrt"))
        rows = [['Nutzdaten', 'Rundsendung', 'Direktnachricht (PKI)']]
        rows += [[f"{n} B", f"{a.packet_airtime(n):.2f} s", f"{a.packet_airtime(n, True):.2f} s"]
                 for n in AIRTIME_SIZES]
        p(w.table(rows))

    def local_node(self):
        return getattr(self.iface, 'localNode', None) if self.iface is not None else None

    def part_lora_config(self, p: base.Page):
        node = self.local_node()
        try:
            lora = node.localConfig.lora
        except AttributeError:
            p(w.alert_info("Kein Gerät verbunden oder LoRa-Konfiguration nicht geladen."))
            return
        p(w.table([['Einstellung', 'Wert']] + [[w.s(k), w.s(v)] for k, v in proto_rows(lora)]))

    def part_channels(self, p: base.Page):
        """ Kanalname und Rolle, den Schluessel (psk) zeigt die Seite nicht """
        channels = getattr(self.local_node(), 'channels', None) or []
        rows = [['Index', 'Rolle', 'Name', 'Uplink', 'Downlink']]
        for ch in channels:
            role = proto_value(ch, ch.DESCRIPTOR.fields_by_name['role']) if hasattr(ch, 'DESCRIPTOR') else ch.role
            if str(role) == 'DISABLED':
                continue
            settings = ch.settings
            rows.append([ch.index, w.s(role), w.s(settings.name or '(Standard)'),
                         w.s(settings.uplink_enabled), w.s(settings.downlink_enabled)])
        p(w.table(rows) if len(rows) > 1 else w.alert_info("Keine Kanäle geladen."))

    def part_own_telemetry(self, p: base.Page):
        stats = dict(getattr(self, 'radio_stats', {}))
        if not stats:
            p(w.alert_info("Noch keine Telemetrie des eigenen Knotens empfangen (kommt etwa jede Minute)."))
            return
        for key, values in stats.items():
            values = dict(values)
            received = values.pop('time', None)
            p.div(f"{w.s(key)}" + (f" – {received.strftime('%H:%M:%S')}" if received else ''))
            p(w.table([['Wert', '']] + [[w.s(k), w.s(v)] for k, v in values.items()]))

    # --- Nodes ---------------------------------------------------------------------------------------

    def node_list(self) -> list:
        """ Knoten aus der Node-DB des Geraets, zuletzt gehoerte zuerst """
        try:
            nodes = list((self.iface.nodes or {}).values())
        except AttributeError:
            return []
        return sorted(nodes, key=lambda n: n.get('lastHeard') or 0, reverse=True)

    @staticmethod
    def node_row(node, my_num) -> list:
        user = node.get('user') or {}
        metrics = node.get('deviceMetrics') or {}
        pos = node.get('position') or {}
        heard = node.get('lastHeard')
        if node.get('num') == my_num:
            state = w.badge("eigener", kind='info')
        elif heard and time.time() - heard < ACTIVE_SECONDS:
            state = w.badge("erreichbar", kind='success', hint="In den letzten 2 Stunden gehört")
        else:
            state = w.badge("still", kind='default', hint="Länger als 2 Stunden nicht gehört")
        position = f"{pos['latitude']:.5f}, {pos['longitude']:.5f}" if 'latitude' in pos and 'longitude' in pos else ''
        battery = metrics.get('batteryLevel')
        return [state, w.s(f"{user.get('longName', '?')} ({user.get('shortName', '')})"), w.s(user.get('id', '')),
                w.s(user.get('hwModel', '')), w.s(user.get('role', '')), ago(heard),
                '' if node.get('snr') is None else node['snr'], '' if node.get('hopsAway') is None else node['hopsAway'],
                '' if battery is None else ('USB' if battery > 100 else f"{battery} %"), position,
                'ja' if node.get('viaMqtt') else '']

    def part_nodes(self, p: base.Page, params={}):
        self.nav(p, "Nodes")
        nodes = self.node_list()
        with p.section(h=f"Bekannte Knoten ({len(nodes)})"):
            if not nodes:
                p(w.alert_info("Kein Gerät verbunden oder noch keine Knoten bekannt."))
                return
            active = sum(1 for n in nodes if n.get('lastHeard') and time.time() - n['lastHeard'] < ACTIVE_SECONDS)
            p.prop("Erreichbar (2 h)", active)
            header = ['', 'Name', 'ID', 'Hardware', 'Rolle', 'Zuletzt gehört',
                      self.hint_header('SNR', self.HINT_SNR), 'Hops', 'Batterie', 'Position', 'MQTT']
            my_num = self.my_node_num()
            p(w.table([header] + [self.node_row(n, my_num) for n in nodes]))
