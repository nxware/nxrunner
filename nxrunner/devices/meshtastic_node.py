"""
Detailseite eines Knotens im MeshtasticBot: Daten aus der Node-DB, empfangene Pakete, Anfragen (Runner-Namen,
Bild) und deren Antworten
"""
from nwebclient import base
from nwebclient import web as w

from nxrunner.devices.meshtastic_ui import ago

MAX_NODE_PACKETS = 50


def node_id_of(node: dict) -> str:
    user = node.get('user') or {}
    return user.get('id') or (f"!{node['num']:08x}" if isinstance(node.get('num'), int) else '')


def same_node(value, node_id: str) -> bool:
    """ Absender aus dem Paket-Log (!id oder Nummer) mit der Knoten-ID vergleichen """
    if value is None:
        return False
    if isinstance(value, int):
        return f"!{value:08x}" == node_id
    return str(value) == node_id


class MeshtasticNodePages:
    """ Mixin fuer den MeshtasticBot, nutzt node_list, packet_log, sent_jobs, received_images, packet_row """

    def node_link(self, node_id: str, title: str) -> str:
        return w.a(w.htmlentities(title), self.link(self.part_node, node=node_id),
                   hint="Details, Pakete und Anfragen an diesen Knoten")

    def find_node(self, node_id: str):
        return next((n for n in self.node_list() if node_id_of(n) == node_id), None)

    def part_node(self, p: base.Page, params={}):
        node_id = params.get('node', '')
        self.nav(p, "Nodes")
        node = self.find_node(node_id) or {}
        user = node.get('user') or {}
        p.h2(w.htmlentities(f"{user.get('longName', node_id)} ({user.get('shortName', '')}) {node_id}"))
        self.part_node_info(p, node)
        self.part_node_actions(p, node_id)
        self.part_node_replies(p, node_id)
        self.part_node_packets(p, node_id)

    def part_node_info(self, p: base.Page, node: dict):
        if not node:
            p(w.alert_info("Knoten nicht in der Node-DB des Geräts (noch keine NodeInfo empfangen)."))
            return
        user, metrics, pos = node.get('user') or {}, node.get('deviceMetrics') or {}, node.get('position') or {}
        p.prop("Hardware", w.s(user.get('hwModel', '')))
        p.prop("Rolle", w.s(user.get('role', '')))
        p.prop("Zuletzt gehört", ago(node.get('lastHeard')))
        p.prop("SNR", w.s(node.get('snr', '')))
        p.prop("Hops", w.s(node.get('hopsAway', '')))
        battery = metrics.get('batteryLevel')
        p.prop("Batterie", '' if battery is None else ('USB' if battery > 100 else f"{battery} %"))
        if 'latitude' in pos and 'longitude' in pos:
            p.prop("Position", f"{pos['latitude']:.5f}, {pos['longitude']:.5f}")

    def part_node_actions(self, p: base.Page, node_id: str):
        p.h3("Anfragen")
        p.div(w.a("Chat mit diesem Knoten", self.link(self.part_chat, peer=node_id),
                  hint="Direktnachrichten an diesen Knoten") +
              " – Anfragen laufen als verschlüsselte Jobs, beide Knoten brauchen denselben Schlüssel.")
        p(self.action_btn(dict(type=self.type, op='request_runner_names', dest=node_id), label="Runner-Namen anfordern",
                          hint="Geladene Runner und Bildquellen des Knotens abfragen; Antwort erscheint unten"))
        p.form_input('runner', "Runner (optional)", id='mb_node_runner', placeholder='tapocam',
                     hint="Bildquelle auf dem Knoten; leer = erste Bildquelle")
        p(self.action_btn_parametric("Bild anfordern", dict(type=self.type, op='request_image', dest=node_id,
                                                            runner='#mb_node_runner'),
                                     hint="Bild anfordern; es erscheint unter Bilder, Fehler kommen als Textnachricht"))

    def node_jobs(self, node_id: str) -> list:
        with self._lock:
            return [(msg_id, dict(e, replies=list(e['replies']))) for msg_id, e in self.sent_jobs.items()
                    if same_node(e.get('dest'), node_id)][::-1]

    def reply_html(self, reply: dict) -> str:
        r = reply.get('r') or {}
        if isinstance(r, dict) and 'runners' in r:
            sources = r.get('image_sources') or []
            return (f"Runner: {w.htmlentities(', '.join(r['runners']))}<br>Bildquellen: "
                    f"{w.htmlentities(', '.join(sources)) or 'keine'}")
        return self.short_json(r)

    def part_node_replies(self, p: base.Page, node_id: str):
        jobs = self.node_jobs(node_id)
        p.h3(f"Gesendete Anfragen ({len(jobs)})")
        if not jobs:
            p.div("Noch keine Anfragen an diesen Knoten.")
            return
        rows = [['Zeit', 'Anfrage', 'Antwort']]
        for msg_id, e in jobs:
            answer = '<br>'.join(self.reply_html(rp) for rp in e['replies']) or w.badge("wartet", kind='warn')
            rows.append([e['time'].strftime('%d.%m. %H:%M:%S'), w.s(e['job'].get('op', '')), answer])
        p(w.table(rows))

    def part_node_packets(self, p: base.Page, node_id: str):
        with self._lock:
            entries = [dict(e, notes=list(e['notes'])) for e in self.packet_log if same_node(e['from_id'], node_id)]
        p.h3(f"Empfangene Pakete ({len(entries)})")
        if not entries:
            p.div("Keine Pakete dieses Knotens im Paket-Log.")
            return
        signal = self.hint_header('SNR', self.HINT_SNR) + ' / ' + self.hint_header('RSSI', self.HINT_RSSI)
        p(w.table([['Zeit', 'Von', 'An', 'Port', 'Größe', signal, 'Hops', 'Status', '']] +
                  [self.packet_row(e) for e in entries[:MAX_NODE_PACKETS]]))
