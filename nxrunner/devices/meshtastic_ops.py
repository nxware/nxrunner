"""
Ops-Seite des MeshtasticBot

    op=stop_periodic          periodisches Senden der Automations anhalten (bis zum Fortsetzen oder Neustart)
    op=resume_periodic        periodisches Senden fortsetzen
    op=deactivate_automations alle Automations dauerhaft deaktivieren (gespeichert)
    op=cancel_transfers       laufende Bild-/Job-Uebertragungen und wartende Wiederholungen abbrechen
"""
from nwebclient import base
from nwebclient import web as w
from nwebclient.runner import op


class MeshtasticOpsPages:
    """
    Mixin fuer den MeshtasticBot. Erwartet self._lock, self._duty_retry, self.periodic_items, self.save_automations,
    self.nav(p, active), self.action_btn, self.success, self.info.
    """

    periodic_paused = False
    _transfer_generation = 0
    _transfers_running = 0

    # --- von MeshtasticBot._send_fragments genutzt ------------------------------------------------------

    def transfer_begin(self) -> int:
        """ Beginn einer Uebertragung, :return: Generation, an der transfer_cancelled den Abbruch erkennt """
        with self._lock:
            self._transfers_running += 1
            return self._transfer_generation

    def transfer_end(self):
        with self._lock:
            self._transfers_running = max(0, self._transfers_running - 1)

    def transfer_cancelled(self, generation: int) -> bool:
        return generation != self._transfer_generation

    # --- Operationen ---------------------------------------------------------------------------------

    @op("Periodisches Senden der Automations anhalten (gilt bis zum Fortsetzen oder Neustart des Runners)",
        result={'success': 'bool', 'message': 'str'})
    def stop_periodic(self):
        self.periodic_paused = True
        self.info("Periodisches Senden der Automations angehalten")
        return self.success("Periodisches Senden angehalten", ui_reload=True)

    @op("Periodisches Senden der Automations fortsetzen", result={'success': 'bool', 'message': 'str'})
    def resume_periodic(self):
        self.periodic_paused = False
        self.info("Periodisches Senden der Automations fortgesetzt")
        return self.success("Periodisches Senden fortgesetzt", ui_reload=True)

    @op("Alle Automations deaktivieren (bleibt nach einem Neustart, wieder aktivieren auf der Seite Automations)",
        result={'success': 'bool', 'message': 'str'})
    def deactivate_automations(self):
        with self._lock:
            active = [item for item in self.periodic_items if item.get('active', True)]
            for item in active:
                item['active'] = False
        self.save_automations()
        return self.success(f"{len(active)} Automations deaktiviert", ui_reload=True)

    @op("Laufende Bild- und Job-Uebertragungen und wartende Wiederholungen abbrechen",
        result={'success': 'bool', 'message': 'str'})
    def cancel_transfers(self):
        with self._lock:
            n = self._transfers_running + len(self._duty_retry)
            self._transfer_generation += 1
            self._duty_retry.clear()
        return self.success(f"{n} Übertragungen/Wiederholungen abgebrochen", ui_reload=True)

    # --- Seite -----------------------------------------------------------------------------------------

    def ops_status(self) -> dict:
        with self._lock:
            return {'paused': self.periodic_paused,
                    'automations': sum(1 for i in self.periodic_items if i.get('active', True)),
                    'transfers': self._transfers_running, 'retries': len(self._duty_retry)}

    def ops_button(self, op_name: str, label: str, hint: str) -> str:
        return self.action_btn(dict(type=self.type, op=op_name), label=label, hint=hint)

    def part_ops(self, p: base.Page, params={}):
        self.nav(p, "Ops")
        st = self.ops_status()
        p.prop("Periodisches Senden", w.badge("angehalten", kind='error') if st['paused']
               else w.badge("aktiv", kind='success'))
        p.prop("Aktive Automations", st['automations'])
        p.prop("Laufende Übertragungen", st['transfers'])
        p.prop("Wartende Wiederholungen", st['retries'])
        toggle = self.ops_button('resume_periodic', "Periodisches Senden fortsetzen",
                                 "Automations senden wieder in ihrem Intervall") if st['paused'] else \
            self.ops_button('stop_periodic', "Periodisches Senden stoppen",
                            "Automations senden nichts mehr, bis fortgesetzt wird")
        rows = [
            [toggle, "Hält nur die Automations an; alles andere sendet weiter. Gilt bis zum Neustart."],
            [self.ops_button('deactivate_automations', "Automations deaktivieren",
                             "Alle Automations dauerhaft deaktivieren"),
             "Deaktiviert alle Automations dauerhaft (gespeichert)."],
            [self.ops_button('cancel_transfers', "Übertragungen abbrechen",
                             "Laufende Bild- und Job-Übertragungen und wartende Wiederholungen abbrechen"),
             "Bricht laufende Übertragungen ab, unabhängig von den Automations."],
        ]
        p(w.table([['Operation', 'Wirkung']] + rows))
        self.part_image_request(p)

    def part_image_request(self, p: base.Page, dest: str = ''):
        """ Bild und Runner-Namen bei einem Knoten anfordern (verschluesselter Job, beide brauchen den Schluessel) """
        p.h3("Bild anfordern")
        p.div("Fordert per verschlüsseltem Job ein Bild an. Ohne Runner-Name liefert die erste Bildquelle "
              "(Runner mit Operation snapshot), Fehler kommen als Textnachricht zurück. Eigene Bildquellen: "
              + (w.htmlentities(', '.join(self.image_sources())) or 'keine'))
        p.form_input('dest', "Knoten", id='mb_req_dest', value=dest, placeholder='!a1b2c3d4',
                     hint="Knoten-ID des anderen MeshtasticBot")
        p.form_input('runner', "Runner (optional)", id='mb_req_runner', placeholder='tapocam',
                     hint="Name der Bildquelle auf dem anderen Knoten; leer = erste Bildquelle")
        p(self.action_btn_parametric("Bild anfordern", dict(type=self.type, op='request_image', dest='#mb_req_dest',
                                                            runner='#mb_req_runner'),
                                     hint="Bild beim Knoten anfordern, es erscheint unter Bilder"))
        p(self.action_btn_parametric("Runner-Namen anfordern", dict(type=self.type, op='request_runner_names',
                                                                    dest='#mb_req_dest'),
                                     hint="Runner und Bildquellen des Knotens abfragen (Antwort unter Jobs)"))
