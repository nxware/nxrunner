"""
Bilder und Runner-Namen bei einem anderen MeshtasticBot anfordern (verschluesselte Jobs, Port 256, Kennung nJ)

Bildquellen sind geladene Runner mit der Operation snapshot, die {image: Base64-JPEG} liefert
(nxrunner.linux:Webcam, nxbot.smarthome:TapoCam, nxbot.rpi:RPiCam).

    op=request_image dest [runner]   beim Knoten dest ein Bild anfordern; ohne runner liefert die erste Bildquelle.
                                     Das Bild kommt per Bilduebertragung zurueck, ein Fehler als Textnachricht.
    op=request_runner_names dest     Runner-Namen und Bildquellen des Knotens anfordern (Antwort als Job-Ergebnis)
    op=image_request [runner]        (Empfaenger) Bild aufnehmen und an den Anfrager senden
    op=runner_names                  geladene Runner und Bildquellen dieses Knotens
"""
import base64
import threading

from nwebclient.runner import op

SNAPSHOT_OP = 'snapshot'


def is_image_source(runner) -> bool:
    return hasattr(runner, 'execute_' + SNAPSHOT_OP)


class MeshtasticRemotePages:
    """
    Mixin fuer den MeshtasticBot. Erwartet self.send_job, self.send_image, self.sendText, self.getParentClass,
    self.success, self.fail, self.info, self.type.
    """

    def local_dispatcher(self):
        from nwebclient import runner as r
        return self.getParentClass(r.LazyDispatcher)

    def loaded_runners(self) -> list:
        d = self.local_dispatcher()
        return list(d.loaded()) if d is not None else []

    def image_sources(self) -> list:
        return [x.type for x in self.loaded_runners() if is_image_source(x)]

    def find_image_source(self, name: str = ''):
        """ :return: (runner, fehlermeldung) """
        if not name:
            sources = [x for x in self.loaded_runners() if is_image_source(x)]
            return (sources[0], None) if sources else (None, "kein geladener Runner liefert ein Bild")
        d = self.local_dispatcher()
        runner = d.get_runner(name) if d is not None else None
        if runner is None:
            return None, f"Runner {name} nicht gefunden"
        if not is_image_source(runner):
            return None, f"Runner {name} liefert kein Bild (keine Operation {SNAPSHOT_OP})"
        return runner, None

    # --- Anfrager ------------------------------------------------------------------------------------

    @op("Bei einem anderen Knoten (dest, z.B. !a1b2c3d4) ein Bild anfordern; ohne runner liefert seine erste "
        "Bildquelle. Das Bild kommt als Bilduebertragung, ein Fehler als Textnachricht.",
        result={'success': 'bool', 'message': 'str', 'id': 'int'})
    def request_image(self, dest: str = '', runner: str = ''):
        if not dest or dest in ('^all', '!ffffffff'):
            return self.fail("dest angeben (Knoten-ID), Bilder werden nicht an alle angefordert")
        return self.send_job(dict(type=self.type, op='image_request', runner=runner.strip()), dest=dest)

    @op("Runner-Namen und Bildquellen eines anderen Knotens anfordern (Antwort unter Jobs und auf der Knotenseite)",
        result={'success': 'bool', 'message': 'str', 'id': 'int'})
    def request_runner_names(self, dest: str = ''):
        if not dest or dest in ('^all', '!ffffffff'):
            return self.fail("dest angeben (Knoten-ID)")
        return self.send_job(dict(type=self.type, op='runner_names'), dest=dest)

    # --- Empfaenger ----------------------------------------------------------------------------------

    @op("Geladene Runner und Bildquellen (Runner mit Operation snapshot) dieses Knotens",
        result={'success': 'bool', 'message': 'str', 'runners': 'list', 'image_sources': 'list'})
    def runner_names(self):
        return self.success(runners=[x.type for x in self.loaded_runners()], image_sources=self.image_sources())

    @op("(Empfaenger einer Bildanforderung) Bild der Quelle runner aufnehmen und an src senden; Fehler als Text",
        result={'success': 'bool', 'message': 'str', 'runner': 'str'})
    def image_request(self, runner: str = '', src: str = ''):
        if not src:
            return self.fail("Absender unbekannt")
        source, error = self.find_image_source(runner)
        if source is None:
            self.sendText(f"Bild: {error}", src)
            return self.fail(error)
        threading.Thread(target=self.send_snapshot, args=(source, src), daemon=True,
                         name='mb_image_request').start()
        return self.success(f"Bild von {source.type} wird gesendet", runner=source.type)

    def send_snapshot(self, source, dest: str):
        try:
            res = source.execute({'type': source.type, 'op': SNAPSHOT_OP})
            if not res.get('success') or not res.get('image'):
                raise RuntimeError(res.get('message') or 'kein Bild im Ergebnis')
            sent = self.send_image(base64.b64decode(res['image']), dest=dest)
            if not sent.get('success'):
                raise RuntimeError(sent.get('message'))
            self.info(f"Bild von {source.type} an {dest} gesendet ({sent.get('fragments')} Pakete)")
        except Exception as e:
            self.info(f"Bildanforderung von {dest}: {source.type}: {e}")
            self.sendText(f"Bild {source.type}: {e}"[:200], dest)
