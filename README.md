# meshcore-testbot

**English:** A small Python service for a [MeshCore](https://github.com/meshcore-dev/MeshCore) companion radio (e.g. Heltec V3) connected via USB to a Linux machine. It provides a minimal web UI and JSON API, a test bot that answers "test" in a channel with the hop count and the resolved route through the mesh, an hourly neighbour monitor for your own repeater with Telegram notifications, a repeater clock watch, and an optional hook for an external route-map renderer. Code comments and the rest of this README are in German.

---

Ein kleiner Python-Dienst für einen MeshCore-Companion, der per USB an einem Linux-Rechner hängt. Er bündelt eine schlichte Web-Oberfläche, einen Test-Bot, der auf Testnachrichten mit dem Weg durchs Netz antwortet, einen stündlichen Nachbar-Monitor für den eigenen Repeater und eine Schnittstelle für eine Routenkarte.

Hintergrund, Hardware und Rechtslage (Sendeleistung, Sendezeit) stehen im Artikel [MeshCore mit Heltec V3: eigenes LoRa-Funknetz ohne Mobilfunk](https://serverimkeller.de/meshcore-heltec-v3-lora-mesh).

## Was es kann

**Test-Bot im Kanal** (`PUBLIC_TEST_REPLY_ENABLED=1`)

- Reagiert im Kanal `PUBLIC_CHANNEL_IDX` auf Nachrichten, deren Text (ohne den vorangestellten Absendernamen) das ganze Wort „test“ enthält, egal ob groß oder klein geschrieben.
- Wartet 5 Sekunden, damit Flood-Kopien desselben Pakets über andere Wege eintreffen, und antwortet dann im selben Kanal, zum Beispiel:
  ```
  @Knoten1 ↩ 5 Hops Flood · 42 km · über 3 Wege
  Weg: Alpha→Bravo→Charlie→Delta→Echo→MeinKnoten
  🗺 https://…
  ```
- Den Weg liest der Bot aus den `RX_LOG_DATA`-Ereignissen der Firmware, denn die Nachrichten-Ereignisse selbst liefern nur die Hop-Zahl. Bei mehreren Kopien desselben Pakets zeigt er den kürzesten Weg und zählt die Wege.
- Hop-Kennungen (1 oder mehr Byte je Station) werden über eine eigene Namens-Datenbank in Kurznamen übersetzt. Repeater haben Vorrang. Passen mehrere Knoten zur selben Kennung, wählt der Bot den geografisch plausibelsten Weg vom Absender über alle Stationen bis nach Hause (Sprünge über `MAX_HOP_KM` werden bestraft, bei mehrdeutigen Kennungen auch seit `HOP_STALE_DAYS` stumme Knoten) und markiert unsichere Namen mit `?`. Unbekannte Stationen erscheinen als Hex-Kennung.
- Die Entfernung erscheint nur, wenn der Absendername in der Namens-DB mit Position steht und `HOME_LAT`/`HOME_LON` gesetzt sind.
- Die Antwort hält das Byte-Limit der Firmware ein (160 Byte inklusive `"<eigener Name>: "`, höchstens `MAX_MSG_CHARS`). Zu lange Wege werden gekürzt: erst die Namen, dann Stationen aus der Mitte (`→+4→`). Passt der Kartenlink nicht mehr hinein, kommt er als zweite Nachricht `Karte: <link>`.
- Drossel: höchstens eine Antwort pro Minute insgesamt und eine alle 10 Minuten pro Absender (Namen in `PUBLIC_REPLY_EXEMPT` nur ohne Absender-Sperre). Der Zustand liegt nur im Speicher.
- Optional (`PATH_DM_ENABLED=1`) geht zusätzlich eine ausführliche Auswertung als DM an den eigenen Companion (`PATH_DM_TARGET_KEY`): Anfang der Nachricht, Hops, Flood/Direkt, SNR und RSSI der letzten Teilstrecke, Entfernung, Weg. Diese DM geht bei jeder Testnachricht raus, auch wenn die Kanalantwort gedrosselt ist.

**Routenkarte** (`MESHMAP_ENABLED=1`, optional)

Vor jeder Kanalantwort schickt der Bot per HTTP-POST an `MESHMAP_URL` ein JSON mit `id`, `points` (Absender, Repeater mit Hop-Nummer, Kurzname und Position, eigener Standort), `info` (Hops, Route, SNR/RSSI, Zahl der Wege, vollständige Stationsliste mit Status, weitere Wege) und `"html": true`, Kopfzeile `X-Auth: <MESHMAP_TOKEN>`. Erwartet wird `{"ok": true, "short_url": "…"}`; der Link landet in der Antwort. **Der Dienst, der daraus Karte und Seite baut, ist nicht Teil dieses Repos.** Ohne ihn geht die Textantwort ganz normal raus.

Datenschutz: Der eigene Standort landet nur verschoben auf der Karte (`MAP_HOME_LAT`/`MAP_HOME_LON`, Standard einige hundert Meter daneben). Stationen im Umkreis von 0,5 km um den echten Standort, etwa der eigene Companion, fallen ganz aus der Punktliste.

**Namens-Datenbank**

Jeder Kontakt-Datensatz, den die Firmware zu einem gehörten Advert hochreicht, wandert nach `data/name_db.json` (Name, Typ, letztes Advert, Position), unabhängig davon, ob das Gerät ihn in seiner Kontakttabelle behält (beim Heltec V3 höchstens 350 Einträge). Einträge werden nie gelöscht, nur ergänzt. So lassen sich Hops auch über Knoten benennen, die nicht mehr in der Gerätetabelle stehen. Beim Start werden optional ein Kontakt-Archiv und `KNOWN_OWN_NODES` eingelesen.

**Nachbar-Monitor** (braucht `REPEATER_KEY` und `REPEATER_ADMIN_PW`)

Alle `NEIGHBOUR_EVERY` Sekunden (Standard 3600) meldet sich der Dienst als Admin am eigenen Repeater an und liest dessen Nachbarliste. Der erste Lauf merkt sich die Nachbarn still, danach geht jeder neue Nachbar mit SNR per Telegram raus (`TG_TOKEN`, `TG_CHAT`). Die Liste in `data/known_neighbours.json` wächst nur, damit kurz verschwundene Nachbarn keine Meldungsflut auslösen.

**Uhren-Wache** (`CLOCK_CHECK_ENABLED=1`, braucht `REPEATER_KEY`)

Alle 6 Stunden fragt der Dienst die Uhr des Repeaters ab (`clock`). Geht sie mehr als `CLOCK_MAX_DRIFT` Sekunden nach, stellt er sie per `clock sync` auf die Zeit des Companions und meldet das per Telegram. Geht sie vor, kommt nur eine Warnung, weil die Firmware keine Korrektur nach hinten annimmt. Verlauf in `data/repeater_clock.csv`.

**DM-Auto-Antwort** (`AUTO_REPLY_ENABLED=1`)

Jede eingehende DM bekommt die Antwort `✓ Empfangen | SNR <x> dB`.

**Web-Oberfläche und API** (Port `WEB_PORT`, Standard 8080)

- `GET /` – Seite mit den letzten Nachrichten (ein- und ausgehend, DM und Kanal, ACK-Status), Aktualisierung alle 3 Sekunden, Formular zum Senden einer DM (Kontaktauswahl siehe Grenzen).
- `GET /api/state` – Kontakte, letzte 120 Nachrichten, Link-Werte, eigene Geräteinfo, Laufzeit.
- `POST /api/send` mit `{"to": "<Name, Key-Anfang oder 64-stelliger Key>", "text": "…"}` – DM mit Wiederholung und Empfangsbestätigung. Fehlt der Kontakt in der Gerätetabelle, wird er einmal aus dem Kontakt-Archiv nachgetragen.
- `GET /api/repeater` – Nachbarliste des eigenen Repeaters, mit `?cli=1` zusätzlich `get tx` und `get radio`.
- `POST /api/repeater/cli` mit `{"cmd": "get radio"}` – Admin-Kommandozeile des Repeaters. Ohne `REPEATER_CLI_WRITE=1` sind nur lesende Befehle erlaubt: alles, was mit `get`, `ver` oder `status` beginnt, und genau `clock`. `clock sync` und alle anderen Befehle geben HTTP 403. Die Uhren-Wache stellt die Uhr intern und braucht die Freigabe nicht.
- `POST /api/trigger_neighbours` – Nachbarliste lesen und als DM an `PATH_DM_TARGET_KEY` schicken.
- `POST /api/local/set-channel` – Kanal einmalig importieren, siehe unten.

**Antennentest** (`antenna_test.py`)

Schickt im festen Takt Traces an den eigenen, direkt erreichbaren Repeater (`REPEATER_KEY`) und zeigt SNR in beide Richtungen (Repeater hört uns, wir hören den Repeater), RSSI und Rauschpegel live an, mit Mittelwert am Ende und Ablage in `data/antenna_test.csv`. Gedacht für den Vergleich von Antennen oder Standorten. Den Web-Dienst vorher stoppen, siehe Grenzen.

```
sudo systemctl stop meshcore-web
sudo sh -c 'set -a; . ./.env; set +a; exec .venv/bin/python antenna_test.py 10 30'   # alle 10 s, 30 Messungen
sudo systemctl start meshcore-web
```

## Voraussetzungen

- Linux-Rechner mit USB, Python 3.10 oder neuer (getestet mit 3.11).
- MeshCore-Board mit **Companion-Firmware in der USB-Variante** (nicht BLE), zum Beispiel Heltec V3. Die Funkparameter müssen zum Netz in deiner Gegend passen; der Artikel nennt die Werte seiner Region.
- Python-Bibliotheken: [`meshcore`](https://github.com/fdlamotte/meshcore_py) (getestet mit 2.3.7) und `aiohttp`, siehe `requirements.txt`.
- Für Nachbar-Monitor, Uhren-Wache und `/api/repeater`: ein eigener Repeater, dessen Admin-Passwort du kennst.
- Für den Test-Bot: der gewünschte Kanal muss auf dem Companion angelegt sein (zum Beispiel mit der MeshCore-App); `PUBLIC_CHANNEL_IDX` ist seine Slotnummer.

## Einrichtung

```
sudo useradd --system --home /opt/meshcore-testbot --groups dialout meshcore
sudo git clone https://github.com/Lafarik/meshcore-testbot.git /opt/meshcore-testbot
cd /opt/meshcore-testbot
sudo python3 -m venv .venv
sudo .venv/bin/pip install -r requirements.txt
sudo cp .env.example .env
sudo chmod 600 .env
sudo chown -R meshcore:meshcore data
sudoedit .env
```

Dann als Dienst starten (Pfade und Nutzer in der Unit bei Bedarf anpassen):

```
sudo cp meshcore-web.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now meshcore-web
journalctl -u meshcore-web -f
```

Im Log sollten `Heltec device: …` und `Serial connection initialized successfully` stehen, danach ist die Seite unter `http://<Rechner>:8080/` erreichbar.

Der Dienst verbindet sich ohne eigenen Reset über DTR/RTS. Laut Hinweis im Code kann ein solcher Reset beim Heltec V3 wie ein langer Druck auf die Boot-Taste wirken und den Companion in einen Rettungsmodus schicken, in dem das Companion-Protokoll nicht mehr antwortet.

### Kanal einmalig importieren

Statt per App lässt sich ein Kanal auch beim Start setzen: `PENDING_CHANNEL_SLOT`, `PENDING_CHANNEL_NAME` und `PENDING_CHANNEL_SECRET` (16 Byte als 32 Hex-Zeichen) in `.env` eintragen, Dienst starten, Erfolg im Log prüfen (`Startup channel import completed`), die drei Zeilen wieder entfernen und `PUBLIC_CHANNEL_IDX` auf denselben Slot setzen. Der Test-Bot hört bis zum nächsten Neustart automatisch auf dem neuen Slot, danach gilt wieder `PUBLIC_CHANNEL_IDX`.

Alternativ zur Laufzeit, nur von localhost und nur einmal pro Dienststart: `CHANNEL_ADMIN_TOKEN` setzen, dann

```
curl -X POST http://localhost:8080/api/local/set-channel \
  -H "X-Channel-Admin-Token: <Token aus .env>" \
  -H "Content-Type: application/json" \
  -d '{"slot": 1, "name": "<Kanalname>", "secret": "<32 Hex-Zeichen>"}'
```

### Optionale Eingabedateien in `data/`

- `contacts_archive_latest.json`: `{"contacts": {"<pubkey>": {…}}}` mit Kontakt-Datensätzen im Format der meshcore-Bibliothek (`adv_name`, `type`, `last_advert`, `adv_lat`, `adv_lon`, `out_path…`). Füllt die Namens-DB beim ersten Start und dient `/api/send` als Nachschlagewerk.
- `online_nodes.json`: `{"stand": "…", "nodes": {"<pubkey>": {"name", "lat", "lon", "last_advert"}}}`, zum Beispiel ein Auszug der offiziellen MeshCore-Karte. Wird nur für Hops genutzt, die der eigene Knoten nie oder ohne Position gehört hat.

Beide Dateien erzeugt dieses Repo nicht; ohne sie läuft alles, nur kennt die Namens-DB anfangs weniger Knoten.

## Umgebungsvariablen

Alle Werte mit Kommentar stehen in `.env.example`. Die wichtigsten:

| Variable | Standard | Bedeutung |
|---|---|---|
| `MESH_PORT` | `/dev/ttyUSB0` | serieller Port des Companions |
| `WEB_HOST` / `WEB_PORT` | `0.0.0.0` / `8080` | Adresse und Port der Web-Oberfläche |
| `MESH_DATA_DIR` | `./data` | Ablage für Namens-DB, Nachbarliste, CSV |
| `PUBLIC_TEST_REPLY_ENABLED` | `0` | Test-Bot an |
| `PUBLIC_CHANNEL_IDX` | `0` | Kanal-Slot des Test-Bots |
| `PATH_DISPLAY_DEST` | `MeinKnoten` | letzte Station in der Wegangabe |
| `HOME_LAT` / `HOME_LON` | `0` / `0` | eigener Standort für die Entfernung |
| `PATH_DM_ENABLED`, `PATH_DM_TARGET_KEY` | `0`, leer | Auswertung als DM an den eigenen Companion |
| `AUTO_REPLY_ENABLED` | `0` | DMs automatisch quittieren |
| `REPEATER_KEY`, `REPEATER_ADMIN_PW` | leer | eigener Repeater und Admin-Passwort |
| `NEIGHBOUR_EVERY` | `3600` | Takt des Nachbar-Monitors in Sekunden |
| `REPEATER_CLI_WRITE` | `0` | Schreibbefehle über die API erlauben |
| `CLOCK_CHECK_ENABLED` | `1` | Uhren-Wache (nur mit `REPEATER_KEY`) |
| `TG_TOKEN`, `TG_CHAT` | leer | Telegram-Bot und Chat für Meldungen |
| `MESHMAP_ENABLED`, `MESHMAP_URL`, `MESHMAP_TOKEN` | `0`, leer, leer | externer Kartendienst |

## Sicherheit

- **Die Web-Oberfläche hat keine Anmeldung.** Wer sie erreicht, kann in deinem Namen DMs senden und den Repeater abfragen. Standardmäßig lauscht sie auf allen Schnittstellen (`WEB_HOST=0.0.0.0`). Nur im Heimnetz hinter der Firewall betreiben, oder `WEB_HOST=127.0.0.1` setzen und einen Reverse-Proxy mit Anmeldung davorschalten. Nie direkt ins Internet stellen.
- **Admin-Funktionen:** Mit `REPEATER_ADMIN_PW` meldet sich der Dienst als Admin am Repeater an. Schreibende Befehle über `/api/repeater/cli` bleiben gesperrt, solange `REPEATER_CLI_WRITE=0` gilt; so lassen. Die Uhren-Wache stellt die Repeater-Uhr dagegen selbständig (`clock sync`); wer das nicht will, setzt `CLOCK_CHECK_ENABLED=0`.
- **`.env` enthält Geheimnisse** (Admin-Passwort, Telegram-Token, Karten-Token, gegebenenfalls Kanalschlüssel): `chmod 600`, nie einchecken (steht in `.gitignore`). `PENDING_CHANNEL_SECRET` nach dem Import wieder entfernen.
- `/api/local/set-channel` antwortet nur auf Anfragen von localhost und nur mit gesetztem `CHANNEL_ADMIN_TOKEN`; nach einem erfolgreichen Import ist das Token für den Rest der Laufzeit ungültig.
- Nachrichten aus dem Mesh sind fremde Eingaben. Die Web-Oberfläche zeigt sie als Text an, nicht als HTML.
- Das Log (`journalctl`) enthält alle empfangenen Nachrichten im Klartext.

## Grenzen

- **Nur ein Prozess am seriellen Port.** Solange der Dienst läuft, können weder `antenna_test.py` noch andere Werkzeuge (z. B. `meshcli`) auf den Companion zugreifen. Wer es vergisst, bekommt Timeouts.
- **Kontaktauswahl und Link-Anzeige der Web-Oberfläche bleiben leer.** `contacts_loop()` und `trace_loop()` sind im Code vorhanden, werden beim Start aber bewusst nicht gestartet: Das Einlesen einer vollen Kontakttabelle hat früher den Empfang blockiert. Senden geht über `/api/send`: mit vollem 64-stelligem Key, oder mit Name bzw. Key-Anfang, wenn der Kontakt im Kontakt-Archiv steht. Der Empfänger muss in der Kontakttabelle des Geräts stehen oder sich aus dem Archiv nachtragen lassen.
- Kanalnachrichten tragen keinen Absenderschlüssel, nur den Namen vor dem Doppelpunkt. Entfernung und Startpunkt der Karte hängen daher an einem Namensvergleich mit der Namens-DB.
- Die Zuordnung von Hop-Kennungen ist eine Schätzung. Mit 1 Byte je Station teilen sich viele Repeater dieselbe Kennung; erst 2-Byte-Pfade lassen sich meist eindeutig zuordnen.
- SNR und RSSI messen immer nur die letzte Funkstrecke zum eigenen Companion, nicht die Verbindung des Absenders. Im Kanal gibt der Bot sie deshalb nicht aus.
- Jede Kanalantwort ist eine Flood-Sendung durch das ganze Netz und kostet Sendezeit, auch bei allen Repeatern unterwegs. Drossel nicht lockern; die erlaubte Sendezeit (in Deutschland auf 869,4–869,65 MHz höchstens 10 Prozent pro Stunde ohne normgerechten Kanalzugang) gilt auch für den eigenen Knoten.
- Repeater drosseln Admin-Abfragen, bis hin zu verweigerten Logins. `NEIGHBOUR_EVERY` und `CLOCK_EVERY` deshalb großzügig lassen.
- Nachrichtenliste und Drossel liegen nur im Speicher und sind nach einem Neustart leer.
- Getestet mit Heltec V3 und `meshcore` 2.3.7. `meshadmin.py` umgeht, dass die `req_*_sync`-Aufrufe dieser Version große Admin-Antworten verlieren; neuere Bibliotheksversionen sind nicht geprüft.
- Kartendienst, Kartenauszug und Kontakt-Export sind nicht enthalten.

## Dateien

| Datei | Inhalt |
|---|---|
| `meshcore_web.py` | Dienst: Web-Oberfläche, API, Test-Bot, Namens-DB, Nachbar-Monitor, Uhren-Wache |
| `meshtrace.py` | Trace zum Repeater, SNR in beide Richtungen |
| `meshadmin.py` | Admin-Login und ereignisbasiertes Lesen von Status, Telemetrie und Nachbarn |
| `antenna_test.py` | Antennentest per Trace |
| `meshcore-web.service` | systemd-Beispiel |
| `.env.example` | Beispielkonfiguration |

## Lizenz

MIT, siehe `LICENSE`. Die genutzte Bibliothek `meshcore` steht ebenfalls unter MIT, `aiohttp` unter Apache-2.0 (mit MIT-Anteilen).
