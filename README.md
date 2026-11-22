# olliSearch – Prototyp

Scala 3/Pekko, Kafka/CBOR und Solr. Quellen, Configset und Releasewerkzeuge liegen gemeinsam in diesem Serviceverzeichnis. Der Stand ist ein interner Prototyp, kein produktiv abgenommener Suchdienst.

## Funktionsumfang

- `EntityStateAvailable` aus `entity.states.v1` und `entity.states.v1.backfill`: vollständige Zustände, technischer Revisionszähler, Lifecycle `active|deleted`.
- Eine Entity entspricht einem Solr-Dokument. Updates ersetzen alle bisherigen Properties; Deleted bleibt standardmäßig suchbar.
- Tenantgebundene Suche, optionaler Projektfilter und Projekt-Allowlist. Kein frei wählbarer Tenant im Request.
- Explizit aktivierte, unveränderliche `search`-Metaschemas aus olliSchema: Selektoren, Gewichte, Analyzer und Snippetfreigabe.
- Ohne aktiviertes Profil: ID und Stringwerte aus `entity.data`. Numerische Filter, Referenzauflösung und Facetten sind kein Bestandteil dieser Volltextsuche.
- BM25/eDisMax, AND zwischen Suchbegriffen auch über mehrere Properties, zitierte Phrasen innerhalb eines Feldes, Unicode-Snippets und konkrete JSON Pointer.
- TXT/MD (UTF-8) und textbasierte PDFs mit Seitenfundstellen. PDF-Parsing läuft in einem separaten JVM-Prozess mit 256 MiB Heap und 30 Sekunden Zeitlimit.
- Dauerhafte Arbeitswarteschlange: Entity-Properties werden zuerst indiziert, Medien asynchron ergänzt. Fehlgeschlagene Extraktionen werden wiederholt; neuere Zustände ersetzen alte Aufgaben.
- Signierte, 15 Minuten gültige Cursor; keine ungeprüften Gesamtzahlen und keine öffentlichen Solr-Scores.

## Änderungen an Nachbarservices

**olliEntity:** Die vorhandene persistente Outbox trägt zusätzlich den Vollzustand. Die Publikation gilt erst nach Bestätigung von altem Event-Topic und neuem State-Topic als abgeschlossen. Wiederholungen behalten Identität und Revision; Empfänger müssen Duplikate vertragen. Altes `entity.events` v2 bleibt unverändert.

`IntegrationState` rekonstruiert den letzten aktiven oder gelöschten Zustand aus dem Journal. `sourceRevision` zählt fachliche Entity-Events, keine Outbox-ACKs. Ein erneutes Create nach Delete setzt die Revision nicht zurück. Alte Journaleinträge lesen sich dank zusätzlicher Codec-Defaults weiterhin; noch offene alte Publikationen erhalten ihren exakten Zustand beim Replay.

**olliSchema:** `metaType=search`, typisierte Prüfung von `x-olli-search`, eingeschränkte Suchselektoren und aktualisierte OpenAPI-Enums. Die grundsätzlichen OlliSchema-Befunde A07/A08 werden dadurch nicht pauschal als behoben erklärt.

## Build

JDK 17 oder neuer, sbt; `olli-event-core` muss wie bei den anderen Services lokal publiziert oder über das konfigurierte Artefaktrepository verfügbar sein.

```powershell
sbt test stage
```

Launcher: `target/universal/stage/bin/olli-search` bzw. `.bat`. In Umgebungen ohne erlaubte Loopback-Verbindungen kann sbt keine Test-JVM per Socket steuern; dort ist `sbt "set Test / fork := false" test` möglich. Das ersetzt keine echten Solr-/Kafka-Integrationstests.

Tests des tatsächlichen Configsets benötigen einen **separaten Wegwerf-Core** mit diesem Configset:

```powershell
$env:OLLI_SEARCH_SOLR_TEST_URL = 'http://127.0.0.1:8984/solr/ollisearch-test'
sbt 'testOnly de.bizgrid.olli.search.SolrIntegrationSpec'
```

Der Test schreibt ausschließlich eigene zufällige Test-Entities und verweigert andere Core-Namen. Ohne Test-Core wird er ausdrücklich als nicht ausgeführt markiert. Testinhalt: Isolation, Ranking, feldübergreifendes AND, Highlights, veraltete Revisionen und Delete-Aufbewahrung.

## Infrastruktur und Start

1. olliSchema-Erweiterung bauen und ausrollen, wenn Search-Profile verwendet werden.
2. Auf dem bestehenden Kafka-Cluster `entity.states.v1` und `entity.states.v1.backfill` anlegen: Key Entity-ID, `cleanup.policy=compact`, `max.message.bytes=8388608`. Keine Tombstones für fachliche Deletes. Die vorhandene Partitionszahl später nicht beiläufig verändern. Für den Prototyp eine Partition, Replikationsfaktor passend zum vorhandenen Cluster.
3. Neue EntityRegistry bauen/ausrollen. Producer-Konfiguration `entity.kafka.producer.state-topic` überschreibt bei Bedarf den Default `entity.states.v1`.
4. `deploy/search.conf.example` als **externe** Konfiguration kopieren. Tenant, optional Projekte, zufällige Zugangstokens, Cursor-Schlüssel und erreichbare Infrastrukturadressen setzen. Platzhalter werden beim Start abgelehnt. Keine Secrets einchecken.
5. Solr und olliSearch mit `deploy/compose.yaml` starten. Solr-Port ist nur an Loopback gebunden, die Such-API standardmäßig ebenfalls. Für den internen Serverzugriff `OLLI_BIND_ADDRESS` bewusst auf die private Serveradresse setzen.
6. `/health/ready` und fachliche Suche testen. Bestehende Entities anschließend mit dem unten beschriebenen Export nachliefern.

Das Compose-Paket erzeugt keinen neuen Kafka-/Cassandra-Cluster und verändert keine bestehenden Infrastrukturvolumes. Es verwendet `solr:9.9.0`, einen eigenen Core und persistente Volumes für Solr, Extraktionscache und Aufträge. Solr-Configsets werden beim erstmaligen Anlegen eines Cores kopiert; ein geändertes Configset aktualisiert vorhandene Cores nicht automatisch.

Die Basisadressen im Beispiel sind zu prüfen, insbesondere der MediaStore-Port. Private Medien benötigen einen gültigen Capability-Token (`media-token`/`OLLI_SEARCH_MEDIA_TOKEN`), der den Zugriff auf die betreffenden IDs erlaubt. Der Prototyp stellt selbst keine Media-Rechte aus und umgeht den MediaStore nicht.

## Suche

`POST /api/search/v1/query`, Header `Authorization: Bearer <tenantgebundener Token>`.

```json
{"query":"Brandschutz Tür","deletion":"all","pageSize":10}
```

`projectId` schränkt zusätzlich ein. `deletion` erlaubt `all` (Default), `active`, `deleted`. Suchbegriffe sind Text; Solr-Feldabfragen, lokale Parameter und ausführbare Abfragesyntax werden nicht freigegeben. Doppelte Anführungszeichen bilden Phrasen.

Ein Ergebnis enthält `entityId`, `deleted`, `stateRef:{type:current}`, `locations`, `partial` und `indexingStatus`. Keine Entity-Payload. `indexingStatus` unterscheidet `pending`, `complete`, `unsupported`, `blocked` und `no-text`. Die Fundstelle enthält Pointer oder Medienlocator, ursprüngliche `sourceRevision`, optional Snippet und Unicode-Codepoint-Bereiche `[start,end)`. PDF-Seiten zählen ab 1.

`snippet:false` erhält die Auffindbarkeit, unterdrückt jedoch im Prototyp die komplette betreffende Fundstelle in der Antwort. `index:false` schließt den Text aus dem Index aus. Allein nicht ausgebbare Treffer können daher `locations:[]` liefern. Das ist noch keine olliAccess-Prüfung.

Limits: 500 Codepoints Anfrage, 32 Suchterme, 100 Ergebnisse/Seite, 10.000er Pagination-Grenze, 128 Textstellen und 500.000 Codepoints je Entity. Begrenzte Dokumente tragen `partial:true`. Solr-Zeitüberschreitungen ergeben 503 statt eines falschen Suchendes. Maximal acht Suchanfragen laufen gleichzeitig.

Siehe [OpenAPI](openapi.yaml), [Entity-Beispiel](examples/entity-create.json), [Profil-Beispiel](examples/search-profile-data.json).

## Search-Profile aktivieren

In olliSchema eine gültige, freigegebene Meta-Schema-Entity mit `metaType:search` und konkretem Released-Ziel anlegen. Danach in der externen Suchkonfiguration:

```hocon
profiles = [{
  tenant = "e288d0f8-ad0a-4f5e-bfe5-171e44402801"
  target = "https://bizgrid.de/ollischema/demo/building/room-v1.json"
  uuid = "<UUID der Meta-Schema-Entity>"
  etag = "<etag aus GET /schemas/{uuid}, Accept: application/json>"
}]
```

Genau eine Bindung je Tenant und Ziel; kein implizites Mischen. Fehlender Dienst, falscher ETag oder ungültiges aktives Profil verhindern den Start. Die Annotation selbst wird zusätzlich in olliSearch geprüft. Selektoren unterstützen `.Property`, `[0]`, `[*]`; konkrete Ergebnisse verwenden JSON Pointer. Ausdrücklicher Ausschluss gewinnt; widersprüchliche positive Regeln werden nicht stillschweigend priorisiert.

**Profilwechsel verlangt im Prototyp einen Neuaufbau** mit neuem Core, neuer Consumer-Gruppe und neuer `generation`. Ein im Core gespeicherter Konfigurationsfingerprint verhindert den Start mit abweichender Profil-/Generationskonfiguration im alten Core. Automatische Profilaktivierung/-migration und ein Admin-UI sind späterer Ausbau.

## Medienvertrag

Die Media-Entity-ID bleibt die Ergebnis-ID. Der Prototyp akzeptiert die bestehende MediaData-Struktur direkt in `data` (mit `id`, `mediaKind`, `contentType`, `sha256`, `status`) oder einen expliziten Deskriptor unter `data.media`:

```json
{
  "Name":"Raumbuch.pdf",
  "media":{
    "id":"<dieselbe UUID wie die Media-Entity>",
    "contentType":"application/pdf",
    "sha256":"<64 hexadezimale Zeichen des Originals>",
    "scanStatus":"cleared"
  }
}
```

Andere Scanstatus als `cleared` bzw. der MediaRegistry-Status `available` schließen die Inhaltsindizierung aus, auch bei vorhandenem Cache. Die Bytes stammen aus `GET /api/media/{id}/content` des konfigurierten MediaStore; der Hash muss exakt zum Zustand passen. Ein neueres Original wird niemals unter einer alten Revision indiziert. Cacheeinträge sind nach Tenant, Media-ID, Hash, Format und Extraktorversion getrennt.

**Integrationsgrenze:** Im untersuchten olliMedia-Code wurde keine automatische Spiegelung seiner eigenen Metadatenereignisse in diese Media-Entity-Struktur gefunden. Die MediaData-Struktur bzw. der Deskriptor muss vom vorhandenen Integrations-/Schreibpfad gepflegt werden; eigenständige MediaRegistry-Einträge ohne Entity werden nicht stillschweigend zu Such-Entities umgedeutet. Die Suche selbst legt keine fachlichen Entities an. Vor End-to-End-Abnahme mit bestehenden Medien ist dieser Übergang zu bestätigen bzw. zu ergänzen.

Keine automatische Office-/SVG-/Illustrator-/Visio-Erkennung und kein OCR in dieser ersten Fassung. Verschlüsselte oder beschädigte PDFs werden nicht als erfolgreich extrahiert gemeldet. Bei nicht unterstützten Formaten bleiben die Entity-Metadaten suchbar.

## Wiederaufbau und gelöschte Entities

Im neuen EntityRegistry-Paket ist `bin/export-states-main` enthalten. Mit derselben externen Cassandra-/Kafka-Konfiguration starten. Es liest die vorhandenen `entity-*`-Journale, faltet jedes Journal und publiziert ausschließlich dessen letzten Zustand. Auch ein gelöschter Zustand enthält den letzten Inhalt. Der Export schreibt in das separate Topic `entity.states.v1.backfill`; so überschreibt ein verspäteter älterer Export nicht den neuesten Live-Wert bei Kafka-Compaction. Die Suche vergleicht Quellrevisionen über beide Topics. Aus dem Eventlog werden keine zusätzlichen Fachversionen angelegt.

Voraussetzung: Journal vollständig aufbewahren; der aktuelle Registry-Code löscht keine Journalereignisse und verwendet keine Snapshots. Eine spätere Journalbereinigung benötigt vorher ein gleichwertiges retained-state-Archiv. Ein beschädigtes oder unbekanntes Journalereignis lässt den Export fehlschlagen.

Für den Such-Rebuild einen neuen Core mit versioniertem Configset, neue Gruppe und neue Generation konfigurieren, Export ausführen, abnehmen und erst dann den Zugang umschalten. Der alte Core bleibt als Rückweg bestehen. Auch die Medienoriginale bzw. reproduzierbare Extraktionen müssen aufbewahrt werden; ein endgültig entfernter Medieninhalt ist aus Entity-Metadaten allein nicht rekonstruierbar.

Die interne Solr-Versionszahl ist `2 * sourceRevision + phase` (`0`: Properties/Pending, `1`: vollständig verarbeitet). Das ist **keine Fachversion**. Die Solr-Update-Chain verwirft gleiche und ältere Revisionen; spätere Extraktion eines alten Standes kann neuere Inhalte nicht ersetzen. Externe Revisionen werden niemals in Solrs `_version_` geschrieben.

Die lokale Auftragsablage ist für genau einen olliSearch-Prozess ausgelegt und exklusiv gesperrt. Bei Verlust dieser Ablage und des Indexes erfolgt ein Rebuild aus dem Journal. Horizontale Skalierung benötigt einen gemeinsam transaktional nutzbaren Auftragsstore oder eine entsprechende Kafka-Auftragstopologie.

Vor der Kafka-Bestätigung werden der lokale Auftrag und das Solr-Transaktionslog
dauerhaft geschrieben. Das Configset verlangt dafür ausdrücklich `syncLevel=FSYNC`;
der Service prüft dies beim Start am tatsächlich geladenen `solrconfig.xml` und
verweigert den Start bei fehlender oder schwächerer Einstellung. Ein Hard Commit
alle 15 Sekunden schreibt die Indexsegmente; ein Soft Commit jede Sekunde macht
Änderungen suchbar. Es gibt keinen indexweiten Hard Commit je Entity mehr.
Die Sichtbarkeit folgt daher mit kurzer Verzögerung auf die Annahme einer Änderung.
Der Versionsvergleich nutzt weiterhin Solrs Real-Time-Zustand und schützt auch
zwischen den Commits vor verspäteten oder doppelten Aktualisierungen.
Die Wiederherstellung noch nicht hart committeter Updates erfolgt aus dem
[Solr-Transaktionslog](https://solr.apache.org/guide/solr/9_5/configuration-guide/commits-transaction-logs.html).
Bei bestehenden Cores reicht der Austausch des gemounteten Configsets allein nicht:
auch die beim Anlegen kopierte Core-Konfiguration muss kontrolliert aktualisiert
und Solr neu gestartet werden. Schema, Generation und Consumer-Offsets bleiben
bei dieser reinen Commit-Konfigurationsänderung erhalten.

## Release und olli-server

```powershell
.\scripts\build-release.ps1
```

Erstellt nach Tests/Build ein versioniertes Image, exportiert das Such- und Solr-Image, Configset, Installer und SHA-256-Manifest. Externe Konfiguration/Secrets werden nicht eingepackt. Das gesamte Releaseverzeichnis per vorhandenem SSH-Weg nach `olli-server` übertragen und dort `deploy/install.sh` ausführen. Installer prüft Prüfsummen, lädt ausschließlich die paketierten Images, startet den getrennten Compose-Stack und prüft HTTP-Readiness.

Der Installer ersetzt keine EntityRegistry-/olliSchema-Releases. Deren oben beschriebene kompatible Änderungen sind separat mit ihren bestehenden Werkzeugen auszurollen. Für Rollback den vorherigen Releaseordner mit passender externer Konfiguration verwenden; keine Volumes löschen. Ein neues Configset/Profil erfordert einen eigenen Core statt eines rückwärts inkompatiblen In-place-Wechsels.

## Offene Produktivthemen

olliAccess inklusive Fundstellenrechte und administrativer Ergebnispolicy; gespeicherte Fachversionen; UI für referenzierende Fachentitäten; Purge; Claim-Check für sehr große Entities; automatische Profilmigration; zusätzliche Medienformate/OCR; verteilte Extraktionswarteschlange; Last-/Ausfalltests. PDFBox 3.0.3 ist im Prototyp gepinnt; vor Produktivbetrieb sind Parser- und Solr-Versionen gegen die dann freigegebenen Plattformversionen zu aktualisieren und erneut zu testen.

Die API-Tokens sind eine explizite interne Übergangslösung. Sie ersetzen weder individuelle Benutzerrechte noch den künftigen ACL-Service. Solr und die gespeicherten Extraktions-/Zustandsdaten enthalten lesbare Inhalte und gehören ausschließlich in das interne Servicenetz bzw. geschützte Volumes.
