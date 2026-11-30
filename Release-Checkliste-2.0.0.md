# Loudnorm PRO 2.0.0 – Release-Checkliste
**Quellstand 24. November 2026**

Pro Plattform eine Kopie abhaken. Ein Häkchen bedeutet, dass das Ergebnis am gebauten Paket beobachtet wurde. Bei einem Fehler Dateityp, Spuren, Einstellungen, erwartetes und tatsächliches Ergebnis sowie die relevante Logzeile festhalten.

| Testgerät und Betriebssystem | Architektur / GPU | .NET SDK | FFmpeg / FFprobe | Datum |
|---|---|---|---|---|
| | | | | |

## 1 · Aus dem Archiv bis zum ersten Start

- [ ] Archiv in einen neuen Ordner entpacken. Im Ordner mit der Lösung `dotnet --version`, `ffmpeg -version` und `ffprobe -version` prüfen. Für den Build wird das .NET 10 SDK benötigt.
- [ ] `dotnet build LoudnormPro.sln -c Release` und danach `dotnet test tests/LoudnormPro.Core.Tests -c Release --no-build` ausführen. Testanzahl und Ergebnis festhalten.
- [ ] Das Paket für das Testgerät bauen und aus einem neuen Ordner bzw. vom üblichen Installationsort starten. Hauptfenster, Einstellungen und FFmpeg-Diagnose öffnen.

| Ziel | Build im entpackten Projektordner | Was am Paket zu prüfen ist |
|---|---|---|
| CachyOS / Linux x64 | `bash tools/build-linux.sh linux-x64` | Das erzeugte Archiv aus `publish/linux` separat entpacken. `./Loudnorm_PRO/LoudnormPRO` starten, einen Clip normalisieren und die Ausgabe abspielen. |
| macOS Apple Silicon | `bash tools/build-macos.sh osx-arm64` | DMG aus `publish/macos` öffnen, App nach Programme kopieren, per Finder starten. FFmpeg-Erkennung, macOS-Menü und VideoToolbox prüfen. Verhalten beim ersten Öffnen der ad-hoc signierten App notieren. |
| macOS Intel | `bash tools/build-macos.sh osx-x64` | Falls dieses Paket veröffentlicht wird, auf Intel-Hardware starten und eine Normalisierung durchführen. |
| Windows portabel | `tools\build-windows.cmd` | Gesamten Ausgabeordner samt DLLs und `portable.mode` kopieren. Start ohne Adminrechte, Einstellungen und Cache neben der EXE prüfen. |
| Windows Installer | `tools\build-installer.cmd` | Setup ausführen, installierte App als normaler Benutzer starten. Neuinstallation und Installation über eine ältere Version mit Testeinstellungen prüfen. |

## 2 · Einen aussagekräftigen Testsatz vorbereiten

- [ ] Kopien auswählen: einen kurzen H.264/AAC-Clip, einen längeren Clip mit Sprache und Musik und eine MKV mit mindestens zwei verschieden lauten Tonspuren (z. B. Englisch zuerst und Deutsch als zweite Spur). Falls verfügbar eine 5.1-Spur, Untertitel, Kapitel und einen Anhang einbeziehen.
- [ ] Eine WebM-Datei, ein Video ohne Ton und eine beschädigte Datei bereitlegen. Zwei unterschiedliche Clips in getrennten Ordnern gleich benennen. Einen Pfad mit Leerzeichen und Umlaut verwenden.
- [ ] Für Überschreibtests Dateigrösse, Änderungszeit und SHA-256 der Testkopie festhalten. Einen leeren Ausgabeordner verwenden. Bei wiederholten Encode-Tests Resume deaktivieren und einen neuen Zielordner wählen, damit tatsächlich kodiert wird.

## 3 · Ton und Bild am Ergebnis prüfen

- [ ] Standardlauf mit Video **Copy**, AAC und Streaming-Ziel durchführen. Ausgabe am Anfang, in der Mitte und am Ende abspielen. Dauer, Bild/Ton-Synchronität und Suchsprünge prüfen.
- [ ] Die **fertige Ausgabe** unabhängig messen. Für die erste Tonspur und das Streaming-Profil den Befehl unten verwenden. Im JSON **input_i** und **input_tp** der fertigen Datei mit −16 LUFS und −1,5 dBTP vergleichen. Abweichungen nach verlustbehaftetem Encoding notieren. Weitere normalisierte Spuren einzeln messen.
- [ ] Für Copy den Videostream vor und nach der Normalisierung vergleichen. Bei gleichem Container soll der kopierte Videostream übereinstimmen. Bei einem Containerwechsel lassen sich die dekodierten Bilddaten per `framemd5` vergleichen, auch wenn FFmpeg den Bitstream für den Zielcontainer umpackt.
- [ ] EBU-Profil (−23 LUFS), benutzerdefinierte Zielwerte, AAC und E-AC3 durchspielen. Kanalzahl, Sprache, Titel, Standard-/Forced-Markierungen und Spur-Reihenfolge mit FFprobe vergleichen.
- [ ] Spurauswahl einzeln testen: **Auto** mit und ohne bevorzugte Sprache, **alle Spuren**, **nur bevorzugte Sprache** mit und ohne Treffer sowie **bevorzugte Spur zuerst**. Prüfen, welche Spuren gemessen, normalisiert oder kopiert wurden.

```sh
ffprobe -v error -show_format -show_streams -show_chapters -of json "Ausgabe.mkv"
ffmpeg -hide_banner -i "Ausgabe.mkv" -map 0:a:0 -af loudnorm=I=-16:TP=-1.5:LRA=11:print_format=json -f null -
```

- [ ] Opus mit 44,1-kHz-Quelle in MKV testen und auf 48 kHz, Kanalzahl und gemessene Lautheit prüfen. WebM mit VP9/AV1 im Copy-Modus und Opus testen. Eine inkompatible kopierte Spur muss eine verständliche Meldung ergeben.
- [ ] PCM 24-bit in MOV und MKV testen, mit FFprobe auf pcm_s24le und Original-Abtastrate prüfen. Bei PCM soll das Bitratenfeld verschwinden. PCM mit explizitem MPEG-TS und Opus mit explizitem MOV dürfen nicht als gültige Kombination durchgehen.
- [ ] Unter Video & Encoder alle drei Dateinamen-Optionen testen. Im separaten Zielordner Originaltitel bzw. eigenen Tag prüfen. Bei «Ohne Tag» im Quellordner muss der Standardzusatz die Quelle schützen. Vorhandene Zieldateien, Wiederaufnahme, gespeichertes Profil und ungültige Zeichen im eigenen Tag prüfen.

## 4 · Video, Zielformat und Profile

- [ ] Bei **Copy** sind Preset, QP und Bitrate ausgeblendet. MKV, MP4, MOV und MPEG-TS mit einem kompatiblen Clip ausgeben. Tatsächlichen Container und Codecs prüfen. Bei **Auto** insbesondere WebM → MKV testen.
- [ ] CPU-Encoder x264 und x265 mit 6, 8 und benutzerdefinierten 8,5 Mbit/s testen. Auswahl speichern und neu öffnen. Mit einem längeren Clip prüfen, ob eine deutliche Änderung der Zielbitrate die Ausgabe beeinflusst.
- [ ] Jeden **auf dem Testgerät angebotenen** Hardware-Encoder für einen echten Encode verwenden. Für NVENC P7/P4/P1 sowie QP 14/21/27 und Bitratenmodus prüfen. Unter Linux VAAPI bzw. NVENC und unter macOS VideoToolbox gesondert protokollieren. Fehlende Hardware als «offen» kennzeichnen.
- [ ] In einer frischen Konfiguration P4, QP 21 und 8 Mbit/s kontrollieren. Danach eigene Werte setzen, Profil speichern, wechseln und erneut laden. Einstellungen, aktive Anzeige und tatsächlichen Export vergleichen.
- [ ] Eine MKV mit inkompatibler Zusatzspur nach MP4 oder TS ausgeben. Fehlermeldung bzw. tatsächlich erhaltene Spuren prüfen. Bei Fehlern müssen Quelle und bereits abgeschlossene Ausgaben intakt sein.

## 5 · Analyse-Cache, Resume und Dateisicherheit

| ✓ | Test | Erwartetes Ergebnis |
|---|---|---|
| ☐ | «Nur Analyse» für eine Tonspur einer frischen Quelle | Messwerte und Cache-Eintrag entstehen. Es wird kein Ausgabevideo erzeugt. |
| ☐ | App neu starten und dieselbe Quelle zuerst als MKV, dann als MP4 ausgeben | Das Log meldet die übernommenen Messungen. Für bekannte Spuren läuft nur der Ausgabedurchgang. Beide Dateien lassen sich abspielen. |
| ☐ | Eine zweite Spur zur Auswahl hinzufügen | Nur die zusätzlich gewählte Spur wird gemessen. Anschliessend lassen sich beide Messungen wiederverwenden. |
| ☐ | Lautheitsziel ändern, danach die Quelle durch eine andere Testkopie ersetzen | Für neues Ziel bzw. geänderte Quelle erfolgt eine neue Analyse. |
| ☐ | Zwei gleichnamige Videos mit unterschiedlicher Lautheit verarbeiten | Messwerte bleiben getrennt. Die TXT trägt den Videonamen, der Quellpfad steht darin. Zusätzliche Einträge unter Varianten prüfen. |
| ☐ | Eine einzelne Cache-TXT löschen und beide Videos erneut verarbeiten | Nur die gelöschte Messung muss neu erstellt werden. Die andere wird wiederverwendet. |
| ☐ | Mit einer Kopie alter Hash-Cache-Dateien, passender FFmpeg-Version und zugehörigem Verlauf starten | Zuordenbare Einträge erhalten lesbare Namen und liefern weiterhin Cache-Treffer. |
| ☐ | Einen Batch während der Analyse und nochmals beim Schreiben abbrechen, danach mit Resume fortsetzen | Fertige Dateien werden übersprungen, abgebrochene Jobs erneut verarbeitet. Keine halbfertige Datei gilt als Erfolg. |
| ☐ | Mit Resume nach erfolgreicher MKV-Ausgabe auf MP4 wechseln | Die vorhandene MKV verhindert den neuen MP4-Export nicht. |
| ☐ | Überschreiben mit gleichem Container, mit Containerwechsel und bei Abbruch testen | Nur der erfolgreiche Lauf im gleichen Container ersetzt die Quelle. Beim Containerwechsel entsteht eine separate Ausgabe. Zeitstempeloption und temporäre Dateien kontrollieren. |
| ☐ | Einen nicht beschreibbaren Zielordner, fehlenden FFmpeg-Pfad und eine defekte Quelle testen | Verständliche Meldung, kein Absturz, keine beschädigte Quelle. Fehlerpfad korrigieren und erneut starten. |

## 6 · Oberfläche und Alltag

- [ ] Dateien per Dialog und Drag-and-drop hinzufügen, Ordner mit Unterordnern einlesen, Duplikate hinzufügen, Mehrfachauswahl entfernen und Liste leeren. Quellen und Zielordner anhand der erzeugten Dateien vergleichen.
- [ ] Fenster auf halbe Bildschirmbreite bringen. Zielformat wechseln und «Originale überschreiben» umschalten. Die aktiven Einstellungen bleiben in drei Zeilen bedienbar. Audiospurtabelle, Protokoll und Start-/Abbruchleiste auf abgeschnittene Inhalte prüfen.
- [ ] Fenster verschieben, Grösse ändern und neu starten. Maximiert schliessen und wieder verkleinern. Falls möglich zweiten Monitor und unterschiedliche Skalierung testen. Das Fenster muss nach Abziehen des Monitors erreichbar bleiben.
- [ ] Deutsch, Englisch und Französisch sowie helles und dunkles Design testen. Längere Beschreibungen, Menüs und Tooltips prüfen. In der wählbaren Audiosprache fehlt Rätoromanisch.
- [ ] Mehrere Dateien mit automatischer und manueller Jobzahl verarbeiten. Fortschritt, aktive Jobs, Restzeit, Logkopie/-export, CSV und Abschlusszähler mit den tatsächlichen Ausgaben vergleichen.
- [ ] Bei laufender App eine zweite Instanz mit einer Videodatei starten. Aktivierung und Dateiübernahme kontrollieren. Benachrichtigung, manuelle Updatesuche und Wiederherstellung nach einem fehlgeschlagenen Lauf prüfen.

## Release-Entscheid

- [ ] Den **tatsächlichen Release-Kandidaten** auf jedem vorgesehenen System aus seinem Paket starten. Die Funktionsprüfung pro Betriebssystem und die tatsächlich getesteten GPU-Modelle vermerken.
- [ ] Version in App, Changelog, README, Setup und Paketnamen abgleichen. README auf aktuelle Container, Encoder, Cache-Verhalten und Testergebnis prüfen. Paketinhalte auf persönliche Einstellungen, Medien, Logs und Cache-Dateien kontrollieren.
- [ ] Datenverlust, Absturz beim Start, falsche Spurwahl und falsche Cache-Treffer vor Freigabe klären. Offene plattformspezifische Punkte dokumentieren.

| Plattform / Fall | Ergebnis oder Fehler | Erneut geprüft am |
|---|---|---|
| | | |

Freigabe durch ____________________   Datum ____________________
