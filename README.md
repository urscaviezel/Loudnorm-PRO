# Loudnorm PRO 2.1 (Avalonia)

[English](#english) · [Deutsch](#deutsch)

## English

Batch loudness normalization for videos using **EBU R128** (two-pass `loudnorm`), FFmpeg and hardware encoding.
Runs natively on **Windows, macOS (Apple Silicon/Intel) and Linux**.

[Download version 2.1.1 for Windows](https://github.com/urscaviezel/Loudnorm-PRO/releases/tag/v2.1.1) · [Report a bug](https://github.com/urscaviezel/Loudnorm-PRO/issues)

Version 2.1.0 adds video scaling, 3D tagging, WebM with VP9 or AV1, and controls for subtitles and cover art. Hardware encoder availability depends on the platform, GPU and FFmpeg build.

![Loudnorm PRO main window during parallel analysis](Screenshot_v2.0.0.png)

### Updates

Version 2.1.1 restores direct updates for installed Windows builds. When a newer release includes the official installer and its SHA-256 digest, the update notification offers **Download and install**. The app downloads the installer with progress and cancellation, verifies its size and checksum, and closes only after setup starts. Setup opens with the current installation folder selected; settings are retained. Windows permission prompts and the setup wizard remain interactive.

Processing must finish before updating. If download, verification or launch fails, the app stays open. Portable builds use the release download page. Existing 2.0.0 and 2.1.0 installations need one manual update to gain this feature.

This release provides Windows packages and source code. The current macOS and Linux packages remain available in [version 2.1.0](https://github.com/urscaviezel/Loudnorm-PRO/releases/tag/v2.1.0); updates on those platforms still use the release page.

### Windows upgrade from v1.0.4 to v2

The update checker in v1.0.4 detects v2 and downloads the installer. By default, setup installs v2 in its own `Loudnorm PRO 2` folder. Both versions can remain installed side by side. Even if you select the previous installation folder, v1 remains installed. If you only want v2, you can manually uninstall v1 through Windows Installed apps.

Loudnorm PRO 2 starts with normal user privileges after installation.

### Project structure

```text
LoudnormPro.sln
├─ src/LoudnormPro.Core/        UI-independent logic (testable)
│   ├─ Platform/                 Data folders, process launch, ffmpeg/ffprobe discovery
│   ├─ Media/                    ffprobe, filename rules, loudnorm measurements
│   ├─ Processing/               Track selection, video encoders, pipeline, batch, resume, safe replacement
│   ├─ Settings/                 Settings (compatible with v1) and profiles
│   ├─ Localization/             Language files (JSON)
│   └─ Services/                 Update checks, power options, FFmpeg diagnostics
├─ src/LoudnormPro.App/          Avalonia UI (MVVM, CommunityToolkit.Mvvm)
│   ├─ Languages/                de.json, en.json, fr.json
│   ├─ Themes/                   Styles (colors in App.axaml, based on pfdhub.com)
│   ├─ ViewModels/  Views/  Services/
├─ tests/LoudnormPro.Core.Tests/ xUnit tests
└─ tools/                        Build scripts
```

### Build and run

Usage is described in the [guide](docs/Bedienungsanleitung.txt). The integrated guide is available from the app's **Help** menu.

Requirements: **.NET 10 SDK** and **FFmpeg** (ffmpeg + ffprobe).

```bash
dotnet build LoudnormPro.sln
dotnet test tests/LoudnormPro.Core.Tests
dotnet run --project src/LoudnormPro.App
```

Debug builds run in **portable mode** (`portable.mode` in the build folder): settings, logs and the resume file stay in that folder and do not affect an installed v1.

#### Create packages

On a new Windows computer, double-click `tools\setup-windows.cmd` first. It checks for the .NET 10 SDK and Inno Setup 6 compiler and installs missing components through WinGet. Use `tools\setup-windows.cmd -CheckOnly` to check without installing anything. Then run `tools\build-installer.cmd` to build the installer.

On CachyOS/Arch, Linux with APT or DNF, and macOS, run `bash tools/setup-unix.sh` from the project folder. The helper checks for the .NET 10 SDK, FFmpeg, ffprobe and platform-specific tools. Missing Linux packages are installed from the configured package repositories. On macOS, the helper opens Apple's Command Line Tools installer when needed; run the helper again afterwards. The SDK and FFmpeg are installed through Homebrew if needed.

`bash tools/setup-unix.sh --check-only` lists missing components. For a signed macOS DMG, `bash tools/setup-unix.sh --check-only --release` also checks the signing identity and Apple notarization access. The certificate with its private key and the credentials profile must be configured in Keychain.

| System | Command | Output |
|---|---|---|
| Windows | `tools\build-windows.cmd` | `publish\windows\LoudnormPRO.exe` (portable; copy the entire folder, including DLLs and `portable.mode`) |
| macOS (on a Mac) | `./tools/build-macos.sh` | `publish/macos/Loudnorm PRO.app` + `.dmg` (Apple Silicon; use `osx-x64` for Intel) |
| Linux | `./tools/build-linux.sh` | `publish/linux/LoudnormPRO-<version>-linux-x64.tar.gz` |

On macOS, FFmpeg installed through Homebrew (`brew install ffmpeg`) is automatically detected in `/opt/homebrew/bin`.

The DMG's Finder layout requires `brew install create-dmg` and an active Finder session. For a portable, ad hoc signed test build, run `bash tools/build-macos.sh --local-test`. The DMG and writable test app are placed in `publish/macos/local-test/osx-arm64/`. Start the app from the build folder for testing so settings and logs can be saved. The test build skips notarization.

The release script signs the app and DMG with Developer ID and submits the DMG for notarization. After acceptance, it staples the ticket and checks the result with Gatekeeper. Configure the certificate and notarization credentials in Keychain on the Mac. Use `SIGN_IDENTITY` and `NOTARY_PROFILE` to override the defaults.

### Data folders

| System | Path |
|---|---|
| Windows | `%LOCALAPPDATA%\Loudnorm PRO\` |
| macOS | `~/Library/Application Support/Loudnorm PRO/` |
| Linux | `~/.local/share/Loudnorm PRO/` |
| Portable | Executable folder (place a `portable.mode` file beside it) |

The `loudnorm_settings.json` file from v1 is imported; v2 continues writing the v1 fields.

### Add languages

Languages are plain JSON files; no application code changes are required.

1. In *Settings → Language → Create template for a new language…*, enter a code such as `it`. This creates `<data folder>/languages/it.json` containing all English strings.
2. Translate the strings, set `meta.name` (for example, `"Italiano"`), and save.
3. Select *Settings → Language → Reload language files*. The language appears in the menu immediately.

Format:

```json
{
  "meta":    { "code": "it", "name": "Italiano", "englishName": "Italian", "author": "…", "version": "2.0.0" },
  "strings": { "menu.file": "File", "files.added": "{count} file aggiunti." }
}
```

- Keep placeholders in `{curly braces}` unchanged.
- Missing translations automatically fall back to English.
- A file with the same language code in the user folder (for example, `de.json`) **overrides individual strings** in the bundled language. Only the changed keys are needed.
- Bundled languages are in `Languages/` beside the executable.

### Loudness profiles

| Profile | I (LUFS) | TP (dBTP) | LRA |
|---|---|---|---|
| Streaming / Web (default, same as v1) | −16 | −1.5 | 11 |
| EBU R128 Broadcast | −23 | −1.0 | 7 |
| YouTube / Spotify | −14 | −1.0 | 11 |
| Custom | configurable | configurable | configurable |

Save complete custom profiles (including audio, video and jobs) under *Settings → Profiles*.

### Output names and audio codecs

Under **Settings → Video & Encoder → Filename suffix**, choose the existing default, the original title without a tag, or a custom suffix. The custom tag is placed immediately before the extension: with `_TV`, `Film.mkv` becomes `Film_TV.mp4` when exporting to MP4. “No tag” uses the default suffix when exporting into the source folder. “Overwrite original files” remains a separate, explicit option.

Under **Audio**, choose AAC, E-AC3, Opus or PCM 24-bit. Opus uses 48 kHz and a selectable bitrate; PCM uses the original sample rate and uncompressed 24-bit audio. Suitable examples:

| Audio | Video output |
|---|---|
| Opus | MKV, MP4, MPEG-TS or WebM. For WebM: Video Copy with VP8, VP9 or AV1; all copied audio and subtitle tracks must also be WebM-compatible. |
| PCM 24-bit | MKV, MOV or MP4 with a compatible FFmpeg build. Auto can retain AVI for AVI sources. |

FFmpeg requires the `libopus` encoder for Opus. The analysis cache is independent of the output name, container and audio codec.

### Keyboard shortcuts

| Action | Windows / Linux | macOS |
|---|---|---|
| Add files | Ctrl+O | ⌘O |
| Add folder | Ctrl+Shift+O | ⇧⌘O |
| Open output folder | Ctrl+E | ⌘E |
| Settings | Ctrl+, | ⌘, |
| Start | F5 | F5 |
| Cancel | Esc | Esc |
| Remove selected items | Delete (in the list) | ⌫ |

### License

GNU GPL v3 · FFmpeg (ffmpeg.org) · Avalonia UI

---

## Deutsch

Batch-Lautheitsnormalisierung für Videos nach **EBU R128** (2-Pass `loudnorm`) mit FFmpeg und Hardware-Encoding.
Läuft nativ auf **Windows, macOS (Apple Silicon/Intel) und Linux**.

[Version 2.1.1 für Windows herunterladen](https://github.com/urscaviezel/Loudnorm-PRO/releases/tag/v2.1.1) · [Fehler melden](https://github.com/urscaviezel/Loudnorm-PRO/issues)

Version 2.1.0 ergänzt Videoskalierung, 3D-Kennzeichnung, WebM mit VP9 oder AV1 und Schalter für Untertitel und Coverbilder. Die Hardware-Encoder hängen von Plattform, Grafikkarte und FFmpeg ab.

![Hauptfenster von Loudnorm PRO bei paralleler Analyse](Screenshot_v2.0.0.png)

### Updates

Version 2.1.1 stellt direkte Updates für installierte Windows-Versionen wieder her. Wenn ein neueres Release den offiziellen Installer samt SHA-256-Prüfsumme enthält, bietet der Update-Hinweis **Herunterladen und installieren** an. Die App lädt den Installer mit Fortschrittsanzeige und Abbruchmöglichkeit herunter, prüft Dateigrösse und Prüfsumme und schliesst sich erst nach dem Start des Setups. Das Setup öffnet sich mit dem bisherigen Installationsordner als Vorgabe; Einstellungen bleiben erhalten. Windows-Berechtigungsabfragen und der Setup-Assistent bleiben interaktiv.

Eine laufende Verarbeitung muss vor dem Update abgeschlossen werden. Bei Download-, Prüf- oder Startfehlern bleibt die App geöffnet. Portable Ausgaben verwenden die Release-Downloadseite. Bestehende Installationen von 2.0.0 und 2.1.0 benötigen einmalig ein manuelles Update, um diese Funktion zu erhalten.

Dieses Release enthält Windows-Pakete und Quellcode. Die aktuellen macOS- und Linux-Pakete bleiben bei [Version 2.1.0](https://github.com/urscaviezel/Loudnorm-PRO/releases/tag/v2.1.0) verfügbar; Updates auf diesen Plattformen verwenden weiterhin die Release-Seite.

### Windows-Update von v1.0.4 auf v2

Die Updatesuche in v1.0.4 erkennt v2 und lädt den Installer herunter. Das Setup installiert v2 standardmässig im eigenen Ordner `Loudnorm PRO 2`. Beide Versionen können parallel installiert bleiben. Auch bei Auswahl des bisherigen Installationsordners bleibt v1 installiert. Wer nur v2 verwenden möchte, kann v1 über die installierten Apps in Windows manuell deinstallieren.

Loudnorm PRO 2 startet nach der Installation mit normalen Benutzerrechten.

---

### Projektstruktur

```
LoudnormPro.sln
├─ src/LoudnormPro.Core/        Logik ohne UI (testbar)
│   ├─ Platform/                 Datenordner, Prozessstart, ffmpeg/ffprobe-Suche
│   ├─ Media/                    ffprobe, Dateinamen-Regeln, loudnorm-Messwerte
│   ├─ Processing/               Spurauswahl, Video-Encoder, Pipeline, Batch, Resume, sicheres Ersetzen
│   ├─ Settings/                 Einstellungen (kompatibel zu v1) + Profile
│   ├─ Localization/             Sprachdateien (JSON)
│   └─ Services/                 Update-Prüfung, Energieoptionen, FFmpeg-Diagnose
├─ src/LoudnormPro.App/          Avalonia-Oberfläche (MVVM, CommunityToolkit.Mvvm)
│   ├─ Languages/                de.json, en.json, fr.json
│   ├─ Themes/                   Styles (Farben in App.axaml, nach pfdhub.com)
│   ├─ ViewModels/  Views/  Services/
├─ tests/LoudnormPro.Core.Tests/ xUnit-Tests
└─ tools/                        Build-Skripte
```

### Bauen & Starten

Die Bedienung ist in der [Anleitung](docs/Bedienungsanleitung.txt) beschrieben. In der App findest du die integrierte Anleitung unter **Help → Anleitung**.

Voraussetzung: **.NET 10 SDK** und **FFmpeg** (ffmpeg + ffprobe).

```bash
dotnet build LoudnormPro.sln
dotnet test tests/LoudnormPro.Core.Tests
dotnet run --project src/LoudnormPro.App
```

Debug-Builds laufen **portabel** (`portable.mode` im Build-Ordner): Einstellungen, Logs und Resume-Datei bleiben im Build-Ordner und berühren die installierte v1 nicht.

#### Pakete erstellen

Auf einem neuen Windows-Rechner zuerst `tools\setup-windows.cmd` doppelklicken. Das Tool prüft das .NET 10 SDK und den Inno-Setup-6-Compiler und installiert fehlende Komponenten über WinGet. Mit `tools\setup-windows.cmd -CheckOnly` lässt sich die Umgebung nur prüfen. Anschliessend startet `tools\build-installer.cmd` den Installer-Build.

Auf CachyOS/Arch, Linux mit APT oder DNF und macOS im Projektordner `bash tools/setup-unix.sh` starten. Der Helfer prüft das .NET 10 SDK, FFmpeg und ffprobe sowie die Werkzeuge für das jeweilige System. Fehlende Linux-Pakete werden aus den eingerichteten Paketquellen installiert. Auf dem Mac öffnet der Helfer bei Bedarf Apples Installation der Command Line Tools. Danach den Helfer erneut starten. SDK und FFmpeg werden bei Bedarf über Homebrew installiert.

`bash tools/setup-unix.sh --check-only` zeigt fehlende Komponenten an. Für das signierte Mac-DMG prüft `bash tools/setup-unix.sh --check-only --release` zusätzlich die Signieridentität und den Notarisierungszugang bei Apple. Das Zertifikat mit privatem Schlüssel und das Zugangsdatenprofil müssen im Schlüsselbund eingerichtet sein.

| System | Befehl | Ergebnis |
|---|---|---|
| Windows | `tools\build-windows.cmd` | `publish\windows\LoudnormPRO.exe` (portabel, den ganzen Ordner samt DLLs und `portable.mode` kopieren) |
| macOS (auf dem Mac) | `./tools/build-macos.sh` | `publish/macos/Loudnorm PRO.app` + `.dmg` (Apple Silicon; `osx-x64` für Intel) |
| Linux | `./tools/build-linux.sh` | `publish/linux/LoudnormPRO-<version>-linux-x64.tar.gz` |

macOS: ffmpeg per Homebrew (`brew install ffmpeg`) wird automatisch unter `/opt/homebrew/bin` gefunden.
Das Finder-Layout des DMGs benötigt `brew install create-dmg` und eine aktive Finder-Sitzung. Für einen portablen, ad hoc signierten Testbuild genügt `bash tools/build-macos.sh --local-test`. DMG und beschreibbare Test-App liegen unter `publish/macos/local-test/osx-arm64/`. Zum Testen die App aus dem Buildordner starten, damit Einstellungen und Logs gespeichert werden können. Der Testbuild überspringt die Notarisierung.
Das Release-Skript signiert App und DMG mit Developer ID und reicht das DMG zur Notarisierung ein. Nach Annahme heftet es das Ticket an und prüft es mit Gatekeeper. Zertifikat und Notarisierungszugang werden auf dem Mac im Schlüsselbund eingerichtet. Über `SIGN_IDENTITY` und `NOTARY_PROFILE` lassen sich die Vorgaben überschreiben.

### Datenordner

| System | Pfad |
|---|---|
| Windows | `%LOCALAPPDATA%\Loudnorm PRO\` |
| macOS | `~/Library/Application Support/Loudnorm PRO/` |
| Linux | `~/.local/share/Loudnorm PRO/` |
| Portabel | Ordner der EXE (Datei `portable.mode` daneben legen) |

`loudnorm_settings.json` aus v1 wird übernommen; v2 schreibt die v1-Felder weiterhin mit.

### Sprachen hinzufügen

Sprachen sind reine JSON-Dateien, es ist keine Programmänderung nötig.

1. *Einstellungen → Sprache → Vorlage für neue Sprache erstellen…* und einen Code eingeben, z. B. `it`.
   Es entsteht `<Datenordner>/languages/it.json` mit allen englischen Texten.
2. Texte übersetzen, `meta.name` setzen (z. B. `"Italiano"`), speichern.
3. *Einstellungen → Sprache → Sprachdateien neu laden*: Die Sprache erscheint sofort im Menü.

Format:

```json
{
  "meta":    { "code": "it", "name": "Italiano", "englishName": "Italian", "author": "…", "version": "2.0.0" },
  "strings": { "menu.file": "File", "files.added": "{count} file aggiunti." }
}
```

- Platzhalter in `{geschweiften Klammern}` unverändert lassen.
- Fehlende Texte werden automatisch auf Englisch angezeigt.
- Eine Datei im Benutzerordner mit gleichem Code (z. B. `de.json`) **überschreibt einzelne Texte** der mitgelieferten Sprache. Es genügen die geänderten Schlüssel.
- Mitgelieferte Sprachen liegen in `Languages/` neben der EXE.

### Lautheitsprofile

| Profil | I (LUFS) | TP (dBTP) | LRA |
|---|---|---|---|
| Streaming / Web (Standard, wie v1) | −16 | −1.5 | 11 |
| EBU R128 Broadcast | −23 | −1.0 | 7 |
| YouTube / Spotify | −14 | −1.0 | 11 |
| Benutzerdefiniert | frei | frei | frei |

Eigene Gesamt-Profile (inkl. Audio, Video, Jobs) lassen sich unter *Einstellungen → Profile* speichern.

### Ausgabename und Audiocodec

Unter **Einstellungen → Video & Encoder → Dateinamen-Zusatz** stehen der bisherige Standard, der Originaltitel ohne Tag und ein eigener Zusatz zur Wahl. Der eigene Tag steht direkt vor der Dateiendung: Mit `_TV` wird aus `Film.mkv` bei MP4-Ausgabe `Film_TV.mp4`. «Ohne Tag» verwendet im Quellordner den Standardzusatz. «Originaldateien überschreiben» bleibt eine separate, explizite Option.

Unter **Audio** stehen AAC, E-AC3, Opus und PCM 24-bit zur Wahl. Opus verwendet 48 kHz und eine wählbare Bitrate, PCM die ursprüngliche Abtastrate und 24 Bit ohne Kompression. Passende Beispiele:

| Ton | Videoausgabe |
|---|---|
| Opus | MKV, MP4, MPEG-TS oder WebM. Bei WebM: Video Copy mit VP8, VP9 oder AV1; auch alle kopierten Ton- und Untertitelspuren müssen WebM-kompatibel sein. |
| PCM 24-bit | MKV, MOV oder mit einem kompatiblen FFmpeg auch MP4. Auto kann bei AVI-Quellen AVI beibehalten. |

FFmpeg benötigt für Opus den Encoder `libopus`. Der Analyse-Cache ist unabhängig von Ausgabename, Container und Audiocodec.

### Tastenkürzel

| Aktion | Windows / Linux | macOS |
|---|---|---|
| Dateien hinzufügen | Ctrl+O | ⌘O |
| Ordner hinzufügen | Ctrl+Shift+O | ⇧⌘O |
| Ausgabeordner öffnen | Ctrl+E | ⌘E |
| Einstellungen | Ctrl+, | ⌘, |
| Start | F5 | F5 |
| Abbrechen | Esc | Esc |
| Auswahl entfernen | Entf (in der Liste) | ⌫ |

### Lizenz

GNU GPL v3 · FFmpeg (ffmpeg.org) · Avalonia UI
