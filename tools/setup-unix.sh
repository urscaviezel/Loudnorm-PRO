#!/bin/bash
# Buildumgebung für Linux und macOS; kompatibel mit macOS-Bash 3.2.
set -euo pipefail

check_only=false
release=false
find_sdk=false
for arg in "$@"; do
    case "$arg" in
        --check-only) check_only=true ;;
        --release) release=true ;;
        --find-dotnet) find_sdk=true ;;
        *) echo "Aufruf: bash tools/setup-unix.sh [--check-only] [--release (macOS)]" >&2; exit 2 ;;
    esac
done

platform=$(uname -s)
case "$platform" in
    Linux) ;;
    Darwin) export PATH="$PATH:/opt/homebrew/bin:/usr/local/bin" ;;
    *) echo "Dieses Skript benötigt Linux oder macOS." >&2; exit 2 ;;
esac

find_dotnet() {
    local exe sdks
    for exe in "$(command -v dotnet || true)" "${DOTNET_ROOT:-/usr/share/dotnet}/dotnet" \
        "$HOME/.dotnet/dotnet" /usr/share/dotnet/dotnet /usr/local/share/dotnet/dotnet \
        /opt/homebrew/opt/dotnet@10/bin/dotnet /usr/local/opt/dotnet@10/bin/dotnet; do
        [[ -x "$exe" && -f "$exe" ]] || continue
        if sdks=$("$exe" --list-sdks) && grep -Eq '^10\.[0-9]+\.[0-9]+[[:space:]]' <<< "$sdks"; then
            printf '%s\n' "$exe"
            return 0
        fi
    done
    return 1
}

if "$find_sdk"; then
    find_dotnet || { echo ".NET 10 SDK fehlt. Bitte bash tools/setup-unix.sh starten." >&2; exit 1; }
    exit 0
fi
if "$release" && [[ "$platform" != Darwin ]]; then
    echo "--release prüft die macOS-Signierung und benötigt einen Mac." >&2
    exit 2
fi

inspect() {
    missing=()
    local sdk tool
    if sdk=$(find_dotnet); then echo "[OK] .NET 10 SDK – $sdk"
    else echo "[Fehlt] .NET 10 SDK"; missing+=(sdk); fi
    if command -v ffmpeg >/dev/null && command -v ffprobe >/dev/null && ffmpeg -version >/dev/null && ffprobe -version >/dev/null; then
        echo "[OK] FFmpeg und ffprobe"
    else echo "[Fehlt] FFmpeg mit ffprobe"; missing+=(ffmpeg); fi
    if [[ "$platform" == Darwin ]]; then
        if apple_tools_ready; then echo "[OK] Apple-Entwicklertools"
        else echo "[Fehlt] Apple Command Line Tools"; missing+=(clt); fi
    else
        for tool in tar gzip; do
            if command -v "$tool" >/dev/null; then echo "[OK] $tool"
            else echo "[Fehlt] $tool"; missing+=("$tool"); fi
        done
    fi
}

install_linux() {
    local manager item sdk_package
    local packages=() elevate=()
    if command -v pacman >/dev/null; then manager=pacman; sdk_package=dotnet-sdk-10.0
    elif command -v apt-get >/dev/null; then manager=apt-get; sdk_package=dotnet-sdk-10.0
    elif command -v dnf >/dev/null; then manager=dnf; sdk_package=dotnet-sdk-10.0
    else echo "Bitte die oben aufgeführten Komponenten mit dem Paketmanager deiner Distribution installieren." >&2; return 1; fi
    if (( EUID != 0 )); then elevate=(sudo); fi
    for item in "${missing[@]}"; do
        case "$item" in
            sdk) packages+=("$sdk_package") ;;
            ffmpeg) if [[ "$manager" == dnf ]] && dnf -q list --available ffmpeg-free >/dev/null 2>&1; then packages+=(ffmpeg-free); else packages+=(ffmpeg); fi ;;
            *) packages+=("$item") ;;
        esac
    done
    case "$manager" in
        pacman) "${elevate[@]}" pacman -S --needed "${packages[@]}" ;;
        apt-get) "${elevate[@]}" apt-get update && "${elevate[@]}" apt-get install "${packages[@]}" ;;
        dnf) "${elevate[@]}" dnf install "${packages[@]}" ;;
    esac
}

apple_tools_ready() {
    xcode-select -p >/dev/null 2>&1 && xcrun --find clang >/dev/null 2>&1
}

install_mac() {
    local item installer
    if ! apple_tools_ready; then
        xcode-select --install
        echo "Bitte Apples Installation abschliessen und danach bash tools/setup-unix.sh erneut starten."
        return 1
    fi
    if ! command -v brew >/dev/null; then
        (
            installer=$(mktemp)
            trap 'rm -f -- "$installer"' EXIT
            curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh -o "$installer"
            /bin/bash "$installer"
        )
    fi
    for item in "${missing[@]}"; do
        case "$item" in
            sdk) brew install --cask dotnet-sdk@10 ;;
            ffmpeg) brew install ffmpeg ;;
        esac
    done
}

inspect
if [[ -n "${missing[0]:-}" ]]; then
    if "$check_only"; then exit 1; fi
    if [[ "$platform" == Darwin ]]; then install_mac; else install_linux; fi
    inspect
    if [[ -n "${missing[0]:-}" ]]; then exit 1; fi
fi

if "$release"; then
    identity=${SIGN_IDENTITY:-Developer ID Application: Urs Caviezel (28KW362VFW)}
    profile=${NOTARY_PROFILE:-loudnorm-notary}
    for tool in notarytool stapler; do
        xcrun --find "$tool" >/dev/null || { echo "$tool fehlt. Bitte Xcode installieren und als aktive Entwicklerumgebung auswählen." >&2; exit 1; }
    done
    security find-identity -v -p codesigning | grep -F "$identity" >/dev/null || {
        echo "Developer-ID-Zertifikat mit privatem Schlüssel im Schlüsselbund erforderlich: $identity" >&2; exit 1;
    }
    xcrun notarytool history --keychain-profile "$profile" >/dev/null || {
        echo "Apple-Zugang und Schlüsselbund-Profil '$profile' prüfen." >&2; exit 1;
    }
    echo "[OK] Signieridentität und Apple-Notarisierungszugang"
fi
echo "Buildumgebung bereit."
