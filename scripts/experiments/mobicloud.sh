#!/usr/bin/env bash
# ============================================================================
# mobicloud.sh : campagnes MobiCloud depuis un Mac ou Linux, sans PowerShell.
# ----------------------------------------------------------------------------
# Meme comportement que les scripts .ps1 du dossier (run-experiment, measure-idle,
# collect-events, force-availability, fault-injection). Seul prerequis : adb.
# Compatible avec le bash 3.2 livre avec macOS. Les resultats vont dans ./measurements
#
# USAGE
#   ./mobicloud.sh install FICHIER.apk            desinstalle puis installe sur tous les telephones
#   ./mobicloud.sh rotation off|on                fige / retablit la rotation du mandat (tous)
#   ./mobicloud.sh idle SERIE [MINUTES]           batterie au repos (defaut 2 min par fenetre)
#   ./mobicloud.sh run SERIE LABEL TAILLE_MO REPETITIONS [K] [upload-only] [charging]
#   ./mobicloud.sh stop SERIE                     arrete une campagne en cours
#   ./mobicloud.sh gossip SECONDES                trafic et convergence du gossip (tous)
#   ./mobicloud.sh force SERIE VALEUR|clear       disponibilite imposee (paliers de parite)
#   ./mobicloud.sh faults HORS_LIGNE_S EN_LIGNE_S CYCLES VICTIME1,VICTIME2,...  (coupe WiFi + donnees mobiles)
# ============================================================================
set -u

PKG="com.mobicloud"
R="$PKG/com.mobicloud.data.instrumentation.ExperimentCommandReceiver"
REMOTE_DIR="/sdcard/Android/data/$PKG/files/measurements"
OUT="measurements"

die() { echo "ERREUR : $*" >&2; exit 1; }
devices() { adb devices | awk 'NR>1 && $2=="device" {print $1}'; }
is_network() { case "$1" in *:*|*_adb-tls-connect*) return 0 ;; *) return 1 ;; esac; }

# Un telephone branche en USB ET connecte en sans fil apparait deux fois dans adb devices.
# On garde une seule entree par telephone (numero de serie materiel), l'USB en priorite :
# couper le WiFi d'une victime fait disparaitre ses entrees sans fil.
unique_devices() {
    local seen=" " s ser
    for s in $(devices); do
        is_network "$s" && continue
        ser=$(adb -s "$s" shell getprop ro.serialno 2>/dev/null | tr -d '\r ')
        seen="$seen${ser:-$s} "
        echo "$s"
    done
    for s in $(devices); do
        is_network "$s" || continue
        ser=$(adb -s "$s" shell getprop ro.serialno 2>/dev/null | tr -d '\r ')
        case "$seen" in *" ${ser:-$s} "*) continue ;; esac
        seen="$seen${ser:-$s} "
        echo "$s"
    done
}
now_ms() { echo $(( $(date +%s) * 1000 )); }
safe() { printf '%s' "$1" | tr -c 'A-Za-z0-9' '_'; }
bcast() { local s="$1"; shift; adb -s "$s" shell am broadcast -n "$R" "$@"; }
is_charging() { adb -s "$1" shell dumpsys battery | grep -Eq '(AC|USB|Wireless) powered: true'; }

# Affiche les lignes MobiCloud:EXP au fil de l'eau jusqu'au motif de fin (ou au delai).
wait_exp() {
    local s="$1" pat="$2" limit=$(( $(date +%s) + $3 )) shown=0 lines n
    while [ "$(date +%s)" -lt "$limit" ]; do
        sleep 3
        lines=$(adb -s "$s" logcat -d -v time | grep "MobiCloud:EXP")
        n=$(printf '%s\n' "$lines" | grep -c .)
        if [ "$n" -gt "$shown" ]; then
            printf '%s\n' "$lines" | grep . | tail -n +"$((shown + 1))"
            shown=$n
        fi
        printf '%s\n' "$lines" | grep -Eq "$pat" && return 0
    done
    return 1
}

offsets_csv() { # fichier serie...
    local f="$1"; shift
    echo "serial,offset_ms" > "$f"
    local s before dev after
    for s in "$@"; do
        before=$(now_ms)
        dev=$(adb -s "$s" shell date +%s | tr -d '\r ')
        after=$(now_ms)
        echo "$s,$(( dev * 1000 - (before + after) / 2 ))" >> "$f"
    done
}

cmd_install() {
    local apk="${1:-}" s
    [ -f "$apk" ] || die "fichier APK introuvable : $apk"
    for s in $(unique_devices); do
        echo "== $s"
        adb -s "$s" uninstall "$PKG" >/dev/null 2>&1
        adb -s "$s" install "$apk"
    done
}

cmd_rotation() {
    local flag s
    case "${1:-}" in off) flag=false ;; on) flag=true ;; *) die "rotation off|on" ;; esac
    for s in $(unique_devices); do
        bcast "$s" -a com.mobicloud.action.SET_ROTATION --ez enabled "$flag" >/dev/null
        echo "$s : rotation $1"
    done
}

cmd_idle() {
    local s="${1:-}" min="${2:-2}"
    [ -n "$s" ] || die "idle SERIE [MINUTES]"
    is_charging "$s" && die "$s est en charge : debrancher le cable et passer en adb sans fil."
    local label stop
    for pair in "idle_cluster:false" "idle_app_off:true"; do
        label="${pair%%:*}"; stop="${pair##*:}"
        adb -s "$s" logcat -c
        bcast "$s" -a com.mobicloud.action.MEASURE_IDLE --es label "$label" \
            --ei duration_s $((min * 60)) --ez stop_service "$stop" >/dev/null
        echo "[$(date +%H:%M:%S)] $s fenetre $label : $min min (service arrete : $stop)"
        wait_exp "$s" "IDLE $label (DONE|ERROR|STOPPED|BUSY)" $(( (min + 5) * 60 )) \
            || echo "Fenetre $label sans fin signalee"
    done
    mkdir -p "$OUT"
    local local_csv="$OUT/$(safe "$s")_measurements.csv"
    adb -s "$s" pull "$REMOTE_DIR/measurements.csv" "$local_csv" >/dev/null && echo "CSV : $local_csv"
}

uplink() { # serie label tag
    local s="$1" probe="$2-uplink-$3"
    adb -s "$s" logcat -c
    bcast "$s" -a com.mobicloud.action.MEASURE_UPLINK --es label "$probe" --ei size_kb 5120 --ei reps 3 \
        | grep -q "Broadcast completed" || { echo "Sonde de debit non delivree"; return; }
    echo "Debit montant brut ($3) : 3 x 5120 Ko"
    wait_exp "$s" "UPLINK $probe (DONE|ERROR|STOPPED|BUSY)" 600 || echo "Sonde de debit sans reponse apres 10 min"
}

cmd_run() {
    local s="${1:-}" label="${2:-}" size_mb="${3:-}" reps="${4:-}"
    [ -n "$reps" ] || die "run SERIE LABEL TAILLE_MO REPETITIONS [K] [upload-only] [charging]"
    shift 4
    local k=4 round_trip=true allow=false a
    for a in "$@"; do
        case "$a" in
            upload-only) round_trip=false ;;
            charging) allow=true ;;
            *[!0-9]*|"") die "option inconnue : $a" ;;
            *) k="$a" ;;
        esac
    done
    if [ "$allow" = false ] && is_charging "$s"; then
        die "$s est en charge : debrancher (adb sans fil) ou ajouter 'charging' pour ne mesurer que durees et debit."
    fi
    uplink "$s" "$label" avant
    local run_id; run_id=$(date +%Y%m%d-%H%M%S)
    adb -s "$s" logcat -c
    bcast "$s" -a com.mobicloud.action.RUN_EXPERIMENT --es run_id "$run_id" --es label "$label" \
        --ei size_kb $((size_mb * 1024)) --ei reps "$reps" --ez round_trip "$round_trip" \
        --ei k "$k" --ei cooldown_s 5 | grep -q "Broadcast completed" || die "commande non delivree a $s"
    echo "Campagne $label ($run_id) : $reps x $size_mb Mo, aller-retour=$round_trip, k=$k"
    wait_exp "$s" "EXPERIMENT (DONE|ERROR|STOPPED|BUSY)" 7200 \
        || echo "Delai depasse : la campagne continue peut-etre sur le telephone."
    uplink "$s" "$label" apres
    mkdir -p "$OUT"
    local local_csv="$OUT/$(safe "$s")_measurements.csv"
    adb -s "$s" pull "$REMOTE_DIR/measurements.csv" "$local_csv" >/dev/null && echo "CSV : $local_csv"
}

cmd_stop() {
    [ -n "${1:-}" ] || die "stop SERIE"
    bcast "$1" -a com.mobicloud.action.STOP_EXPERIMENT >/dev/null && echo "Arret demande."
}

cmd_gossip() {
    local dur="${1:-}"
    [ -n "$dur" ] || die "gossip SECONDES"
    local devs; devs=$(unique_devices)
    [ "$(printf '%s\n' "$devs" | grep -c .)" -ge 2 ] || die "il faut au moins 2 telephones connectes."
    local dir="$OUT/gossip/$(date +%Y%m%d-%H%M%S)"
    mkdir -p "$dir"
    # shellcheck disable=SC2086
    offsets_csv "$dir/offsets.csv" $devs
    local start; start=$(now_ms)
    echo "Fenetre de mesure : $dur s. Lancer les envois maintenant (commande run dans un autre terminal)."
    sleep "$dur"
    sleep 65   # la derniere fenetre GOSSIP_TRAFFIC est ecrite au tour suivant
    printf 'start_ms,end_ms\n%s,%s\n' "$start" "$(now_ms)" > "$dir/window.csv"
    local s
    for s in $devs; do
        adb -s "$s" pull "$REMOTE_DIR/events.csv" "$dir/events_$(safe "$s").csv" >/dev/null 2>&1 \
            || echo "Pas de journal sur $s"
        adb -s "$s" pull "$REMOTE_DIR/events.1.csv" "$dir/events_$(safe "$s")__1.csv" >/dev/null 2>&1
    done
    echo "Resultats : $dir"
}

cmd_force() {
    local s="${1:-}" v="${2:-}"
    [ -n "$v" ] || die "force SERIE VALEUR|clear"
    if [ "$v" = clear ]; then
        bcast "$s" -a com.mobicloud.action.CLEAR_AVAILABILITY >/dev/null
    else
        bcast "$s" -a com.mobicloud.action.FORCE_AVAILABILITY --es default "$v" >/dev/null
    fi
    sleep 1
    adb -s "$s" logcat -d | grep "MobiCloud:EXP.*AVAILABILITY" | tail -1
}

set_network() { # serie enable|disable
    local state=enabled; [ "$2" = disable ] && state=disabled
    adb -s "$1" shell cmd wifi set-wifi-enabled "$state" >/dev/null 2>&1 || adb -s "$1" shell svc wifi "$2" >/dev/null
}

# Une victime doit perdre TOUT acces reseau : avec le WiFi seul coupe, un telephone qui a des
# donnees mobiles bascule en 4G et reste joignable par le relais (campagne du 18/12).
# On coupe donc WiFi + donnees mobiles, puis on remet les donnees dans leur etat d'origine.
DATA_STATES=""
cut_victim() { # serie
    local st; st=$(adb -s "$1" shell settings get global mobile_data 2>/dev/null | tr -d '\r ')
    case "$DATA_STATES" in *" $1="*) ;; *) DATA_STATES="$DATA_STATES $1=${st:-0}" ;; esac
    set_network "$1" disable
    adb -s "$1" shell svc data disable >/dev/null 2>&1
}
restore_victim() { # serie
    set_network "$1" enable
    case "$DATA_STATES" in *" $1=1"*) adb -s "$1" shell svc data enable >/dev/null 2>&1 ;; esac
}
still_online() { # serie -> 0 si la victime joint encore Internet
    adb -s "$1" shell ping -c 1 -W 3 1.1.1.1 >/dev/null 2>&1
}

FAULT_DIR=""; FAULT_VICTIMS=(); FAULT_ALL=(); INJECTIONS=""; SUPER_PEERS=""; NET_CHECKS=""; FAULT_CLEANED=false
fault_cleanup() {
    [ "$FAULT_CLEANED" = true ] && return
    FAULT_CLEANED=true
    local v s
    for v in "${FAULT_VICTIMS[@]}"; do restore_victim "$v"; done
    printf 'cycle,serial,action,host_epoch_ms\n%s' "$INJECTIONS" > "$FAULT_DIR/injections.csv"
    printf 'cycle,serial,online_after_cut\n%s' "$NET_CHECKS" > "$FAULT_DIR/net_checks.csv"
    printf 'cycle,host_epoch_ms,super_peers\n%s' "$SUPER_PEERS" > "$FAULT_DIR/super_peers.csv"
    for s in "${FAULT_ALL[@]}"; do bcast "$s" -a com.mobicloud.action.SET_ROTATION --ez enabled true >/dev/null; done
    echo "Reseau des victimes et rotation du mandat retablis"
}

cmd_faults() {
    local off="${1:-}" on="${2:-}" cycles="${3:-}" victims="${4:-}"
    [ -n "$victims" ] || die "faults HORS_LIGNE_S EN_LIGNE_S CYCLES VICTIME1,VICTIME2,..."
    local devs v s c
    devs=$(unique_devices)
    IFS=',' read -r -a FAULT_VICTIMS <<< "$victims"
    for v in "${FAULT_VICTIMS[@]}"; do
        is_network "$v" && die "victime $v connectee en sans fil : la brancher en USB et donner son numero de serie."
        printf '%s\n' "$devs" | grep -qx "$v" || die "victime $v non connectee en USB (adb devices)."
    done
    FAULT_ALL=()
    for s in $devs; do FAULT_ALL+=("$s"); done
    echo "Victimes : ${FAULT_VICTIMS[*]}"
    echo "Scenario : $cycles cycles, $off s hors ligne / $on s en ligne (~ $(( cycles * (off + on) / 60 )) min)"
    FAULT_DIR="$OUT/faults/$(date +%Y%m%d-%H%M%S)"
    mkdir -p "$FAULT_DIR"
    offsets_csv "$FAULT_DIR/offsets.csv" "${FAULT_ALL[@]}"
    for s in "${FAULT_ALL[@]}"; do bcast "$s" -a com.mobicloud.action.SET_ROTATION --ez enabled false >/dev/null; done
    echo "Rotation du mandat figee pendant le scenario"
    trap fault_cleanup EXIT
    trap 'exit 130' INT TERM
    for c in $(seq 1 "$cycles"); do
        for s in "${FAULT_ALL[@]}"; do bcast "$s" -a com.mobicloud.action.STATUS >/dev/null; done
        sleep 2
        local sp="" role
        for s in "${FAULT_ALL[@]}"; do
            role=$(adb -s "$s" logcat -d | grep "MobiCloud:EXP.*STATUS role=" | tail -1 | sed -E 's/.*role=([^ ]+).*/\1/')
            [ "$role" = SUPER_PEER ] && sp="$sp $s"
        done
        SUPER_PEERS="$SUPER_PEERS$c,$(now_ms),${sp# }"$'\n'
        echo "[cycle $c] super-peer :${sp:- aucun detecte}"
        for v in "${FAULT_VICTIMS[@]}"; do
            case " $sp " in *" $v "*) die "la victime $v est super-peer : scenario arrete (choisir d'autres victimes)." ;; esac
        done
        for v in "${FAULT_VICTIMS[@]}"; do cut_victim "$v"; INJECTIONS="$INJECTIONS$c,$v,cut,$(now_ms)"$'\n'; done
        echo "[cycle $c] coupure WiFi + donnees mobiles ($(date +%H:%M:%S))"
        sleep 8
        for v in "${FAULT_VICTIMS[@]}"; do
            if still_online "$v"; then
                NET_CHECKS="$NET_CHECKS$c,$v,1"$'\n'
                echo "  ATTENTION : $v joint encore Internet apres la coupure : mettez-le en mode avion a la main."
            else
                NET_CHECKS="$NET_CHECKS$c,$v,0"$'\n'
            fi
        done
        sleep $(( off > 8 ? off - 8 : 0 ))
        for v in "${FAULT_VICTIMS[@]}"; do restore_victim "$v"; INJECTIONS="$INJECTIONS$c,$v,restore,$(now_ms)"$'\n'; done
        echo "[cycle $c] retablissement ($(date +%H:%M:%S))"
        sleep "$on"
    done
    fault_cleanup
    for s in "${FAULT_ALL[@]}"; do
        adb -s "$s" pull "$REMOTE_DIR/events.csv" "$FAULT_DIR/events_$(safe "$s").csv" >/dev/null 2>&1 \
            || echo "Pas de journal sur $s"
        adb -s "$s" pull "$REMOTE_DIR/events.1.csv" "$FAULT_DIR/events_$(safe "$s")__1.csv" >/dev/null 2>&1
    done
    echo "Resultats : $FAULT_DIR"
}

command -v adb >/dev/null 2>&1 || die "adb introuvable dans le PATH."
cmd="${1:-}"; [ $# -gt 0 ] && shift
case "$cmd" in
    install) cmd_install "$@" ;;
    rotation) cmd_rotation "$@" ;;
    idle) cmd_idle "$@" ;;
    run) cmd_run "$@" ;;
    stop) cmd_stop "$@" ;;
    gossip) cmd_gossip "$@" ;;
    force) cmd_force "$@" ;;
    faults) cmd_faults "$@" ;;
    *) sed -n '2,20p' "$0"; exit 1 ;;
esac
