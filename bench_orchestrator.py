#!/usr/bin/env python3
"""
bench_orchestrator.py – Multi-Plattform Benchmark-Orchestrator.

Misst sysbench, STREAM, fio, iperf3 unter vier CPU-Laststufen (0/25/50/100 %).
stress-ng erzeugt die Störlast im Hintergrund in der gemessenen Umgebung;
es ist KEIN Messwerkzeug und erzeugt keine CSV-Zeilen.
Wiederholt ≥5 Durchläufe pro Umgebung/Laststufe mit Abkühlung.
Exportiert ausschließlich Rohdaten als CSV, keine Aggregation.

Verwendung:
    python3 bench_orchestrator.py [--runs 5] [--cooldown 120] [--output results.csv]
    python3 bench_orchestrator.py --only "incus/test1"   # einzelne Umgebung, alle Laststufen
"""

import argparse
import csv
import datetime
import json
import math
import os
import re
import shlex
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  KONFIGURATION – alle veränderlichen Werte hier bündeln                    ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

# ── Umgebungsliste ────────────────────────────────────────────────────────────
# Jeder Eintrag wird vollständig gemessen.
# "platform" steuert die Abstraktionsschicht: "incus" | "lxd" | "proxmox"
# "instance" ist der Container-/VM-Name auf der jeweiligen Plattform.
ENVIRONMENTS: list[dict] = [
    {
        "name":     "lxd/bench-ct",
        "platform": "lxd",
        "instance": "bench-ct",
    },
    {
        "name":     "lxd/bench-vm",
        "platform": "lxd",
        "instance": "bench-vm",
    },
    {
        "name":     "incus/bench-ct",
        "platform": "incus",
        "instance": "bench-ct",
    },
    {
        "name":     "incus/bench-vm",
        "platform": "incus",
        "instance": "bench-vm",
    },
    {
        "name":     "proxmox/ct200",
        "platform": "proxmox",
        "instance": "200",
    },
    {
        "name":     "proxmox/vm100",
        "platform": "proxmox",
        "instance": "100",
        "ssh_host": "10.0.0.50",
        "ssh_user": "root",
    },
    {
        "name":     "baremetal",     # direkte Host-Ausführung, kein Container
        "platform": "native",
        "instance": "",
    },
]

# ── Ausgabe ───────────────────────────────────────────────────────────────────
# Ergebnisse landen in RESULTS_DIR; der Dateiname enthält automatisch einen
# Start-Zeitstempel, damit kein Lauf einen früheren überschreibt.
# Format ohne Kampagne : benchmark_YYYY-MM-DD_HHMMSS.csv
# Format mit Kampagne  : {KAMPAGNE}_YYYY-MM-DD_HHMMSS.csv
# --output am CLI übersteuert alles, wenn explizit angegeben.
KAMPAGNE    = ""                                        # leer = kein Präfix
RESULTS_DIR = Path.home() / "bench" / "results"        # Unterordner für alle CSVs

# ── Durchläufe & Abkühlung ────────────────────────────────────────────────────
DEFAULT_RUNS     = 10
DEFAULT_COOLDOWN = 120   # Sekunden

# ── iperf3-Topologie ──────────────────────────────────────────────────────────
#   "host-to-container"  Server auf dem Host, Client in der Instanz (Standard)
#   "loopback"           Server und Client beide in der Instanz
IPERF3_MODE        = "host-to-container"
IPERF3_SERVER_HOST = ""    # leer = automatisch (Default-Gateway der Instanz)
IPERF3_PORT        = 5201

# ── Werkzeug-Parameter ────────────────────────────────────────────────────────
# Alle hardware- und serverabhängigen Werte hier anpassen – nirgendwo sonst.
TOOL_PARAMS: dict[str, dict] = {
    "sysbench": {
        "cpu_max_prime": 20000,
        "threads":       4,
        "time":          60,    # Sekunden
    },
    "stream": {
        # Vorkompiliertes STREAM-Binary auf dem Host; wird vor jedem Lauf
        # in die Instanz kopiert. STREAM_ARRAY_SIZE ist compile-time —
        # Binary bei Bedarf mit ≥4× LLC des Zielservers neu kompilieren.
        "binary_host_path": "/root/stream/stream_omp",
        "instance_path":    "/root/stream_bench",
        "omp_threads":      6,     # physische Kerne, kein Hyper-Threading
    },
    "fio": {
        "size":    "512M",
        "bs":      "1M",
        "rand_bs":  "4k",
        "runtime": 60,     # Sekunden
        "dir":     "/bench",
    },
    "iperf3": {
        "duration": 30,    # Sekunden
        "udp_bandwidth": "0",  # 0 = iperf3 UDP ohne künstliches Bandbreitenlimit
    },
}

# Host-iostat: loop-Geräte sind Messrauschen. dm-* wird nur bei LXD/Incus
# ausgefiltert; auf Proxmox ist pve-root/dm-1 der echte I/O-Pfad für dir/local.
IOSTAT_EXCLUDE_DEVICE_PREFIXES_BY_PLATFORM: dict[str, tuple[str, ...]] = {
    "incus":   ("loop", "dm-"),
    "lxd":     ("loop", "dm-"),
    "proxmox": ("loop",),
    "native":  ("loop",),
}

# ── Strang 3 Konfiguration (Eigenverbrauch Verwaltungsdienste) ───────────────
# NUR diese systemd-Units werden gemessen. QEMU/LXC stehen hier NIE drin —
# sie sind der Virtualisierungs-Unterbau, bei allen Plattformen identisch.
STRANG3_PLATFORMS: list[str] = ["incus", "lxd", "proxmox"]  # gültige Werte für --plattform
STRANG3_RUNS     = 10                       # Wiederholungen, analog zu DEFAULT_RUNS
STRANG3_DURATION = 30                       # Sekunden pidstat-Lauf pro Messung
STRANG3_INTERVAL = 1                        # pidstat-Abtastintervall in Sekunden

STRANG3_UNITS: dict[str, list[str]] = {
    "incus": ["incus"],
    "lxd":   ["snap.lxd.daemon"],
    "proxmox": [
        "pve-cluster", "pvedaemon", "pveproxy", "pvestatd",
        "pvescheduler", "qmeventd", "spiceproxy", "pve-firewall",
        "pvefw-logger", "pve-lxc-syscalld", "pve-ha-crm", "pve-ha-lrm",
    ],
}

STRANG3_UNIT_NOTES: dict[str, dict[str, str]] = {
    "lxd": {
        "snap.lxd.daemon": "umfasst lxd und dnsmasq",
    },
    "incus": {
        "incus": "umfasst incusd und dnsmasq",
    },
    "proxmox": {
        "pve-ha-crm": "im Einzelbetrieb funktionslos; Dienstumfang separat ausweisen",
        "pve-ha-lrm": "im Einzelbetrieb funktionslos; Dienstumfang separat ausweisen",
        "corosync": "im Einzelbetrieb inaktiv; nicht Teil der 12 Proxmox-Dienstliste",
    },
}

STRANG3_DATADIRS: dict[str, list[str]] = {
    "incus":   ["/var/lib/incus"],
    "lxd":     ["/var/snap/lxd/common/lxd"],                  # vorbereitet
    "proxmox": ["/var/lib/pve-cluster", "/etc/pve", "/var/log/pve"],  # vorbereitet
}

# ── Operationsdauer-Messung ────────────────────────────────────────────────────
OPS_POLL_INTERVAL  = 0.25        # Sekunden zwischen Status-Polls (vernachlässigbar vs. Op-Dauer)
OPS_POLL_TIMEOUT   = 300         # Sekunden max. Wartezeit je Operation
OPS_DEFAULT_RUNS   = 10          # Wiederholungen je Operation
OPS_INCUS_IMAGE    = "images:ubuntu/24.04"         # Container-Alias, lokal gecacht
OPS_INCUS_VM_IMAGE = "images:ubuntu/24.04/cloud"     # wie Strang-1+2-VM
OPS_INCUS_INSTANCE = "ops-bench-tmp"     # Temporäre Instanz; wird automatisch verwaltet
OPS_INCUS_SNAPSHOT = "ops-bench-snap"    # Snapshot-Name für Snapshot-Tests
OPS_LXD_IMAGE      = "ubuntu:24.04" 
OPS_LXD_VM_IMAGE   = "ubuntu:24.04"
OPS_LXD_INSTANCE   = OPS_INCUS_INSTANCE
OPS_LXD_SNAPSHOT   = OPS_INCUS_SNAPSHOT

# Proxmox Operationsdauer: vor dem Serverlauf auf lokale Template-IDs setzen.
# VM: qm clone <template> <tmp>; Container: pct clone <template> <tmp>.
OPS_PROXMOX_TEMPLATE_VMID = "9100"   # Template mit qemu-guest-agent + Cloud-Init
OPS_PROXMOX_TEMPLATE_CTID = "9001" 
OPS_PROXMOX_TMP_VMID      = "199"
OPS_PROXMOX_TMP_CTID      = "299"
OPS_PROXMOX_NAME          = "ops-bench-tmp"
OPS_PROXMOX_SNAPSHOT      = "ops-bench-snap"
OPS_PROXMOX_VM_SSH_HOST   = "10.0.0.60"   # IP der Ops-Klone aus Template 9100
PROXMOX_STORAGE           = "local"   # dir-Storage /var/lib/vz

# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  CSV-SCHEMA                                                                ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

CSV_FIELDS = ["umgebung", "werkzeug", "metrik", "wert", "einheit", "laststufe", "lauf_nummer", "zeitstempel"]

METRIC_META: dict[str, tuple[str, str, str]] = {
    # interner Key → (werkzeug, metrik, einheit)
    "sysbench_cpu_events_per_sec": ("sysbench",  "cpu_events_per_sec", "events/s"),
    "stream_copy_MBps":            ("stream",    "copy",               "MB/s"),
    "stream_scale_MBps":           ("stream",    "scale",              "MB/s"),
    "stream_add_MBps":             ("stream",    "add",                "MB/s"),
    "stream_triad_MBps":           ("stream",    "triad",              "MB/s"),
    "fio_read_MBps":               ("fio",       "read_throughput",    "MiB/s"),
    "fio_write_MBps":              ("fio",       "write_throughput",   "MiB/s"),
    "fio_read_iops":               ("fio",       "read_iops",          "IOPS"),
    "fio_write_iops":              ("fio",       "write_iops",         "IOPS"),
    "fio_read_latency_ms":         ("fio",       "read_latency",       "ms"),
    "fio_write_latency_ms":        ("fio",       "write_latency",      "ms"),
    "iperf3_tx_Gbps":              ("iperf3",    "tx_throughput",      "Gbit/s"),
    "iperf3_rx_Gbps":              ("iperf3",    "rx_throughput",      "Gbit/s"),
    "iperf3_udp_loss_pct":         ("iperf3",    "udp_packet_loss",    "%"),
}

# Host-Monitor-Einträge — programmatisch generiert.
# Schlüssel-Format : host_{monitor}_{context}_{metrik}
# werkzeug in CSV  : das Monitor-Werkzeug (mpstat / iostat / free)
# metrik in CSV    : "{context}_{metrik}" — context = der gleichzeitig laufende
#                    Gast-Benchmark ("sysbench", "stream", "fio", "iperf3")
#                    oder "baseline" für den Leerlauf-Sockel.
# Auswertungs-Filter z. B.: werkzeug=="mpstat" AND metrik.str.startswith("fio_")
for _ctx in ("sysbench", "stream", "fio", "iperf3", "baseline"):
    for _mon, _mlist in {
        "mpstat": [("cpu_usr_pct", "%"), ("cpu_sys_pct", "%"), ("cpu_iowait_pct", "%")],
        "iostat": [("disk_read_MBs", "MB/s"), ("disk_write_MBs", "MB/s"), ("disk_await_ms", "ms")],
        "free":   [("mem_used_MB", "MB")],
    }.items():
        for _mname, _unit in _mlist:
            METRIC_META[f"host_{_mon}_{_ctx}_{_mname}"] = (_mon, f"{_ctx}_{_mname}", _unit)

# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  ABSTRAKTIONSSCHICHT  – Befehl ausführen / Datei übertragen               ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

def exec_in(env: dict, *cmd: str, timeout: int = 300) -> str:
    """Führt einen Befehl in der konfigurierten Instanz aus."""
    p = env["platform"]
    if p == "incus":
        return _incus_exec(env["instance"], *cmd, timeout=timeout)
    if p == "native":
        return _native_exec(*cmd, timeout=timeout)
    if p == "lxd":
        return _lxd_exec(env["instance"], *cmd, timeout=timeout)
    if p == "proxmox":
        return _proxmox_exec(env, *cmd, timeout=timeout)
    raise ValueError(f"Unbekannte Plattform: {p!r}")


def push_to(env: dict, host_path: str, instance_path: str) -> None:
    """Überträgt eine Datei vom Host-Dateisystem in die Instanz."""
    p = env["platform"]
    if p == "incus":
        _incus_push(env["instance"], host_path, instance_path)
        return
    if p == "native":
        _native_push(host_path, instance_path)
        return
    if p == "lxd":
        _lxd_push(env["instance"], host_path, instance_path)
        return
    if p == "proxmox":
        _proxmox_push(env, host_path, instance_path)
        return
    raise ValueError(f"Unbekannte Plattform: {p!r}")


# ── Incus (voll implementiert) ────────────────────────────────────────────────

def _incus_exec(instance: str, *cmd: str, timeout: int = 300) -> str:
    full = ["incus", "exec", instance, "--"] + list(cmd)
    r = subprocess.run(full, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(
            f"incus exec fehlgeschlagen: {' '.join(cmd)}\n"
            f"stderr: {r.stderr.strip()}"
        )
    return r.stdout


def _incus_push(instance: str, host_path: str, instance_path: str) -> None:
    """Überträgt Datei via incus exec stdin — zuverlässiger als incus file push."""
    with open(host_path, "rb") as fh:
        content = fh.read()
    r = subprocess.run(
        ["incus", "exec", instance, "--", "bash", "-c", f"cat > {shlex.quote(instance_path)}"],
        input=content,
        capture_output=True,
    )
    if r.returncode != 0:
        raise RuntimeError(
            f"Dateiübertragung fehlgeschlagen: {host_path} → {instance}:{instance_path}\n"
            f"stderr: {r.stderr.decode(errors='replace').strip()}"
        )


# ── Native / Bare-Metal  (direkte Host-Ausführung) ───────────────────────────

def _native_exec(*cmd: str, timeout: int = 300) -> str:
    r = subprocess.run(list(cmd), capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(
            f"Befehl fehlgeschlagen: {' '.join(cmd)}\n"
            f"stderr: {r.stderr.strip()}"
        )
    return r.stdout


def _native_push(host_path: str, instance_path: str) -> None:
    shutil.copy2(host_path, instance_path)


# ── LXD ──────────────────────────────────────────────────────────────────────

def _lxd_exec(instance: str, *cmd: str, timeout: int = 300) -> str:
    full = ["lxc", "exec", instance, "--"] + list(cmd)
    r = subprocess.run(full, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(
            f"lxc exec fehlgeschlagen: {' '.join(cmd)}\n"
            f"stderr: {r.stderr.strip()}"
        )
    return r.stdout


def _lxd_push(instance: str, host_path: str, instance_path: str) -> None:
    with open(host_path, "rb") as fh:
        content = fh.read()
    r = subprocess.run(
        ["lxc", "exec", instance, "--", "bash", "-c", f"cat > {shlex.quote(instance_path)}"],
        input=content,
        capture_output=True,
    )
    if r.returncode != 0:
        raise RuntimeError(
            f"Dateiübertragung fehlgeschlagen: {host_path} → {instance}:{instance_path}\n"
            f"stderr: {r.stderr.decode(errors='replace').strip()}"
        )


# ── Proxmox ──────────────────────────────────────────────────────────────────

def _proxmox_guestform(env: dict) -> str:
    if env.get("guestform") in ("container", "vm"):
        return env["guestform"]
    return "vm" if env.get("ssh_host") else "container"


def _proxmox_exec(env: dict, *cmd: str, timeout: int = 300) -> str:
    guestform = _proxmox_guestform(env)
    instance = env["instance"]
    if guestform == "container":
        full = ["pct", "exec", instance, "--"] + list(cmd)
        r = subprocess.run(full, capture_output=True, text=True, timeout=timeout)
        if r.returncode != 0:
            raise RuntimeError(
                f"pct exec fehlgeschlagen: {' '.join(cmd)}\n"
                f"stderr: {r.stderr.strip()}"
            )
        return r.stdout

    ssh_host = env.get("ssh_host")
    if ssh_host:
        ssh_user = env.get("ssh_user", "root")
        remote_cmd = " ".join(shlex.quote(arg) for arg in cmd)
        ssh_opts = []
        if env.get("ssh_insecure"):
            ssh_opts = [
                "-o", "StrictHostKeyChecking=no",
                "-o", "UserKnownHostsFile=/dev/null",
                "-o", "ConnectTimeout=10",
            ]
        full = ["ssh"] + ssh_opts + [f"{ssh_user}@{ssh_host}", remote_cmd]
        r = subprocess.run(full, capture_output=True, text=True, timeout=timeout)
        if r.returncode != 0:
            raise RuntimeError(
                f"ssh exec fehlgeschlagen: {' '.join(cmd)}\n"
                f"stderr: {r.stderr.strip()}"
            )
        return r.stdout

    raise RuntimeError("Proxmox-VM-Ausführung braucht env['ssh_host'] in ENVIRONMENTS.")


def _proxmox_push(env: dict, host_path: str, instance_path: str) -> None:
    guestform = _proxmox_guestform(env)
    instance = env["instance"]
    if guestform == "container":
        r = subprocess.run(
            ["pct", "push", instance, host_path, instance_path],
            capture_output=True, text=True,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"pct push fehlgeschlagen: {host_path} → {instance}:{instance_path}\n"
                f"stderr: {r.stderr.strip()}"
            )
        return

    ssh_host = env.get("ssh_host")
    if ssh_host:
        ssh_user = env.get("ssh_user", "root")
        r = subprocess.run(
            ["scp", host_path, f"{ssh_user}@{ssh_host}:{instance_path}"],
            capture_output=True, text=True,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"scp fehlgeschlagen: {host_path} → {ssh_host}:{instance_path}\n"
                f"stderr: {r.stderr.strip()}"
            )
        return

    raise RuntimeError("Proxmox-VM-Dateitransfer braucht env['ssh_host'] in ENVIRONMENTS.")

# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  HILFSFUNKTIONEN                                                           ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

def _nanmean(vals: list, scale: float = 1.0) -> float:
    good = [v for v in vals if not math.isnan(v)]
    return round(sum(good) / len(good) * scale, 3) if good else float("nan")


def print_header(text: str) -> None:
    print(f"\n{'═' * 62}")
    print(f"  {text}")
    print(f"{'═' * 62}")


def metrics_to_rows(umgebung: str, laststufe: int, lauf_nr: int, timestamp: str, metrics: dict) -> list[dict]:
    rows = []
    for key, value in metrics.items():
        if key not in METRIC_META:
            continue
        werkzeug, metrik, einheit = METRIC_META[key]
        rows.append({
            "umgebung":    umgebung,
            "werkzeug":    werkzeug,
            "metrik":      metrik,
            "wert":        value,
            "einheit":     einheit,
            "laststufe":   laststufe,
            "lauf_nummer": lauf_nr,
            "zeitstempel": timestamp,
        })
    return rows


def write_csv(all_rows: list[dict], output: str) -> None:
    """Schreibt ausschließlich Rohdaten – kein Median, keine Aggregation."""
    with open(output, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(all_rows)
    unique = len({(r["umgebung"], r["laststufe"], r["lauf_nummer"]) for r in all_rows})
    print(f"  → CSV: {output}  ({unique} Durchläufe, {len(all_rows)} Zeilen)", flush=True)


def print_median_console(all_rows: list[dict], umgebung: str, laststufe: int) -> None:
    """Median je Metrik auf der Konsole – niemals in eine Datei."""
    env_rows = [r for r in all_rows
                if r["umgebung"] == umgebung and r["laststufe"] == laststufe]
    if not env_rows:
        return
    grouped: dict[tuple, list] = {}
    for row in env_rows:
        key = (row["werkzeug"], row["metrik"], row["einheit"])
        v = float(row["wert"])
        if not math.isnan(v):
            grouped.setdefault(key, []).append(v)
    print(f"\n  Live-Mediane [{umgebung} | Last {laststufe}%] (Konsole, nicht in CSV):")
    for (werkzeug, metrik, einheit), values in sorted(grouped.items()):
        med = statistics.median(values)
        print(f"    {werkzeug:12s}  {metrik:25s}: {med:10.3f}  {einheit}")


def check_env(env: dict) -> bool:
    """Prüft Tool-Verfügbarkeit in der Instanz und auf dem Host."""
    name = env["name"]
    print(f"  [{name}] prüfe Tools …")
    ok = True

    host_missing = [tool for tool in ("mpstat", "iostat") if shutil.which(tool) is None]
    if IPERF3_MODE == "host-to-container" and shutil.which("iperf3") is None:
        host_missing.append("iperf3")
    if host_missing:
        print(f"  [!] Fehlende Host-Tools: {', '.join(host_missing)}")
        print( "      sudo apt-get install -y sysstat iperf3")
        ok = False

    missing = []
    for tool in ("sysbench", "fio", "iperf3", "stress-ng"):
        try:
            exec_in(env, "which", tool, timeout=10)
        except RuntimeError:
            missing.append(tool)
    if missing:
        print(f"  [!] Fehlende Tools in {name}: {', '.join(missing)}")
        if env["platform"] == "incus":
            print(f"      incus exec {env['instance']} -- apt-get install -y {' '.join(missing)}")
        ok = False

    bp = TOOL_PARAMS["stream"]["binary_host_path"]
    if not os.path.isfile(bp):
        print(f"  [!] STREAM-Binary nicht gefunden: {bp}")
        print( "      Kompilieren: cd ~/stream && bash compile.sh")
        ok = False
    else:
        # OpenMP-Runtime prüfen (benötigt für mit -fopenmp kompiliertes STREAM-Binary)
        try:
            exec_in(env, "bash", "-c", "ldconfig -p | grep -q libgomp", timeout=10)
        except Exception:
            print(f"  [!] libgomp1 fehlt in {name} (OpenMP-Runtime für STREAM)")
            if env["platform"] == "incus":
                print(f"      incus exec {env['instance']} -- apt-get install -y libgomp1")
            ok = False

    if ok:
        print(f"  [{name}] alle Tools verfügbar.")
    return ok

# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  HOST-MONITOR  – parallele Host-Ressourcenmessung                          ║
# ╚══════════════════════════════════════════════════════════════════════════════╝
#
# Lifecycle pro Gast-Werkzeug:
#   _start_host_monitor() → mpstat + iostat als Popen starten
#   <tool_fn(env) läuft>
#   _stop_host_monitor()  → SIGTERM, Output einsammeln
#   _parse_mpstat / _parse_iostat / _read_meminfo → Metriken extrahieren
#   _kill_monitor_procs() → im finally-Block, no-op wenn leer
#
# Der Monitor läuft LOKAL auf dem Host (nicht via exec_in) — er misst den Host.

def _start_host_monitor(interval: int = 1) -> dict:
    """Startet mpstat und iostat als Hintergrund-Subprozesse auf dem Host."""
    procs: dict = {}
    try:
        procs["mpstat"] = subprocess.Popen(
            ["mpstat", "-P", "ALL", str(interval)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
    except FileNotFoundError:
        print("    [!] mpstat nicht gefunden — Host-CPU-Monitor deaktiviert.", file=sys.stderr)
    try:
        procs["iostat"] = subprocess.Popen(
            ["iostat", "-xd", str(interval)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
    except FileNotFoundError:
        print("    [!] iostat nicht gefunden — Host-Disk-Monitor deaktiviert.", file=sys.stderr)
    return procs


def _stop_host_monitor(procs: dict) -> tuple[str, str]:
    mpstat_out = iostat_out = ""
    for name, proc in procs.items():
        proc.terminate()
        try:
            stdout, _ = proc.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, _ = proc.communicate()
        if name == "mpstat":
            mpstat_out = stdout
        else:
            iostat_out = stdout
    return mpstat_out, iostat_out


def _kill_monitor_procs(procs: dict) -> None:
    """Force-Kill verbleibender Monitor-Prozesse — im finally-Block, no-op wenn procs={}."""
    for proc in procs.values():
        try:
            proc.terminate()
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
                proc.wait()
            except Exception:
                pass
        except Exception:
            pass


def _parse_mpstat(output: str, during_tool: str) -> dict:
    """
    Parse `mpstat -P ALL 1` output.

    Erstes Intervall (kumulativ seit Boot) wird verworfen. Die eigene Average:-Zeile
    von mpstat wird NICHT verwendet — sie enthält das Boot-Sample und würde den
    Mittelwert verfälschen. Stattdessen werden alle verbleibenden 'all'-Zeilen
    manuell gemittelt. Bei fehlendem gültigem Intervall: NaN + Warnung.
    """
    key_prefix = f"host_mpstat_{during_tool}_"
    nan = float("nan")
    _nan_result = {
        f"{key_prefix}cpu_usr_pct":    nan,
        f"{key_prefix}cpu_sys_pct":    nan,
        f"{key_prefix}cpu_iowait_pct": nan,
    }

    lines = output.splitlines()

    # Header lokalisieren — enthält den Token "CPU" und die %-Spalten.
    # "CPU" als Anker ist robust gegenüber 12h/24h-Timestamps (±1 Spalte).
    cpu_col = usr_col = sys_col = iowait_col = None
    for line in lines:
        parts = line.split()
        if "CPU" not in parts:
            continue
        cpu_col    = parts.index("CPU")
        p_lower    = [p.lower() for p in parts]
        usr_col    = next((i for i, p in enumerate(p_lower) if p == "%usr"),               None)
        sys_col    = next((i for i, p in enumerate(p_lower) if p == "%sys"),               None)
        iowait_col = next((i for i, p in enumerate(p_lower) if p in ("%iowait", "%wait")), None)
        break

    if cpu_col is None or usr_col is None or sys_col is None:
        print(f"    [!] mpstat ({during_tool}): Header nicht erkannt oder Spalten fehlen.",
              file=sys.stderr)
        return _nan_result

    # Alle 'all'-CPU-Aggregatzeilen sammeln; Average:-Zeilen explizit überspringen
    # (sie umfassen das Boot-Sample und liefern falsche Mittelwerte).
    all_rows: list[tuple] = []
    for line in lines:
        parts = line.split()
        if not parts:
            continue
        if parts[0].rstrip(":").lower() == "average":
            continue  # mpstat Average: enthält Boot-Sample — explizit nicht genutzt
        if len(parts) <= cpu_col or parts[cpu_col].lower() != "all":
            continue
        max_needed = max(c for c in (usr_col, sys_col, iowait_col) if c is not None)
        if len(parts) <= max_needed:
            continue
        try:
            all_rows.append((
                float(parts[usr_col]),
                float(parts[sys_col]),
                float(parts[iowait_col]) if iowait_col is not None else nan,
            ))
        except (ValueError, IndexError):
            continue

    valid = all_rows[1:]   # Index 0 = kumulativ seit Boot verwerfen

    if not valid:
        print(
            f"    [!] mpstat ({during_tool}): kein auswertbares Intervall nach Verwerfen "
            f"des Boot-Samples — Benchmark-Laufzeit kürzer als 1 s Messintervall?",
            file=sys.stderr,
        )
        return _nan_result

    return {
        f"{key_prefix}cpu_usr_pct":    _nanmean([r[0] for r in valid]),
        f"{key_prefix}cpu_sys_pct":    _nanmean([r[1] for r in valid]),
        f"{key_prefix}cpu_iowait_pct": _nanmean([r[2] for r in valid]),
    }


def _iostat_exclude_prefixes(active_platform: str | None) -> tuple[str, ...]:
    return IOSTAT_EXCLUDE_DEVICE_PREFIXES_BY_PLATFORM.get(
        active_platform or "", ("loop", "dm-")
    )


def _parse_iostat(output: str, during_tool: str,
                  active_platform: str | None = None) -> dict:
    """
    Parse `iostat -xd 1` output.

    Teilt die Ausgabe an jedem 'Device'-Header in Sections. Erste Section
    (kumulativ seit Boot) wird verworfen. Pro Section: Durchsatz über alle
    nicht ausgeschlossenen Geräte summieren → Mittelwert über gültige Sections.
    Await: IOPS-gewichtet (r/s×r_await + w/s×w_await)/(r/s+w/s);
    Fallback auf kombinierte 'await'-Spalte älterer sysstat-Versionen.
    NaN + Warnung, falls kein gültiges Intervall verbleibt.
    """
    key_prefix = f"host_iostat_{during_tool}_"
    nan = float("nan")
    _nan_result = {
        f"{key_prefix}disk_read_MBs":  nan,
        f"{key_prefix}disk_write_MBs": nan,
        f"{key_prefix}disk_await_ms":  nan,
    }

    lines = output.splitlines()

    # In Sections aufteilen — jeder 'Device'-Header beginnt eine neue Section
    sections: list[tuple[list[str], list[list[str]]]] = []
    cur_hdr: list[str] | None = None
    cur_data: list[list[str]] = []

    for line in lines:
        parts = line.split()
        if not parts:
            continue
        if parts[0].lower() == "device":
            if cur_hdr is not None:
                sections.append((cur_hdr, cur_data))
            cur_hdr, cur_data = parts, []
        elif cur_hdr is not None and parts[0] not in ("Linux", "avg-cpu:"):
            cur_data.append(parts)

    if cur_hdr is not None:
        sections.append((cur_hdr, cur_data))

    valid_sections = sections[1:]   # Index 0 = kumulativ seit Boot verwerfen

    if not valid_sections:
        print(
            f"    [!] iostat ({during_tool}): kein auswertbares Intervall nach Verwerfen "
            f"des Boot-Samples — Benchmark-Laufzeit kürzer als 1 s Messintervall?",
            file=sys.stderr,
        )
        return _nan_result

    def _find_col(hdr: list[str], *names: str) -> int | None:
        h = [h.lower() for h in hdr]
        for n in names:
            try:
                return h.index(n.lower())
            except ValueError:
                pass
        return None

    hdr = valid_sections[0][0]
    col_rkBs   = _find_col(hdr, "rkb/s",   "rk/s")
    col_wkBs   = _find_col(hdr, "wkb/s",   "wk/s")
    col_rs     = _find_col(hdr, "r/s")
    col_ws     = _find_col(hdr, "w/s")
    col_rawait = _find_col(hdr, "r_await")
    col_wawait = _find_col(hdr, "w_await")
    col_await  = _find_col(hdr, "await")    # ältere sysstat-Versionen

    if col_rkBs is None and col_wkBs is None:
        print(f"    [!] iostat ({during_tool}): Durchsatz-Spalten nicht erkannt. "
              f"Header: {' '.join(hdr)}", file=sys.stderr)
        return _nan_result

    def _f(row: list[str], col: int | None) -> float:
        if col is None or col >= len(row):
            return nan
        try:
            return float(row[col])
        except ValueError:
            return nan

    sec_reads:  list[float] = []
    sec_writes: list[float] = []
    sec_awaits: list[float] = []
    exclude_prefixes = _iostat_exclude_prefixes(active_platform)

    for _hdr, data_rows in valid_sections:
        total_r = total_w = 0.0
        aw_num = aw_den = 0.0
        for row in data_rows:
            if not row:
                continue
            dev = row[0]
            if dev.startswith(exclude_prefixes):
                continue
            r_kBs = _f(row, col_rkBs)
            w_kBs = _f(row, col_wkBs)
            if not math.isnan(r_kBs): total_r += r_kBs
            if not math.isnan(w_kBs): total_w += w_kBs
            r_aw = _f(row, col_rawait)
            w_aw = _f(row, col_wawait)
            aw   = _f(row, col_await)
            if not math.isnan(r_aw) and not math.isnan(w_aw):
                rs = _f(row, col_rs); ws = _f(row, col_ws)
                rs = 0.0 if math.isnan(rs) else rs
                ws = 0.0 if math.isnan(ws) else ws
                aw_num += rs * r_aw + ws * w_aw
                aw_den += rs + ws
            elif not math.isnan(aw):
                aw_num += aw
                aw_den += 1.0
        sec_reads.append(total_r)
        sec_writes.append(total_w)
        if aw_den > 0:
            sec_awaits.append(aw_num / aw_den)

    return {
        f"{key_prefix}disk_read_MBs":  _nanmean(sec_reads,  1/1024),
        f"{key_prefix}disk_write_MBs": _nanmean(sec_writes, 1/1024),
        f"{key_prefix}disk_await_ms":  _nanmean(sec_awaits),
    }


def _read_meminfo(during_tool: str) -> dict:
    """
    Einzelner /proc/meminfo-Snapshot — bewusst ein Punktwert, kein Verlaufs-/Peak-Wert.
    Erfasst die Host-Grundbelegung während des Benchmarks, nicht die Gast-Allokation
    unter Last. Kein periodisches Sampling eingebaut.
    """
    key = f"host_free_{during_tool}_mem_used_MB"
    try:
        with open("/proc/meminfo", encoding="ascii") as fh:
            content = fh.read()
        total_kb = int(re.search(r"MemTotal:\s+(\d+)",     content).group(1))
        avail_kb = int(re.search(r"MemAvailable:\s+(\d+)", content).group(1))
        return {key: round((total_kb - avail_kb) / 1024, 1)}
    except Exception as exc:
        print(f"    [!] /proc/meminfo ({during_tool}): {exc}", file=sys.stderr)
        return {key: float("nan")}


def _measure_host_baseline(duration: int = 10,
                           active_platform: str | None = None) -> dict:
    """
    Einmalige Host-Leerlastmessung pro Umgebung (kein Benchmark, kein stress-ng aktiv).
    Ergebnisse landen in der CSV mit lauf_nummer=0, laststufe=0 als Sockel-Marker.
    """
    mpstat_out = iostat_out = ""
    mon_procs: dict = {}
    try:
        try:
            mon_procs = _start_host_monitor(interval=1)
        except Exception as exc:
            print(f"  [!] Sockel-Monitor Start fehlgeschlagen: {exc}", file=sys.stderr)
        time.sleep(duration)
        if mon_procs:
            mpstat_out, iostat_out = _stop_host_monitor(mon_procs)
            mon_procs = {}
    finally:
        _kill_monitor_procs(mon_procs)

    metrics: dict = {}
    if mpstat_out:
        try:
            metrics.update(_parse_mpstat(mpstat_out, "baseline"))
        except Exception as exc:
            print(f"  [!] Sockel mpstat-Parsing: {exc}", file=sys.stderr)
    if iostat_out:
        try:
            metrics.update(_parse_iostat(iostat_out, "baseline", active_platform))
        except Exception as exc:
            print(f"  [!] Sockel iostat-Parsing: {exc}", file=sys.stderr)
    try:
        metrics.update(_read_meminfo("baseline"))
    except Exception as exc:
        print(f"  [!] Sockel /proc/meminfo: {exc}", file=sys.stderr)
    return metrics


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  WERKZEUGE                                                                 ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

# ── sysbench ──────────────────────────────────────────────────────────────────

def run_sysbench(env: dict) -> dict:
    p = TOOL_PARAMS["sysbench"]
    out = exec_in(
        env,
        "sysbench", "cpu",
        f"--cpu-max-prime={p['cpu_max_prime']}",
        f"--threads={p['threads']}",
        f"--time={p['time']}",
        "run",
        timeout=p["time"] + 30,
    )
    m = re.search(r"events per second:\s+([\d.]+)", out)
    if not m:
        raise ValueError(f"sysbench: Ausgabe nicht parsebar:\n{out[:300]}")
    return {"sysbench_cpu_events_per_sec": float(m.group(1))}


# ── STREAM ────────────────────────────────────────────────────────────────────

def run_stream(env: dict) -> dict:
    p = TOOL_PARAMS["stream"]
    # Für native-Umgebungen ist /root/stream_bench nur als root beschreibbar.
    # Nutze stattdessen das bench-Arbeitsverzeichnis des ausführenden Nutzers —
    # garantiert beschreibbar und nicht auf /tmp (kein noexec-Risiko).
    if env["platform"] == "native":
        instance_path = str(Path.home() / "bench" / "stream_bench")
    else:
        instance_path = p["instance_path"]   # Container: /root/stream_bench unverändert
    push_to(env, p["binary_host_path"], instance_path)
    exec_in(env, "chmod", "+x", instance_path, timeout=10)
    if env["platform"] == "native" and not os.access(instance_path, os.X_OK):
        raise RuntimeError(
            f"STREAM-Binary nicht ausführbar nach chmod: {instance_path} — "
            f"Dateisystem möglicherweise mit noexec gemountet."
        )

    out = exec_in(
        env,
        "bash", "-c",
        f"OMP_NUM_THREADS={p['omp_threads']} {instance_path}",
        timeout=120,
    )
    metrics = {}
    for kernel in ("Copy", "Scale", "Add", "Triad"):
        m = re.search(rf"{kernel}:\s+([\d.]+)", out)
        if m:
            metrics[f"stream_{kernel.lower()}_MBps"] = float(m.group(1))
    if not metrics:
        raise ValueError(f"STREAM: Ausgabe nicht parsebar:\n{out[:400]}")
    return metrics


# ── fio ───────────────────────────────────────────────────────────────────────

def run_fio(env: dict) -> dict:
    p = TOOL_PARAMS["fio"]
    common = [
        "fio",
        f"--size={p['size']}",
        "--numjobs=1",
        "--time_based",
        "--direct=1",
        f"--runtime={p['runtime']}",
        "--output-format=json",
        f"--directory={p['dir']}",
        "--unlink=1",
    ]

    def _fio_json(extra: list[str]) -> dict:
        out = exec_in(env, *(common + extra), timeout=p["runtime"] + 60)
        json_start = out.find("{")
        if json_start == -1:
            raise ValueError(f"fio: Kein JSON in Ausgabe:\n{out[:300]}")
        return json.loads(out[json_start:])["jobs"][0]

    def _lat_ms(section: dict) -> float:
        # fio reports latency in ns on current versions; older builds may use us.
        src = section.get("clat_ns") or section.get("lat_ns")
        scale = 1_000_000
        if not src:
            src = section.get("clat_us") or section.get("lat_us")
            scale = 1_000
        try:
            mean = float(src.get("mean")) if src else float("nan")
        except (TypeError, ValueError):
            mean = float("nan")
        return round(mean / scale, 3) if not math.isnan(mean) else float("nan")

    seq = _fio_json(["--name=seqrw", "--rw=readwrite", f"--bs={p['bs']}"])
    rand = _fio_json(["--name=randrw", "--rw=randrw", f"--bs={p['rand_bs']}"])
    return {
        "fio_read_MBps":       round(seq["read"]["bw"]  / 1024, 3),
        "fio_write_MBps":      round(seq["write"]["bw"] / 1024, 3),
        "fio_read_iops":       round(rand["read"]["iops"],       3),
        "fio_write_iops":      round(rand["write"]["iops"],      3),
        "fio_read_latency_ms":  _lat_ms(rand["read"]),
        "fio_write_latency_ms": _lat_ms(rand["write"]),
    }


# ── iperf3 ────────────────────────────────────────────────────────────────────

def _detect_server_ip(env: dict) -> str:
    if env["platform"] == "native":
        return "127.0.0.1"
    if IPERF3_SERVER_HOST:
        return IPERF3_SERVER_HOST
    try:
        out = exec_in(env, "ip", "route", "show", "default", timeout=10)
        m = re.search(r"default via (\S+)", out)
        if m:
            return m.group(1)
    except Exception:
        pass
    for bridge in ("incusbr0", "lxdbr0"):
        res = subprocess.run(["ip", "-4", "addr", "show", bridge],
                             capture_output=True, text=True)
        m = re.search(r"inet (\d+\.\d+\.\d+\.\d+)/", res.stdout)
        if m:
            return m.group(1)
    raise RuntimeError(
        "Host-IP nicht automatisch ermittelbar. "
        "Bitte IPERF3_SERVER_HOST oben im Skript manuell setzen."
    )


def _parse_iperf3_json(raw: str) -> dict:
    js = raw.find("{")
    if js == -1:
        raise ValueError(f"iperf3: Kein JSON in Ausgabe:\n{raw[:300]}")
    end = json.loads(raw[js:])["end"]
    return {
        "iperf3_tx_Gbps": round(end["sum_sent"]["bits_per_second"]     / 1e9, 3),
        "iperf3_rx_Gbps": round(end["sum_received"]["bits_per_second"] / 1e9, 3),
    }


def _parse_iperf3_udp_json(raw: str) -> dict:
    js = raw.find("{")
    if js == -1:
        raise ValueError(f"iperf3 UDP: Kein JSON in Ausgabe:\n{raw[:300]}")
    end = json.loads(raw[js:])["end"]
    summary = end.get("sum") or end.get("sum_received") or {}
    if "lost_percent" not in summary:
        raise ValueError(f"iperf3 UDP: lost_percent fehlt in JSON:\n{raw[:400]}")
    return {"iperf3_udp_loss_pct": round(float(summary["lost_percent"]), 3)}


def _detect_instance_ip(env: dict) -> str:
    """IPv4 der Instanz (eth0) aus Sicht des Hosts, fuer den Host-seitigen iperf3-Client."""
    out = exec_in(env, "bash", "-c",
                  "ip -4 route get 1 | grep -oP 'src \\K[0-9.]+' | head -1",
                  timeout=10)
    ip = out.strip()
    if not re.match(r"^\d+\.\d+\.\d+\.\d+$", ip):
        raise RuntimeError(f"Instanz-IP nicht ermittelbar (Ausgabe: {out[:100]!r})")
    return ip


def _iperf3_host_server(env: dict) -> dict:
    """iperf3: Server IM Container, Client auf dem HOST.

    Richtung bewusst umgekehrt: iperf3 als Client im unprivilegierten
    Container scheitert sporadisch an 'pthread_cancel: Permission denied'
    (seccomp). Der Host-Client ist privilegiert und davon nicht betroffen.
    Gemessen wird weiterhin der Durchsatz Host<->Instanz ueber die Bridge.
    """
    p = TOOL_PARAMS["iperf3"]
    instance_ip = _detect_instance_ip(env)
    print(f"    Topologie: Instanz ({instance_ip}:{IPERF3_PORT}, Server) ← Host (Client)",
          flush=True)

    # Server im Container starten (Proxmox: als transienter systemd-Service,
    # weil pct exec Hintergrundprozesse beim Sitzungsende terminiert)
    if env["platform"] == "proxmox":
        exec_in(env, "bash", "-c",
                "systemctl stop bench-iperf3.service 2>/dev/null; "
                "systemctl reset-failed bench-iperf3.service 2>/dev/null; true",
                timeout=10)
        exec_in(env, "bash", "-c",
                f"systemd-run --unit=bench-iperf3 --property=Type=simple"
                f" iperf3 -s -p {IPERF3_PORT}",
                timeout=15)
    else:
        exec_in(env, "bash", "-c",
                f"pkill -x iperf3 2>/dev/null; sleep 0.3; "
                f"iperf3 -s -p {IPERF3_PORT} -D",
                timeout=15)
    time.sleep(1)

    def _host_client(*extra: str) -> str:
        last_err = ""
        for _versuch in range(3):
            res = subprocess.run(
                ["iperf3", "-c", instance_ip, "-p", str(IPERF3_PORT),
                 "-t", str(p["duration"]), "-J", *extra],
                capture_output=True, text=True,
                timeout=p["duration"] + 30,
            )
            if res.returncode == 0 and res.stdout.strip():
                return res.stdout
            last_err = (res.stderr or res.stdout)[:200]
            time.sleep(2)
        raise RuntimeError(f"iperf3-Host-Client nach 3 Versuchen fehlgeschlagen: {last_err}")

    try:
        tcp_out = _host_client()
        udp_out = _host_client("-u", "-b", str(p["udp_bandwidth"]))
        metrics = _parse_iperf3_json(tcp_out)
        metrics.update(_parse_iperf3_udp_json(udp_out))
        return metrics
    finally:
        if env["platform"] == "proxmox":
            exec_in(env, "bash", "-c",
                    "systemctl stop bench-iperf3.service 2>/dev/null || true", timeout=10)
        else:
            exec_in(env, "bash", "-c", "pkill -x iperf3 2>/dev/null || true", timeout=10)


def _iperf3_loopback(env: dict) -> dict:
    p = TOOL_PARAMS["iperf3"]
    exec_in(
        env, "bash", "-c",
        f"pkill -f 'iperf3 -s' 2>/dev/null; sleep 0.3; iperf3 -s -p {IPERF3_PORT} -1 -D",
        timeout=15,
    )
    time.sleep(1)
    try:
        tcp_out = exec_in(
            env,
            "iperf3", "-c", "127.0.0.1", "-p", str(IPERF3_PORT),
            "-t", str(p["duration"]), "-J",
            timeout=p["duration"] + 30,
        )
        exec_in(
            env, "bash", "-c",
            f"pkill -f 'iperf3 -s' 2>/dev/null; sleep 0.3; "
            f"iperf3 -s -p {IPERF3_PORT} -1 -D",
            timeout=15,
        )
        time.sleep(1)
        udp_out = exec_in(
            env,
            "iperf3", "-c", "127.0.0.1", "-p", str(IPERF3_PORT),
            "-u", "-b", str(p["udp_bandwidth"]),
            "-t", str(p["duration"]), "-J",
            timeout=p["duration"] + 30,
        )
        metrics = _parse_iperf3_json(tcp_out)
        metrics.update(_parse_iperf3_udp_json(udp_out))
        return metrics
    finally:
        exec_in(env, "bash", "-c", "pkill -f 'iperf3 -s' 2>/dev/null || true", timeout=10)


def run_iperf3(env: dict) -> dict:
    return _iperf3_loopback(env) if IPERF3_MODE == "loopback" else _iperf3_host_server(env)


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  STRANG 3 – EIGENVERBRAUCH VERWALTUNGSDIENSTE                              ║
# ╚══════════════════════════════════════════════════════════════════════════════╝
#
# ABLAUFPROTOKOLL – ZWINGENDE REIHENFOLGE PRO PLATTFORM:
# (1) Strang 3 Zustand 1 (Grundverbrauch OHNE Instanz) ZUERST messen,
#     VOR jeder Instanz-Erstellung.
# (2) Erst danach die Instanz erstellen.
# (3) Erst danach Strang 1+2 (Gast-Benchmarks) starten.
# Begründung: Sobald eine Instanz existiert, ist der instanzfreie Footprint
# (Zustand 1) unwiederbringlich verloren und kann auf nicht-wiederholbarer
# Serverzeit nicht nachgeholt werden.

S3_FIELDS = [
    "plattform", "zustand", "instanz_vorhanden", "werkzeug",
    "metrik", "wert", "einheit", "lauf_nummer", "zeitstempel",
]

OPS_FIELDS = ["operation", "plattform", "gastform", "lauf_nr", "dauer_sekunden"]


# ── PID-Ermittlung: systemctl → MainPID → Prozessbaum ────────────────────────

def _unit_main_pid(unit: str) -> int | None:
    """MainPID einer systemd-Unit; None wenn gestoppt oder nicht gefunden."""
    r = subprocess.run(
        ["systemctl", "show", "-p", "MainPID", "--value", unit],
        capture_output=True, text=True, timeout=10,
    )
    pid_str = r.stdout.strip()
    if r.returncode != 0 or not pid_str.isdigit():
        return None
    pid = int(pid_str)
    return pid if pid != 0 else None


def _pid_tree(root: int) -> list[int]:
    """[root] + alle Nachkommen-PIDs (rekursiv über pgrep -P)."""
    pids = [root]
    r = subprocess.run(["pgrep", "-P", str(root)], capture_output=True, text=True)
    for line in r.stdout.splitlines():
        try:
            pids.extend(_pid_tree(int(line.strip())))
        except ValueError:
            pass
    return pids


def _daemon_pids(platform: str) -> tuple[list[int], int]:
    """
    Gibt (PID-Liste aller Daemon-Prozesse, Anzahl laufender Units) zurück.
    Iteriert STRANG3_UNITS[platform] — QEMU/LXC niemals eingeschlossen.
    """
    pids: list[int] = []
    running = 0
    for unit in STRANG3_UNITS.get(platform, []):
        main = _unit_main_pid(unit)
        if main is not None:
            running += 1
            pids.extend(_pid_tree(main))
    return list(dict.fromkeys(pids)), running  # dict.fromkeys: dedupl., Reihenfolge erhalten


# ── Vorbedingungs-Check (plattformspezifisch, HARTER ABBRUCH) ────────────────

def _platform_instances(platform: str) -> list[str]:
    """Existierende Instanzen je Plattform als Namen/IDs."""
    if platform == "incus":
        r = subprocess.run(
            ["incus", "list", "--format=json"],
            capture_output=True, text=True, timeout=30,
        )
        if r.returncode != 0:
            raise RuntimeError(f"incus list fehlgeschlagen: {r.stderr.strip()}")
        return [i["name"] for i in json.loads(r.stdout)]

    if platform == "lxd":
        r = subprocess.run(
            ["lxc", "list", "--format=json"],
            capture_output=True, text=True, timeout=30,
        )
        if r.returncode != 0:
            raise RuntimeError(f"lxc list fehlgeschlagen: {r.stderr.strip()}")
        return [i["name"] for i in json.loads(r.stdout)]

    if platform == "proxmox":
        found: list[str] = []
        for kind, cmd in (("vm", ["qm", "list"]), ("container", ["pct", "list"])):
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
            if r.returncode != 0:
                raise RuntimeError(f"{' '.join(cmd)} fehlgeschlagen: {r.stderr.strip()}")
            for line in r.stdout.splitlines()[1:]:
                parts = line.split()
                if parts:
                    found.append(f"{kind}:{parts[0]}")
        return found

    raise ValueError(f"Unbekannte Plattform für Strang 3: {platform!r}")


def _check_no_instances(platform: str) -> None:
    """
    Prüft aktiv, dass keine Instanz auf der Plattform existiert.
    RuntimeError bei Fund — enthält explizit die gefundenen Instanznamen.
    Messung wird niemals still fortgesetzt.
    """
    instances = _platform_instances(platform)
    if instances:
        raise RuntimeError(
            f"Strang 3 Grundverbrauch verlangt instanzfreien Zustand, "
            f"aber Instanz(en) gefunden: {instances}. "
            f"Instanz(en) stoppen/löschen, dann erneut starten."
        )


def _check_has_instances(platform: str) -> None:
    """
    Prüft aktiv, dass MINDESTENS EINE Instanz auf der Plattform existiert.
    Der idle-Zustand (Instanz untätig, kein Workload) wird nicht im Code erzwungen —
    das stellt der Ausführende im Ablauf sicher.
    RuntimeError wenn keine Instanz gefunden.
    Messung wird niemals still fortgesetzt.
    """
    instances = _platform_instances(platform)
    if not instances:
        raise RuntimeError(
            "Zustand 2 (idle_instanz) verlangt eine existierende Instanz, "
            "aber keine gefunden. Instanz erstellen, dann erneut starten."
        )


# ── pidstat-Parser ────────────────────────────────────────────────────────────

def _parse_strang3_pidstat(output: str) -> float:
    """
    Summierter %CPU aller Daemon-PIDs, gemittelt über Mess-Intervalle.
    Einheit %cpu_sum: Summe über alle PIDs; kann > 100 % sein (je 100 % = 1 Kern voll).
    Erstes Intervall verworfen (kumulativ seit Boot), analog zu mpstat.
    Weniger als 2 Intervalle → NaN + Warnung (niemals still 0).
    """
    nan = float("nan")
    lines = output.splitlines()

    cpu_col: int | None = None
    for parts in (ln.split() for ln in lines):
        if "%CPU" in parts:
            cpu_col = parts.index("%CPU")
            break
    if cpu_col is None:
        print("    [!] pidstat: %CPU-Spalte nicht gefunden.", file=sys.stderr)
        return nan

    # Timestamp (HH:MM:SS) als Intervall-Schlüssel; PIDs desselben Timestamps summieren.
    sums: dict[str, float] = {}
    for line in lines:
        parts = line.split()
        if len(parts) <= cpu_col or not parts:
            continue
        if ":" not in parts[0] or parts[0].lower().startswith("average"):
            continue
        try:
            sums[parts[0]] = sums.get(parts[0], 0.0) + float(parts[cpu_col])
        except ValueError:
            continue

    vals = list(sums.values())
    if len(vals) < 2:
        print(
            "    [!] pidstat: weniger als 2 auswertbare Intervalle nach Verwerfen des ersten"
            " — Laufzeit zu kurz oder Daemon inaktiv?",
            file=sys.stderr,
        )
        return nan
    valid = vals[1:]   # Index 0 = kumulativ seit Boot verwerfen
    return round(sum(valid) / len(valid), 3)


# ── Strang-3-CSV ──────────────────────────────────────────────────────────────

def _s3_row(platform: str, zustand: str, instanz_vorhanden: str,
            werkzeug: str, metrik: str,
            wert, einheit: str, lauf_nr: int, ts: str) -> dict:
    return {
        "plattform":         platform,
        "zustand":           zustand,
        "instanz_vorhanden": instanz_vorhanden,
        "werkzeug":          werkzeug,
        "metrik":            metrik,
        "wert":              wert,
        "einheit":           einheit,
        "lauf_nummer":       lauf_nr,
        "zeitstempel":       ts,
    }


def _write_s3_csv(rows: list[dict], path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=S3_FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"  → Strang-3-CSV: {path}  ({len(rows)} Zeilen)", flush=True)


# ── Strang-3-Hauptfunktion ────────────────────────────────────────────────────

def run_strang3(args) -> None:
    """Strang 3 – Eigenverbrauch der Verwaltungsdienste. Eine Plattform per --plattform."""
    if os.geteuid() != 0:
        print(
            "[!] --strang3 muss als root laufen; sonst liefern du/ss/PID-Owner unvollständige Werte.",
            file=sys.stderr,
        )
        sys.exit(1)
    missing_tools = [tool for tool in ("systemctl", "pgrep", "pidstat", "ps", "ss", "du")
                     if shutil.which(tool) is None]
    if missing_tools:
        print(f"[!] --strang3: fehlende Host-Tools: {', '.join(missing_tools)}",
              file=sys.stderr)
        print( "    sudo apt-get install -y systemd procps sysstat iproute2 coreutils",
              file=sys.stderr)
        sys.exit(1)

    platform = args.plattform
    if not platform:
        print("[!] --strang3 erfordert --plattform {incus|lxd|proxmox}.", file=sys.stderr)
        sys.exit(1)
    if platform not in STRANG3_PLATFORMS:
        print(f"[!] Unbekannte Plattform '{platform}'. Gültig: {STRANG3_PLATFORMS}.",
              file=sys.stderr)
        sys.exit(1)

    zustand_str = args.zustand                                   # "grundverbrauch" | "idle_instanz"
    instanz_str = "ja" if zustand_str == "idle_instanz" else "nein"

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    ts_file   = datetime.datetime.now().strftime("%Y-%m-%d_%H%M%S")
    s3_output = args.output or str(RESULTS_DIR / f"strang3_{zustand_str}_{ts_file}.csv")
    runs      = args.strang3_runs

    print(f"\nStrang 3 – Eigenverbrauch Verwaltungsdienste")
    print(f"Plattform   : {platform}")
    print(f"Zustand     : {zustand_str}")
    print(f"Läufe       : {runs}  ×  {STRANG3_DURATION}s pidstat")
    print(f"Ausgabe     : {s3_output}")

    all_s3: list[dict] = []

    try:
        if zustand_str == "grundverbrauch":
            print_header(f"Strang 3 – {platform} – Grundverbrauch (Zustand 1, ohne Instanz)")
            _check_no_instances(platform)
            print(f"  [{platform}] Vorbedingungs-Check: keine Instanz vorhanden. ✓", flush=True)
        else:
            print_header(f"Strang 3 – {platform} – Idle-Instanz (Zustand 2, mit Instanz)")
            _check_has_instances(platform)
            print(f"  [{platform}] Vorbedingungs-Check: Instanz vorhanden. ✓", flush=True)

        pids, unit_count = _daemon_pids(platform)
        configured_units = STRANG3_UNITS.get(platform, [])
        print(f"  [{platform}] Dienstumfang: {len(configured_units)} Unit(s)", flush=True)
        print(f"  [{platform}] Daemon-PIDs: {pids}  ({unit_count} Unit(s) aktiv)", flush=True)
        for unit, note in STRANG3_UNIT_NOTES.get(platform, {}).items():
            print(f"  [{platform}] Hinweis {unit}: {note}", flush=True)
            all_s3.append(_s3_row(platform, zustand_str, instanz_str,
                                  "metadata", f"dienst_hinweis:{unit}",
                                  note, "text", 0,
                                  datetime.datetime.now().isoformat(timespec="seconds")))

        if not pids:
            raise RuntimeError(
                f"Keine gültige MainPID für Units {STRANG3_UNITS.get(platform, [])} "
                f"auf Plattform '{platform}' gefunden — "
                f"läuft die Plattform als systemd-Service?"
            )

        pids_arg = ",".join(str(p) for p in pids)

        for lauf_nr in range(1, runs + 1):
            print_header(f"{platform} – {zustand_str} – Lauf {lauf_nr}/{runs}")
            ts = datetime.datetime.now().isoformat(timespec="seconds")

            all_s3.append(_s3_row(platform, zustand_str, instanz_str,
                                  "ps", "dienst_anzahl",
                                  len(configured_units), "anzahl", lauf_nr, ts))

            # Prozessinventar (ps) — dokumentiert Abgrenzung: welche Prozesse gemessen werden
            try:
                inv = subprocess.run(
                    ["ps", "-p", pids_arg, "-o", "pid=,comm="],
                    capture_output=True, text=True, timeout=10,
                ).stdout.strip()
                print(f"  Prozessinventar (nur Daemon-Units, kein QEMU/LXC):\n{inv}", flush=True)
            except Exception as exc:
                print(f"  [!] ps Inventar: {exc}", file=sys.stderr)

            # CPU (pidstat, abbruchsicher)
            # Einheit %cpu_sum: Summe aller Daemon-PIDs; 100 % = 1 Kern voll ausgelastet
            pidstat_proc: subprocess.Popen | None = None
            try:
                try:
                    pidstat_proc = subprocess.Popen(
                        ["pidstat", "-p", pids_arg, str(STRANG3_INTERVAL)],
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                    )
                except FileNotFoundError:
                    print("    [!] pidstat nicht gefunden (sysstat installiert?)",
                          file=sys.stderr)

                time.sleep(STRANG3_DURATION)

                if pidstat_proc is not None:
                    pidstat_proc.terminate()
                    try:
                        stdout, _ = pidstat_proc.communicate(timeout=10)
                    except subprocess.TimeoutExpired:
                        pidstat_proc.kill()
                        stdout, _ = pidstat_proc.communicate()
                    pidstat_proc = None
                    cpu_pct = _parse_strang3_pidstat(stdout)
                    all_s3.append(_s3_row(platform, zustand_str, instanz_str,
                                          "pidstat", "daemon_cpu_pct",
                                          cpu_pct, "%cpu_sum", lauf_nr, ts))
                    print(f"  daemon_cpu_pct: {cpu_pct} %cpu_sum", flush=True)
            finally:
                if pidstat_proc is not None:
                    try:
                        pidstat_proc.terminate()
                        pidstat_proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        pidstat_proc.kill()
                        pidstat_proc.wait()
                    pidstat_proc = None

            total_rss_kb = 0
            for pid in pids:
                try:
                    txt = Path(f"/proc/{pid}/status").read_text(encoding="ascii")
                    m = re.search(r"VmRSS:\s+(\d+)", txt)
                    if m:
                        total_rss_kb += int(m.group(1))
                except OSError:
                    pass
            rss_mb = round(total_rss_kb / 1024, 2)
            all_s3.append(_s3_row(platform, zustand_str, instanz_str,
                                  "proc", "daemon_rss_mb",
                                  rss_mb, "MB", lauf_nr, ts))
            print(f"  daemon_rss_mb:  {rss_mb}", flush=True)

            # Sockets (Unix+TCP+UDP lauschend, nach Daemon-PIDs filtern)
            try:
                pid_set = {str(p) for p in pids}
                sock_count = 0
                no_owner_info = True
                for flag in ("-xlnp", "-tlnp", "-ulnp"):
                    out = subprocess.run(
                        ["ss"] + flag.split(), capture_output=True, text=True, timeout=10,
                    ).stdout
                    for line in out.splitlines():
                        if "users:" not in line:
                            continue
                        no_owner_info = False
                        if any(f"pid={p}," in line or f"pid={p})" in line for p in pid_set):
                            sock_count += 1
                if no_owner_info:
                    print("  [!] ss: keine PID-Owner-Info (users: fehlt) — "
                          "Socket-Zählung mangels Rechten möglicherweise unvollständig.",
                          file=sys.stderr)
            except Exception as exc:
                print(f"  [!] ss: {exc}", file=sys.stderr)
                sock_count = 0
            all_s3.append(_s3_row(platform, zustand_str, instanz_str,
                                  "ss", "daemon_socket_count",
                                  sock_count, "count", lauf_nr, ts))
            print(f"  daemon_socket_count: {sock_count}", flush=True)

            for datadir in STRANG3_DATADIRS.get(platform, []):
                try:
                    du_out = subprocess.run(
                        ["du", "-sb", datadir],
                        capture_output=True, text=True, timeout=30,
                    ).stdout
                    du_bytes = int(du_out.split()[0]) if du_out.strip() else 0
                except Exception as exc:
                    print(f"  [!] du {datadir}: {exc}", file=sys.stderr)
                    du_bytes = 0
                all_s3.append(_s3_row(platform, zustand_str, instanz_str,
                                      "du", f"datendir_size_bytes:{datadir}",
                                      du_bytes, "bytes", lauf_nr, ts))
                print(f"  datendir_size_bytes ({datadir}): {du_bytes}", flush=True)

            _write_s3_csv(all_s3, s3_output)

    except KeyboardInterrupt:
        completed = len({(r["plattform"], r["lauf_nummer"]) for r in all_s3})
        print(f"\n\n[!] Strang-3-Abbruch — {completed} abgeschlossene Läufe gespeichert.")
        if all_s3:
            _write_s3_csv(all_s3, s3_output)
        sys.exit(0)

    print_header("Strang 3 – Fertig")
    print(f"  CSV: {s3_output}  ({len(all_s3)} Zeilen)\n")


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  OPERATIONSDAUER-MESSUNG                                                    ║
# ╚══════════════════════════════════════════════════════════════════════════════╝
#
# Misst die Zeit, die der Manager braucht, um eine Operation zu ERFÜLLEN.
# Methode: t0 direkt vor dem CLI-Aufruf; danach Status pollen; t1 beim ersten
# Erreichen des Zielzustands. Dauer = t1 - t0.
# NICHT bis zur CLI-Rückkehr messen, NICHT /usr/bin/time verwenden.
#
# Implementiert: Incus und LXD (Container + VM). Proxmox-Operationen brauchen
# site-spezifische Templates/IDs und bleiben bewusst explizit konfigurationspflichtig.

# ── Polling-Helfer ─────────────────────────────────────────────────────────────

def _poll_until_true(check_fn, label: str, t0: float) -> float:
    """
    Ruft check_fn() im Abstand OPS_POLL_INTERVAL auf.
    t0 muss VOR dem Operationsaufruf gesetzt worden sein (time.monotonic()).
    Gibt Sekunden seit t0 bis zur ersten True-Rückgabe zurück.
    Wirft TimeoutError nach OPS_POLL_TIMEOUT Sekunden.
    """
    deadline = t0 + OPS_POLL_TIMEOUT
    while time.monotonic() < deadline:
        if check_fn():
            return time.monotonic() - t0
        time.sleep(OPS_POLL_INTERVAL)
    raise TimeoutError(f"Timeout nach {OPS_POLL_TIMEOUT}s warten auf: {label}")


def _ops_wait_cloud_init(platform: str, instance: str, gastform: str, label: str) -> None:
    """Wartet in der Vorbereitung auf cloud-init; Fehler bleiben nur Warnungen."""
    env = {"platform": platform, "instance": instance}
    if platform == "proxmox":
        env["guestform"] = gastform
        if gastform == "vm":
            env["ssh_host"] = OPS_PROXMOX_VM_SSH_HOST
            env["ssh_user"] = "root"
            env["ssh_insecure"] = True
            subprocess.run(["ip", "neigh", "flush", "to", OPS_PROXMOX_VM_SSH_HOST], check=False)

    print(f"  {label}: warte auf cloud-init …", flush=True)
    t0 = time.monotonic()
    max_attempts = 3 if platform == "proxmox" and gastform == "vm" else 1
    for attempt in range(1, max_attempts + 1):
        try:
            exec_in(env, "cloud-init", "status", "--wait", timeout=180)
            break
        except Exception as exc:
            detail = str(exc).splitlines()[0] if str(exc) else exc.__class__.__name__
            is_ssh_connection_error = any(
                marker in str(exc).lower()
                for marker in (
                    "connection refused",
                    "connection timed out",
                    "no route to host",
                    "operation timed out",
                    "connection reset",
                    "kex_exchange_identification",
                )
            )
            if attempt < max_attempts and is_ssh_connection_error:
                time.sleep(10)
                continue
            print(
                f"  [!] {label}: cloud-init nicht verfügbar oder nicht fertig "
                f"({detail}) — fahre fort.",
                file=sys.stderr,
                flush=True,
            )
            return
    dauer = round(time.monotonic() - t0)
    print(f"  {label}: warte auf cloud-init … done nach {dauer} s", flush=True)


# ── Incus: Statusabfragen ──────────────────────────────────────────────────────

def _incus_ops_status(instance: str) -> str:
    """STATUS der Instanz (Großbuchstaben), 'NOT_FOUND' oder 'ERROR'."""
    r = subprocess.run(
        ["incus", "list", instance, "--format=json"],
        capture_output=True, text=True, timeout=15,
    )
    if r.returncode != 0:
        return "ERROR"
    try:
        data = json.loads(r.stdout)
    except json.JSONDecodeError:
        return "ERROR"
    if not data:
        return "NOT_FOUND"
    return data[0]["status"].upper()


def _incus_ops_snapshot_exists(instance: str, snapshot: str) -> bool:
    """True wenn Snapshot existiert (incus snapshot list --format=json)."""
    r = subprocess.run(
        ["incus", "snapshot", "list", instance, "--format=json"],
        capture_output=True, text=True, timeout=15,
    )
    if r.returncode != 0:
        return False
    try:
        data = json.loads(r.stdout)
        return any(s.get("name") == snapshot for s in data)
    except (json.JSONDecodeError, AttributeError):
        return False


def _incus_ops_delete(instance: str) -> None:
    """Löscht Instanz erzwungen (inkl. Snapshots); no-op wenn nicht vorhanden."""
    if _incus_ops_status(instance) in ("NOT_FOUND", "ERROR"):
        return
    subprocess.run(
        ["incus", "delete", "--force", instance],
        capture_output=True, timeout=60,
    )


def _incus_ops_delete_snapshot(instance: str, snapshot: str) -> None:
    """Löscht Snapshot; no-op wenn nicht vorhanden."""
    if not _incus_ops_snapshot_exists(instance, snapshot):
        return
    subprocess.run(
        ["incus", "snapshot", "delete", instance, snapshot],
        capture_output=True, timeout=30,
    )


# ── LXD: Status / Cleanup ────────────────────────────────────────────────────

def _lxd_ops_status(instance: str) -> str:
    """STATUS der Instanz (Großbuchstaben), 'NOT_FOUND' oder 'ERROR'."""
    r = subprocess.run(
        ["lxc", "list", instance, "--format=json"],
        capture_output=True, text=True, timeout=15,
    )
    if r.returncode != 0:
        return "ERROR"
    try:
        data = json.loads(r.stdout)
    except json.JSONDecodeError:
        return "ERROR"
    if not data:
        return "NOT_FOUND"
    return data[0]["status"].upper()


def _lxd_ops_snapshot_exists(instance: str, snapshot: str) -> bool:
    r = subprocess.run(
        ["lxc", "info", instance],
        capture_output=True, text=True, timeout=30,
    )
    return r.returncode == 0 and snapshot in r.stdout


def _lxd_ops_delete(instance: str) -> None:
    if _lxd_ops_status(instance) in ("NOT_FOUND", "ERROR"):
        return
    subprocess.run(["lxc", "delete", "--force", instance], capture_output=True, timeout=60)


def _lxd_ops_delete_snapshot(instance: str, snapshot: str) -> None:
    if not _lxd_ops_snapshot_exists(instance, snapshot):
        return
    subprocess.run(["lxc", "delete", f"{instance}/{snapshot}"], capture_output=True, timeout=30)


# ── Incus: Einzeloperationen ───────────────────────────────────────────────────

def _ops_incus_anlegen(instance: str, image: str, vm_flag: list[str],
                       gastform: str, runs: int) -> list[dict]:
    """Anlegen: incus launch → RUNNING. Reset vor jedem Lauf: Instanz löschen."""
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  anlegen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _incus_ops_delete(instance)
        print(f"  anlegen – Lauf {lauf}/{runs}: incus launch …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["incus", "launch"] + vm_flag + [image, instance],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus launch fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _incus_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING", t0,
        )
        print(f"  anlegen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "anlegen", "plattform": "incus", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_incus_starten(instance: str, image: str, vm_flag: list[str],
                       gastform: str, runs: int) -> list[dict]:
    """Starten: incus init (nicht gemessen) → incus start → RUNNING.
    Reset vor jedem Lauf: Instanz löschen."""
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  starten – Lauf {lauf}/{runs}: Reset …", flush=True)
        _incus_ops_delete(instance)
        print(f"  starten – Lauf {lauf}/{runs}: Vorbereitung (incus init) …", flush=True)
        r = subprocess.run(
            ["incus", "init"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus init fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _incus_ops_status(instance) == "STOPPED",
            f"{instance} == STOPPED (init)", time.monotonic(),
        )
        print(f"  starten – Lauf {lauf}/{runs}: incus start …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["incus", "start", instance],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus start fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _incus_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING", t0,
        )
        print(f"  starten – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "starten", "plattform": "incus", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_incus_stoppen(instance: str, image: str, vm_flag: list[str],
                       gastform: str, runs: int) -> list[dict]:
    """Stoppen: incus launch (nicht gemessen) → incus stop → STOPPED.
    Reset vor jedem Lauf: Instanz löschen."""
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  stoppen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _incus_ops_delete(instance)
        print(f"  stoppen – Lauf {lauf}/{runs}: Vorbereitung (incus launch + RUNNING) …",
              flush=True)
        r = subprocess.run(
            ["incus", "launch"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus launch (Vorbereitung) fehlgeschlagen:\n"
                f"{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _incus_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING (Vorbereitung)", time.monotonic(),
        )
        if gastform == "vm":
            boot_t0 = time.monotonic()
            print(f"  stoppen – Lauf {lauf}/{runs}: warte auf Gast-Boot …", flush=True)
            while time.monotonic() - boot_t0 < 180:
                try:
                    boot = subprocess.run(
                        ["incus", "exec", instance, "--", "true"],
                        capture_output=True, timeout=3,
                    )
                    if boot.returncode == 0:
                        boot_dauer = round(time.monotonic() - boot_t0)
                        print(
                            f"  stoppen – Lauf {lauf}/{runs}: "
                            f"warte auf Gast-Boot … bereit nach {boot_dauer} s",
                            flush=True,
                        )
                        break
                except subprocess.TimeoutExpired:
                    pass
                time.sleep(3)
            else:
                print(
                    f"  [!] stoppen fehlgeschlagen: Lauf {lauf}/{runs}: "
                    "Timeout nach 180 s warten auf Gast-Boot",
                    file=sys.stderr,
                )
                continue
        _ops_wait_cloud_init("incus", instance, gastform, f"stoppen – Lauf {lauf}/{runs}")
        print(f"  stoppen – Lauf {lauf}/{runs}: incus stop …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["incus", "stop", instance],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus stop fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _incus_ops_status(instance) == "STOPPED",
            f"{instance} == STOPPED", t0,
        )
        print(f"  stoppen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "stoppen", "plattform": "incus", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_incus_loeschen(instance: str, image: str, vm_flag: list[str],
                        gastform: str, runs: int) -> list[dict]:
    """Loeschen: incus init (nicht gemessen) → incus delete → entfernt."""
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  loeschen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _incus_ops_delete(instance)
        print(f"  loeschen – Lauf {lauf}/{runs}: Vorbereitung (incus init) …", flush=True)
        r = subprocess.run(
            ["incus", "init"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus init (Vorbereitung) fehlgeschlagen:\n"
                f"{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _incus_ops_status(instance) == "STOPPED",
            f"{instance} == STOPPED (init)", time.monotonic(),
        )
        print(f"  loeschen – Lauf {lauf}/{runs}: incus delete …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["incus", "delete", instance],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus delete fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = time.monotonic() - t0
        _poll_until_true(
            lambda: _incus_ops_status(instance) == "NOT_FOUND",
            f"{instance} entfernt", time.monotonic(),
        )
        print(f"  loeschen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "loeschen", "plattform": "incus", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_incus_snapshot(instance: str, snapshot: str, image: str, vm_flag: list[str],
                        gastform: str, runs: int) -> list[dict]:
    """Snapshot: incus snapshot → Snapshot in incus info sichtbar.
    Reset vor jedem Lauf: nur Snapshot löschen, Instanz bleibt erhalten.
    Instanz wird einmalig zu Beginn vorbereitet (RUNNING), falls nicht vorhanden."""
    rows: list[dict] = []
    if _incus_ops_status(instance) != "RUNNING":
        print("  snapshot: Instanz nicht RUNNING — starte via incus launch …", flush=True)
        _incus_ops_delete(instance)
        r = subprocess.run(
            ["incus", "launch"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus launch (Vorbereitung Snapshot) fehlgeschlagen:\n"
                f"{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _incus_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING (Vorbereitung)", time.monotonic(),
        )
        _ops_wait_cloud_init("incus", instance, gastform, "snapshot")
    for lauf in range(1, runs + 1):
        print(f"  snapshot – Lauf {lauf}/{runs}: Reset (Snapshot löschen falls vorhanden) …",
              flush=True)
        _incus_ops_delete_snapshot(instance, snapshot)
        print(f"  snapshot – Lauf {lauf}/{runs}: incus snapshot …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["incus", "snapshot", "create", instance, snapshot],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"incus snapshot create fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _incus_ops_snapshot_exists(instance, snapshot),
            f"snapshot {snapshot} vorhanden", t0,
        )
        print(f"  snapshot – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "snapshot", "plattform": "incus", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


# ── LXD: Einzeloperationen ─────────────────────────────────────────────────────

def _ops_lxd_anlegen(instance: str, image: str, vm_flag: list[str],
                     gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  anlegen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _lxd_ops_delete(instance)
        print(f"  anlegen – Lauf {lauf}/{runs}: lxc launch …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["lxc", "launch"] + vm_flag + [image, instance],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc launch fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _lxd_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING", t0,
        )
        print(f"  anlegen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "anlegen", "plattform": "lxd", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_lxd_starten(instance: str, image: str, vm_flag: list[str],
                     gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  starten – Lauf {lauf}/{runs}: Reset …", flush=True)
        _lxd_ops_delete(instance)
        print(f"  starten – Lauf {lauf}/{runs}: Vorbereitung (lxc init) …", flush=True)
        r = subprocess.run(
            ["lxc", "init"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc init fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _lxd_ops_status(instance) == "STOPPED",
            f"{instance} == STOPPED (init)", time.monotonic(),
        )
        print(f"  starten – Lauf {lauf}/{runs}: lxc start …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(["lxc", "start", instance], capture_output=True, timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc start fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _lxd_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING", t0,
        )
        print(f"  starten – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "starten", "plattform": "lxd", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_lxd_stoppen(instance: str, image: str, vm_flag: list[str],
                     gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  stoppen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _lxd_ops_delete(instance)
        print(f"  stoppen – Lauf {lauf}/{runs}: Vorbereitung (lxc launch + RUNNING) …",
              flush=True)
        r = subprocess.run(
            ["lxc", "launch"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc launch (Vorbereitung) fehlgeschlagen:\n"
                f"{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _lxd_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING (Vorbereitung)", time.monotonic(),
        )
        if gastform == "vm":
            boot_t0 = time.monotonic()
            print(f"  stoppen – Lauf {lauf}/{runs}: warte auf Gast-Boot …", flush=True)
            while time.monotonic() - boot_t0 < 180:
                try:
                    boot = subprocess.run(
                        ["lxc", "exec", instance, "--", "true"],
                        capture_output=True, timeout=3,
                    )
                    if boot.returncode == 0:
                        boot_dauer = round(time.monotonic() - boot_t0)
                        print(
                            f"  stoppen – Lauf {lauf}/{runs}: "
                            f"warte auf Gast-Boot … bereit nach {boot_dauer} s",
                            flush=True,
                        )
                        break
                except subprocess.TimeoutExpired:
                    pass
                time.sleep(3)
            else:
                print(
                    f"  [!] stoppen fehlgeschlagen: Lauf {lauf}/{runs}: "
                    "Timeout nach 180 s warten auf Gast-Boot",
                    file=sys.stderr,
                )
                continue
        _ops_wait_cloud_init("lxd", instance, gastform, f"stoppen – Lauf {lauf}/{runs}")
        print(f"  stoppen – Lauf {lauf}/{runs}: lxc stop …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(["lxc", "stop", instance], capture_output=True, timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc stop fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _lxd_ops_status(instance) == "STOPPED",
            f"{instance} == STOPPED", t0,
        )
        print(f"  stoppen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "stoppen", "plattform": "lxd", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_lxd_loeschen(instance: str, image: str, vm_flag: list[str],
                      gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    for lauf in range(1, runs + 1):
        print(f"  loeschen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _lxd_ops_delete(instance)
        print(f"  loeschen – Lauf {lauf}/{runs}: Vorbereitung (lxc init) …", flush=True)
        r = subprocess.run(
            ["lxc", "init"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc init (Vorbereitung) fehlgeschlagen:\n"
                f"{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _lxd_ops_status(instance) == "STOPPED",
            f"{instance} == STOPPED (init)", time.monotonic(),
        )
        print(f"  loeschen – Lauf {lauf}/{runs}: lxc delete …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["lxc", "delete", instance],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc delete fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = time.monotonic() - t0
        _poll_until_true(
            lambda: _lxd_ops_status(instance) == "NOT_FOUND",
            f"{instance} entfernt", time.monotonic(),
        )
        print(f"  loeschen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "loeschen", "plattform": "lxd", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_lxd_snapshot(instance: str, snapshot: str, image: str, vm_flag: list[str],
                      gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    if _lxd_ops_status(instance) != "RUNNING":
        print("  snapshot: Instanz nicht RUNNING — starte via lxc launch …", flush=True)
        _lxd_ops_delete(instance)
        r = subprocess.run(
            ["lxc", "launch"] + vm_flag + [image, instance],
            capture_output=True, timeout=120,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc launch (Vorbereitung Snapshot) fehlgeschlagen:\n"
                f"{r.stderr.decode(errors='replace').strip()}"
            )
        _poll_until_true(
            lambda: _lxd_ops_status(instance) == "RUNNING",
            f"{instance} == RUNNING (Vorbereitung)", time.monotonic(),
        )
        _ops_wait_cloud_init("lxd", instance, gastform, "snapshot")
    for lauf in range(1, runs + 1):
        print(f"  snapshot – Lauf {lauf}/{runs}: Reset (Snapshot löschen falls vorhanden) …",
              flush=True)
        _lxd_ops_delete_snapshot(instance, snapshot)
        print(f"  snapshot – Lauf {lauf}/{runs}: lxc snapshot …", flush=True)
        t0 = time.monotonic()
        r = subprocess.run(
            ["lxc", "snapshot", instance, snapshot],
            capture_output=True, timeout=OPS_POLL_TIMEOUT,
        )
        if r.returncode != 0:
            raise RuntimeError(
                f"lxc snapshot fehlgeschlagen:\n{r.stderr.decode(errors='replace').strip()}"
            )
        dauer = _poll_until_true(
            lambda: _lxd_ops_snapshot_exists(instance, snapshot),
            f"snapshot {snapshot} vorhanden", t0,
        )
        print(f"  snapshot – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "snapshot", "plattform": "lxd", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


# ── Proxmox: Einzeloperationen ────────────────────────────────────────────────

def _proxmox_tool(gastform: str) -> str:
    return "qm" if gastform == "vm" else "pct"


def _proxmox_tmp_id(gastform: str) -> str:
    return OPS_PROXMOX_TMP_VMID if gastform == "vm" else OPS_PROXMOX_TMP_CTID


def _proxmox_template_id(gastform: str) -> str:
    template = OPS_PROXMOX_TEMPLATE_VMID if gastform == "vm" else OPS_PROXMOX_TEMPLATE_CTID
    if not template:
        raise RuntimeError(
            f"Proxmox-{gastform}: Template-ID fehlt. "
            "OPS_PROXMOX_TEMPLATE_VMID bzw. OPS_PROXMOX_TEMPLATE_CTID setzen."
        )
    return template


def _proxmox_run(args: list[str], timeout: int = 120) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    except FileNotFoundError as exc:
        raise RuntimeError(f"Proxmox-CLI nicht gefunden: {args[0]}") from exc


def _proxmox_ops_status(vmid: str, gastform: str) -> str:
    tool = _proxmox_tool(gastform)
    r = _proxmox_run([tool, "status", vmid], timeout=15)
    if r.returncode != 0:
        return "NOT_FOUND"
    m = re.search(r"status:\s+(\w+)", r.stdout, re.IGNORECASE)
    return m.group(1).upper() if m else "ERROR"


def _proxmox_ops_snapshot_exists(vmid: str, snapshot: str, gastform: str) -> bool:
    tool = _proxmox_tool(gastform)
    r = _proxmox_run([tool, "listsnapshot", vmid], timeout=30)
    return r.returncode == 0 and snapshot in r.stdout


def _proxmox_ops_delete_snapshot(vmid: str, snapshot: str, gastform: str) -> None:
    if not _proxmox_ops_snapshot_exists(vmid, snapshot, gastform):
        return
    tool = _proxmox_tool(gastform)
    _proxmox_run([tool, "delsnapshot", vmid, snapshot], timeout=120)


def _proxmox_ops_delete(vmid: str, gastform: str) -> None:
    if _proxmox_ops_status(vmid, gastform) == "NOT_FOUND":
        return
    tool = _proxmox_tool(gastform)
    if _proxmox_ops_status(vmid, gastform) == "RUNNING":
        _proxmox_run([tool, "stop", vmid], timeout=OPS_POLL_TIMEOUT)
        _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "STOPPED",
            f"{vmid} == STOPPED (Cleanup)", time.monotonic(),
        )
    cmd = [tool, "destroy", vmid]
    if gastform == "vm":
        cmd += ["--purge", "1"]
    else:
        cmd += ["--force", "1"]
    _proxmox_run(cmd, timeout=120)


def _proxmox_ops_clone(vmid: str, gastform: str) -> None:
    tool = _proxmox_tool(gastform)
    template = _proxmox_template_id(gastform)
    cmd = [tool, "clone", template, vmid, "--full", "1", "--storage", PROXMOX_STORAGE]
    cmd += (
        ["--name", OPS_PROXMOX_NAME]
        if gastform == "vm" else ["--hostname", OPS_PROXMOX_NAME]
    )
    r = _proxmox_run(cmd, timeout=OPS_POLL_TIMEOUT)
    if r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} fehlgeschlagen:\n{r.stderr.strip()}")


def _ops_proxmox_anlegen(vmid: str, gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    tool = _proxmox_tool(gastform)
    for lauf in range(1, runs + 1):
        print(f"  anlegen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _proxmox_ops_delete(vmid, gastform)
        print(f"  anlegen – Lauf {lauf}/{runs}: {tool} clone + start …", flush=True)
        t0 = time.monotonic()
        _proxmox_ops_clone(vmid, gastform)
        r = _proxmox_run([tool, "start", vmid], timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(f"{tool} start fehlgeschlagen:\n{r.stderr.strip()}")
        dauer = _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "RUNNING",
            f"{vmid} == RUNNING", t0,
        )
        print(f"  anlegen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "anlegen", "plattform": "proxmox", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_proxmox_starten(vmid: str, gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    tool = _proxmox_tool(gastform)
    for lauf in range(1, runs + 1):
        print(f"  starten – Lauf {lauf}/{runs}: Reset …", flush=True)
        _proxmox_ops_delete(vmid, gastform)
        print(f"  starten – Lauf {lauf}/{runs}: Vorbereitung ({tool} clone) …", flush=True)
        _proxmox_ops_clone(vmid, gastform)
        _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "STOPPED",
            f"{vmid} == STOPPED (clone)", time.monotonic(),
        )
        print(f"  starten – Lauf {lauf}/{runs}: {tool} start …", flush=True)
        t0 = time.monotonic()
        r = _proxmox_run([tool, "start", vmid], timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(f"{tool} start fehlgeschlagen:\n{r.stderr.strip()}")
        dauer = _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "RUNNING",
            f"{vmid} == RUNNING", t0,
        )
        print(f"  starten – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "starten", "plattform": "proxmox", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_proxmox_stoppen(vmid: str, gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    tool = _proxmox_tool(gastform)
    for lauf in range(1, runs + 1):
        print(f"  stoppen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _proxmox_ops_delete(vmid, gastform)
        print(f"  stoppen – Lauf {lauf}/{runs}: Vorbereitung ({tool} clone + start) …",
              flush=True)
        _proxmox_ops_clone(vmid, gastform)
        r = _proxmox_run([tool, "start", vmid], timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(f"{tool} start (Vorbereitung) fehlgeschlagen:\n{r.stderr.strip()}")
        _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "RUNNING",
            f"{vmid} == RUNNING (Vorbereitung)", time.monotonic(),
        )
        stop_action = "shutdown" if gastform == "vm" else "stop"
        if gastform == "vm":
            print(f"  stoppen – Lauf {lauf}/{runs}: warte auf Gast-Boot …", flush=True)
            # Kein qemu-guest-agent im Ops-Setup vorausgesetzt; diese Wartezeit liegt vor t0.
            time.sleep(60)
            print(
                f"  stoppen – Lauf {lauf}/{runs}: "
                "warte auf Gast-Boot … bereit nach 60 s",
                flush=True,
            )
        _ops_wait_cloud_init("proxmox", vmid, gastform, f"stoppen – Lauf {lauf}/{runs}")
        print(f"  stoppen – Lauf {lauf}/{runs}: {tool} {stop_action} …", flush=True)
        t0 = time.monotonic()
        r = _proxmox_run([tool, stop_action, vmid], timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(f"{tool} {stop_action} fehlgeschlagen:\n{r.stderr.strip()}")
        dauer = _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "STOPPED",
            f"{vmid} == STOPPED", t0,
        )
        print(f"  stoppen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "stoppen", "plattform": "proxmox", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_proxmox_loeschen(vmid: str, gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    tool = _proxmox_tool(gastform)
    for lauf in range(1, runs + 1):
        print(f"  loeschen – Lauf {lauf}/{runs}: Reset …", flush=True)
        _proxmox_ops_delete(vmid, gastform)
        print(f"  loeschen – Lauf {lauf}/{runs}: Vorbereitung ({tool} clone) …", flush=True)
        _proxmox_ops_clone(vmid, gastform)
        _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "STOPPED",
            f"{vmid} == STOPPED (clone)", time.monotonic(),
        )
        print(f"  loeschen – Lauf {lauf}/{runs}: {tool} destroy …", flush=True)
        t0 = time.monotonic()
        r = _proxmox_run([tool, "destroy", vmid], timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(f"{tool} destroy fehlgeschlagen:\n{r.stderr.strip()}")
        dauer = time.monotonic() - t0
        _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "NOT_FOUND",
            f"{vmid} entfernt", time.monotonic(),
        )
        print(f"  loeschen – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "loeschen", "plattform": "proxmox", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


def _ops_proxmox_snapshot(vmid: str, snapshot: str, gastform: str, runs: int) -> list[dict]:
    rows: list[dict] = []
    tool = _proxmox_tool(gastform)
    if _proxmox_ops_status(vmid, gastform) != "RUNNING":
        print(f"  snapshot: Gast nicht RUNNING — starte via {tool} clone + start …", flush=True)
        _proxmox_ops_delete(vmid, gastform)
        _proxmox_ops_clone(vmid, gastform)
        r = _proxmox_run([tool, "start", vmid], timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(f"{tool} start (Snapshot-Vorbereitung) fehlgeschlagen:\n{r.stderr.strip()}")
        _poll_until_true(
            lambda: _proxmox_ops_status(vmid, gastform) == "RUNNING",
            f"{vmid} == RUNNING (Snapshot-Vorbereitung)", time.monotonic(),
        )
        _ops_wait_cloud_init("proxmox", vmid, gastform, "snapshot")
    for lauf in range(1, runs + 1):
        print(f"  snapshot – Lauf {lauf}/{runs}: Reset (Snapshot löschen falls vorhanden) …",
              flush=True)
        _proxmox_ops_delete_snapshot(vmid, snapshot, gastform)
        print(f"  snapshot – Lauf {lauf}/{runs}: {tool} snapshot …", flush=True)
        t0 = time.monotonic()
        r = _proxmox_run([tool, "snapshot", vmid, snapshot], timeout=OPS_POLL_TIMEOUT)
        if r.returncode != 0:
            raise RuntimeError(f"{tool} snapshot fehlgeschlagen:\n{r.stderr.strip()}")
        dauer = _poll_until_true(
            lambda: _proxmox_ops_snapshot_exists(vmid, snapshot, gastform),
            f"snapshot {snapshot} vorhanden", t0,
        )
        print(f"  snapshot – Lauf {lauf}/{runs}: {dauer:.3f}s", flush=True)
        rows.append({
            "operation": "snapshot", "plattform": "proxmox", "gastform": gastform,
            "lauf_nr": lauf, "dauer_sekunden": round(dauer, 3),
        })
    return rows


# ── Summenbericht (Konsole) ────────────────────────────────────────────────────

def _ops_print_summary(rows: list[dict]) -> None:
    print("\n  Zusammenfassung Operationsdauer (Konsole — nicht in CSV):")
    by_op: dict[str, list[float]] = {}
    for r in rows:
        by_op.setdefault(r["operation"], []).append(float(r["dauer_sekunden"]))
    for op, vals in sorted(by_op.items()):
        med = statistics.median(vals)
        print(
            f"    {op:10s}: Median {med:.3f}s  "
            f"Min {min(vals):.3f}s  Max {max(vals):.3f}s  (n={len(vals)})"
        )


# ── CSV-Ausgabe ────────────────────────────────────────────────────────────────

def _ops_write_csv(rows: list[dict], path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=OPS_FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"  → Ops-CSV: {path}  ({len(rows)} Zeilen)", flush=True)


# ── Hauptfunktion ──────────────────────────────────────────────────────────────

def run_ops_dauer(args) -> None:
    """Operationsdauer-Messung: Anlegen, Starten, Stoppen, Loeschen, Snapshot."""
    platform = args.plattform
    if not platform:
        print("[!] --ops-dauer erfordert --plattform {incus|lxd|proxmox}.", file=sys.stderr)
        sys.exit(1)
    if platform not in STRANG3_PLATFORMS:
        print(f"[!] Unbekannte Plattform '{platform}'. Gültig: {STRANG3_PLATFORMS}.",
              file=sys.stderr)
        sys.exit(1)

    gastform = args.gastform
    runs     = args.ops_runs
    ops_filter = None
    if args.ops:
        valid_ops = {"anlegen", "starten", "stoppen", "loeschen", "snapshot"}
        ops_filter = {op.strip() for op in args.ops.split(",") if op.strip()}
        if not ops_filter:
            raise SystemExit("--ops: keine Operation angegeben")
        unknown_ops = ops_filter - valid_ops
        if unknown_ops:
            raise SystemExit(
                f"--ops: unbekannte Operation(en): {', '.join(sorted(unknown_ops))}. "
                f"Gültig: {', '.join(sorted(valid_ops))}"
            )

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    ts_file = datetime.datetime.now().strftime("%Y-%m-%d_%H%M%S")
    output  = args.output or str(
        RESULTS_DIR / f"ops_dauer_{platform}_{gastform}_{ts_file}.csv"
    )

    print(f"\nOperationsdauer-Messung")
    print(f"Plattform  : {platform}")
    print(f"Gastform   : {gastform}")
    print(f"Läufe      : {runs}  je Operation")
    print(f"Ausgabe    : {output}")

    all_ops: list[dict] = []

    try:
        if platform == "incus":
            vm_flag  = ["--vm"] if gastform == "vm" else []
            instance = OPS_INCUS_INSTANCE
            image    = OPS_INCUS_VM_IMAGE if gastform == "vm" else OPS_INCUS_IMAGE
            snapshot = OPS_INCUS_SNAPSHOT

            ops = [
                ("anlegen",
                 lambda: _ops_incus_anlegen(instance, image, vm_flag, gastform, runs)),
                ("starten",
                 lambda: _ops_incus_starten(instance, image, vm_flag, gastform, runs)),
                ("stoppen",
                 lambda: _ops_incus_stoppen(instance, image, vm_flag, gastform, runs)),
                ("loeschen",
                 lambda: _ops_incus_loeschen(instance, image, vm_flag, gastform, runs)),
                ("snapshot",
                 lambda: _ops_incus_snapshot(instance, snapshot, image, vm_flag, gastform, runs)),
            ]
            if ops_filter is not None:
                ops = [(op_name, op_fn) for op_name, op_fn in ops if op_name in ops_filter]

            for op_name, op_fn in ops:
                print_header(f"Incus – {gastform} – {op_name}")
                if gastform == "vm" and op_name == "snapshot":
                    print(
                        "  snapshot übersprungen: Incus-VM-Snapshot auf dir-Pool "
                        "nicht verfügbar (dd direct I/O: Invalid input).",
                        flush=True,
                    )
                    continue
                try:
                    new_rows = op_fn()
                    all_ops.extend(new_rows)
                    _ops_write_csv(all_ops, output)
                except Exception as exc:
                    print(f"  [!] {op_name} fehlgeschlagen: {exc}", file=sys.stderr)
                finally:
                    _incus_ops_delete(instance)

        elif platform == "lxd":
            vm_flag  = ["--vm"] if gastform == "vm" else []
            instance = OPS_LXD_INSTANCE
            image    = OPS_LXD_VM_IMAGE if gastform == "vm" else OPS_LXD_IMAGE
            snapshot = OPS_LXD_SNAPSHOT

            ops = [
                ("anlegen",
                 lambda: _ops_lxd_anlegen(instance, image, vm_flag, gastform, runs)),
                ("starten",
                 lambda: _ops_lxd_starten(instance, image, vm_flag, gastform, runs)),
                ("stoppen",
                 lambda: _ops_lxd_stoppen(instance, image, vm_flag, gastform, runs)),
                ("loeschen",
                 lambda: _ops_lxd_loeschen(instance, image, vm_flag, gastform, runs)),
                ("snapshot",
                 lambda: _ops_lxd_snapshot(instance, snapshot, image, vm_flag, gastform, runs)),
            ]
            if ops_filter is not None:
                ops = [(op_name, op_fn) for op_name, op_fn in ops if op_name in ops_filter]

            for op_name, op_fn in ops:
                print_header(f"LXD – {gastform} – {op_name}")
                try:
                    new_rows = op_fn()
                    all_ops.extend(new_rows)
                    _ops_write_csv(all_ops, output)
                except Exception as exc:
                    print(f"  [!] {op_name} fehlgeschlagen: {exc}", file=sys.stderr)
                finally:
                    _lxd_ops_delete(instance)

        elif platform == "proxmox":
            tool = _proxmox_tool(gastform)
            if shutil.which(tool) is None:
                print(f"[!] Proxmox-CLI nicht gefunden: {tool}", file=sys.stderr)
                sys.exit(1)
            try:
                _proxmox_template_id(gastform)
            except RuntimeError as exc:
                print(f"[!] {exc}", file=sys.stderr)
                sys.exit(1)

            instance = _proxmox_tmp_id(gastform)
            snapshot = OPS_PROXMOX_SNAPSHOT

            ops = [
                ("anlegen",
                 lambda: _ops_proxmox_anlegen(instance, gastform, runs)),
                ("starten",
                 lambda: _ops_proxmox_starten(instance, gastform, runs)),
                ("stoppen",
                 lambda: _ops_proxmox_stoppen(instance, gastform, runs)),
                ("loeschen",
                 lambda: _ops_proxmox_loeschen(instance, gastform, runs)),
                ("snapshot",
                 lambda: _ops_proxmox_snapshot(instance, snapshot, gastform, runs)),
            ]
            if ops_filter is not None:
                ops = [(op_name, op_fn) for op_name, op_fn in ops if op_name in ops_filter]

            for op_name, op_fn in ops:
                print_header(f"Proxmox – {gastform} – {op_name}")
                try:
                    new_rows = op_fn()
                    all_ops.extend(new_rows)
                    _ops_write_csv(all_ops, output)
                except Exception as exc:
                    print(f"  [!] {op_name} fehlgeschlagen: {exc}", file=sys.stderr)
                finally:
                    try:
                        _proxmox_ops_delete(instance, gastform)
                    except Exception as cleanup_exc:
                        print(f"  [!] Proxmox-Cleanup fehlgeschlagen: {cleanup_exc}",
                              file=sys.stderr)
        else:
            raise ValueError(f"Unbekannte Plattform: {platform!r}")

    except KeyboardInterrupt:
        print(f"\n\n[!] Operationsdauer-Abbruch — {len(all_ops)} Messungen gespeichert.")
        if all_ops:
            _ops_write_csv(all_ops, output)
        sys.exit(0)

    print_header("Operationsdauer – Fertig")
    if all_ops:
        _ops_print_summary(all_ops)
    print(f"  CSV: {output}  ({len(all_ops)} Zeilen)\n")


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║  ORCHESTRATOR                                                              ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

TOOLS = [
    ("sysbench", run_sysbench),
    ("stream",   run_stream),
    ("fio",      run_fio),
    ("iperf3",   run_iperf3),
]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Multi-Plattform Benchmark-Orchestrator (Incus / LXD / Proxmox)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--only",       default=None, help="Nur diese Umgebung messen (Name aus ENVIRONMENTS)")
    parser.add_argument("--runs",       type=int,     default=DEFAULT_RUNS,     help="Anzahl Durchläufe")
    parser.add_argument("--cooldown",   type=int,     default=DEFAULT_COOLDOWN, help="Abkühlzeit in Sekunden")
    parser.add_argument("--output",     default=None,                           help="CSV-Ausgabedatei (übersteuert automatischen Namen)")
    parser.add_argument("--skip-check",   action="store_true",                     help="Tool-Prüfung überspringen")
    parser.add_argument("--strang3",      action="store_true",                     help="Strang 3: Eigenverbrauch der Verwaltungsdienste (getrennt von Strang 1+2)")
    parser.add_argument("--strang3-runs", type=int, default=STRANG3_RUNS,          help="Anzahl Wiederholungen für Strang 3")
    parser.add_argument("--tools", default=None,
                        help="Kommagetrennte Werkzeugliste, nur diese messen (z.B. 'iperf3'). Default: alle")
    parser.add_argument("--plattform",    default=None,                             help="Plattform für Strang 3: incus | lxd | proxmox (Pflicht bei --strang3)")
    parser.add_argument("--zustand",      choices=["grundverbrauch", "idle_instanz"], default="grundverbrauch",
                        help="Strang-3-Zustand: grundverbrauch (ohne Instanz, Standard) | idle_instanz (mit untätiger Instanz)")
    parser.add_argument("--ops-dauer",  action="store_true",
                        help="Operationsdauer-Messung: Anlegen/Starten/Stoppen/Loeschen/Snapshot (erfordert --plattform)")
    parser.add_argument("--ops-runs",   type=int, default=OPS_DEFAULT_RUNS,
                        help="Wiederholungen je Operation für --ops-dauer")
    parser.add_argument("--ops", "--ops-filter", dest="ops", default=None,
                        help="Nur diese Ops-Dauer-Operation(en), kommagetrennt: anlegen,starten,stoppen,loeschen,snapshot")
    parser.add_argument("--gastform",   choices=["container", "vm"], default="container",
                        help="Gastform für --ops-dauer: container | vm")
    args = parser.parse_args()

    if args.strang3:
        run_strang3(args)
        return

    if args.ops_dauer:
        run_ops_dauer(args)
        return

    if args.tools:
        gewuenscht = {t.strip() for t in args.tools.split(",")}
        aktive_tools = [(n, f) for n, f in TOOLS if n in gewuenscht]
        if not aktive_tools:
            raise SystemExit(f"--tools: keine gueltigen Werkzeuge in {args.tools!r}")
    else:
        aktive_tools = TOOLS

    if args.output is not None:
        output = args.output
    else:
        RESULTS_DIR.mkdir(parents=True, exist_ok=True)
        ts     = datetime.datetime.now().strftime("%Y-%m-%d_%H%M%S")
        prefix = f"{KAMPAGNE}_" if KAMPAGNE else "benchmark_"
        output = str(RESULTS_DIR / f"{prefix}{ts}.csv")

    envs = ENVIRONMENTS
    if args.only:
        envs = [e for e in ENVIRONMENTS if e["name"] == args.only]
        if not envs:
            print(f"[!] Keine Umgebung {args.only!r} in ENVIRONMENTS.", file=sys.stderr)
            sys.exit(1)

    print(f"\nUmgebungen : {[e['name'] for e in envs]}")
    print(f"iperf3     : {IPERF3_MODE}")
    print(f"Durchläufe : {args.runs}")
    print(f"Abkühlung  : {args.cooldown}s")
    print(f"Ausgabe    : {output}")

    if not args.skip_check:
        print("\nPrüfe Tool-Verfügbarkeit …")
        if not all([check_env(e) for e in envs]):
            sys.exit(1)

    # Sicherheits-Timeout für stress-ng: großzügiges Sicherheitsnetz, damit kein
    # Worker ewig läuft, falls der finally-Block je nicht greift. Wird im
    # Normalbetrieb nie erreicht.
    per_run_s = (
        TOOL_PARAMS["sysbench"]["time"] + 30
        + 120                                       # STREAM (konservativ)
        + 2 * (TOOL_PARAMS["fio"]["runtime"] + 60)  # fio: seq + rand
        + TOOL_PARAMS["iperf3"]["duration"] + 30
    )
    stress_safety_timeout = (
        args.runs * per_run_s
        + max(0, args.runs - 1) * args.cooldown
        + 300
    )

    LASTSTUFEN = [0, 25, 50, 100]

    all_rows: list[dict] = []

    try:
        for env in envs:
            print_header(f"Umgebung: {env['name']}")

            ncores = int(exec_in(env, "nproc", timeout=10).strip())
            print(f"  [{env['name']}] Kernzahl: {ncores}", flush=True)

            workers_map = {
                0:   0,
                25:  ncores // 4,
                50:  ncores // 2,
                100: ncores,
            }

            # Leerlauf-Sockel einmalig pro Umgebung erfassen — VOR der Laststufen-Schleife,
            # kein stress-ng, kein Benchmark aktiv. CSV-Marker: lauf_nummer=0, laststufe=0.
            print_header(f"Leerlauf-Sockel: {env['name']}")
            print("  Host-Grundlast 10 s messen …", flush=True)
            sockel_metrics = _measure_host_baseline(
                duration=10,
                active_platform=env["platform"],
            )
            ts_sockel = datetime.datetime.now().isoformat(timespec="seconds")
            sockel_rows = metrics_to_rows(env["name"], 0, 0, ts_sockel, sockel_metrics)
            all_rows.extend(sockel_rows)
            print(f"  Sockel: {len(sockel_rows)} Metrik(en) → lauf_nummer=0, laststufe=0",
                  flush=True)
            write_csv(all_rows, output)

            for laststufe in LASTSTUFEN:
                workers = workers_map[laststufe]
                print_header(f"{env['name']} – Laststufe {laststufe}% ({workers} Worker)")

                stress_pid: str | None = None

                if workers > 0:
                    if env["platform"] == "proxmox":
                        # pct exec reisst Hintergrundprozesse beim Sitzungsende mit.
                        # systemd-run --unit (OHNE Scope-Modus) startet stress-ng als echten
                        # transienten Service unter dem Container-systemd (PID 1); dieser
                        # ueberlebt das Ende der pct-exec-Sitzung. Der Scope-Modus wuerde dagegen
                        # an die aufrufende Sitzung gebunden und mit ihr sterben.
                        # reset-failed vorab, damit ein Unit-Name aus einem frueheren
                        # Lauf keinen Namenskonflikt verursacht.
                        exec_in(
                            env, "bash", "-c",
                            "systemctl reset-failed bench-stress-ng.service 2>/dev/null || true",
                            timeout=10,
                        )
                        exec_in(
                            env, "bash", "-c",
                            f"systemd-run --unit=bench-stress-ng --property=Type=simple"
                            f" stress-ng --cpu {workers} --timeout {stress_safety_timeout}s",
                            timeout=15,
                        )
                        stress_pid = "bench-stress-ng.service"
                    else:
                        out = exec_in(
                            env, "bash", "-c",
                            f"setsid nohup stress-ng --cpu {workers} --timeout {stress_safety_timeout}s"
                            f" < /dev/null > /dev/null 2>&1 & echo $!",
                            timeout=15,
                        )
                        stress_pid = out.strip()
                    print(f"  stress-ng gestartet (Handle {stress_pid}, {workers} Worker, "
                          f"Safety-Timeout {stress_safety_timeout}s)", flush=True)

                    print("  Ramp-up: 3s …", flush=True)
                    time.sleep(3)

                    if env["platform"] == "proxmox":
                        verify_cmd = "systemctl is-active bench-stress-ng.service > /dev/null"
                    else:
                        verify_cmd = "pgrep -x stress-ng > /dev/null"
                    try:
                        exec_in(env, "bash", "-c", verify_cmd, timeout=10)
                    except RuntimeError:
                        raise RuntimeError(
                            f"stress-ng (Handle {stress_pid}) nach Ramp-up nicht mehr aktiv. "
                            f"Laststufe {laststufe}% kann nicht verifiziert werden — "
                            f"Abbruch dieser Laststufe."
                        )
                    print(f"  Lastverifikation: stress-ng läuft (Handle {stress_pid}). ✓",
                          flush=True)

                try:
                    for run_idx in range(1, args.runs + 1):
                        print_header(
                            f"{env['name']} | Last {laststufe}% – Durchlauf {run_idx} / {args.runs}"
                        )
                        timestamp = datetime.datetime.now().isoformat(timespec="seconds")
                        run_metrics: dict = {}

                        for tool_name, tool_fn in aktive_tools:
                            print(f"\n  [{tool_name}]", flush=True)
                            mon_procs: dict = {}
                            try:
                                # Host-Monitor starten (lokal, nicht via exec_in)
                                try:
                                    mon_procs = _start_host_monitor(interval=1)
                                except Exception as mon_exc:
                                    print(f"    [!] Host-Monitor Start: {mon_exc}",
                                          file=sys.stderr)

                                metrics = tool_fn(env)
                                run_metrics.update(metrics)
                                for k, v in metrics.items():
                                    print(f"    {k}: {v:.3f}")

                                # Host-Monitor stoppen und parsen
                                if mon_procs:
                                    mpstat_out, iostat_out = _stop_host_monitor(mon_procs)
                                    mon_procs = {}  # geleert → finally ist no-op
                                    if mpstat_out:
                                        try:
                                            run_metrics.update(
                                                _parse_mpstat(mpstat_out, tool_name))
                                        except Exception as pe:
                                            print(f"    [!] mpstat-Parsing: {pe}",
                                                  file=sys.stderr)
                                    if iostat_out:
                                        try:
                                            run_metrics.update(
                                                _parse_iostat(
                                                    iostat_out, tool_name, env["platform"]))
                                        except Exception as pe:
                                            print(f"    [!] iostat-Parsing: {pe}",
                                                  file=sys.stderr)
                                run_metrics.update(_read_meminfo(tool_name))

                            except Exception as exc:
                                print(f"    FEHLER: {exc}", file=sys.stderr)
                            finally:
                                _kill_monitor_procs(mon_procs)  # no-op wenn leer

                        all_rows.extend(
                            metrics_to_rows(env["name"], laststufe, run_idx, timestamp, run_metrics)
                        )
                        write_csv(all_rows, output)

                        if run_idx >= 2:
                            print_median_console(all_rows, env["name"], laststufe)

                        if run_idx < args.runs:
                            print(f"\n  Abkühlung: {args.cooldown}s …", flush=True)
                            time.sleep(args.cooldown)

                finally:
                    if stress_pid:
                        print(f"\n  Beende stress-ng (Handle {stress_pid}) …", flush=True)
                        if env["platform"] == "proxmox":
                            stop_cmd = "systemctl stop bench-stress-ng.service 2>/dev/null || true"
                        else:
                            stop_cmd = "pkill -x stress-ng || [ $? -eq 1 ]"
                        try:
                            exec_in(env, "bash", "-c", stop_cmd, timeout=10)
                            print(f"  stress-ng (Handle {stress_pid}) beendet. ✓", flush=True)
                        except Exception as stop_exc:
                            print(
                                f"  [!] stress-ng (Handle {stress_pid}) Beenden fehlgeschlagen: {stop_exc}",
                                file=sys.stderr,
                            )

    except KeyboardInterrupt:
        completed = len({(r["umgebung"], r["laststufe"], r["lauf_nummer"]) for r in all_rows})
        print(f"\n\n[!] Abbruch — {completed} abgeschlossene Durchläufe gespeichert.")
        if all_rows:
            write_csv(all_rows, output)
        sys.exit(0)

    laststufen_str = "/".join(str(ls) for ls in LASTSTUFEN)
    print_header("Fertig")
    print(f"  CSV: {output}  ({len(all_rows)} Zeilen)")
    print(f"  Laststufen: {laststufen_str}%\n")


if __name__ == "__main__":
    main()
