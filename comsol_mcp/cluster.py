"""Cluster-Erweiterung: COMSOL-Batchjobs auf einem Slurm-HPC-Cluster (z. B. KIT SCC).

Die lokalen Tools in server.py bleiben unverändert. Dieses Modul hängt nur
zusätzliche Tools an denselben MCP-Server an:

    comsol_cluster_config   Einstellungen anzeigen/ändern (cluster.json)
    comsol_cluster_check    SSH-Verbindung, Slurm und COMSOL-Modul prüfen
    comsol_cluster_submit   .mph hochladen und `comsol batch` per sbatch starten
    comsol_cluster_status   Jobstatus (squeue/sacct) und Ende des Batch-Logs
    comsol_cluster_fetch    Ergebnisse (out.mph, Logs) zurückholen
    comsol_cluster_cancel   Job abbrechen

Ablauf: lokal modellieren -> comsol_save -> comsol_cluster_submit ->
comsol_cluster_status -> comsol_cluster_fetch -> comsol_open auf das
zurückgeholte out.mph -> comsol_eval/comsol_plot wie gewohnt.

Verbindung: es wird das System-`ssh`/`scp` (unter Windows: OpenSSH) im
BatchMode benutzt, also nie interaktiv nach Passwort/OTP gefragt. Am
bwUniCluster 3.0 bleibt ein registrierter interaktiver SSH-Key nach einem
Login mit OTP 8 Stunden gültig; einmal pro Arbeitstag `ssh <user>@uc3.scc.kit.edu`
im Terminal reicht dann. Rechnen auf den Login-Knoten passiert hier nie:
COMSOL wird ausschließlich innerhalb des Slurm-Jobs gestartet.
"""

from __future__ import annotations

import io
import json
import os
import re
import shlex
import subprocess
import tarfile
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

# `time` ist in comsol_cluster_submit ein Parametername; Modul unter anderem Namen.
time_mod = time

# Standardwerte; alles lässt sich per cluster.json oder Umgebungsvariable überschreiben.
DEFAULTS: dict[str, Any] = {
    "host": "uc3.scc.kit.edu",  # bwUniCluster 3.0; HoreKa: horeka.scc.kit.edu
    "user": "",  # z. B. ka_ab1234
    "port": 22,
    "identity_file": "",  # leer = ssh-Standard (~/.ssh/config, ssh-agent)
    "remote_dir": "comsol-mcp-jobs",  # relativ zum Home oder absolut (Workspace!)
    "partition": "cpu",
    "time": "02:00:00",
    "nodes": 1,
    "cores": 32,  # cpus-per-task je Knoten
    "mem": "",  # leer = Slurm-Standard (SCC empfiehlt, mem wegzulassen)
    "account": "",
    "comsol_module": "cae/comsol",  # mit comsol_cluster_check prüfen
    "comsol_command": "comsol",
    "mail_user": "",
    "mail_type": "",  # z. B. END,FAIL
    "extra_sbatch": [],  # weitere Zeilen, z. B. ["--constraint=LSDF"]
    "pre_commands": [],  # Shell-Zeilen vor dem COMSOL-Aufruf
    "ssh_command": "ssh",
    "scp_command": "scp",
    "ssh_timeout": 60,
    "transfer_timeout": 1800,
}

ENV_KEYS = {
    "host": "COMSOL_CLUSTER_HOST",
    "user": "COMSOL_CLUSTER_USER",
    "identity_file": "COMSOL_CLUSTER_IDENTITY",
    "remote_dir": "COMSOL_CLUSTER_REMOTE_DIR",
    "comsol_module": "COMSOL_CLUSTER_MODULE",
    "ssh_command": "COMSOL_CLUSTER_SSH",
    "scp_command": "COMSOL_CLUSTER_SCP",
}

_SAFE_NAME = re.compile(r"[^A-Za-z0-9_.-]+")
_JOB_ID = re.compile(r"^\d+(_\d+)?$")
_TIME = re.compile(r"^(\d+-)?\d{1,3}(:\d{2}){0,2}$")
_LOCK = threading.Lock()


class ClusterError(RuntimeError):
    def __init__(self, message: str, code: str = "CLUSTER_ERROR", hint: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.hint = hint or None


# --------------------------------------------------------------------------
# Konfiguration und Job-Register (lokal, in <BASE>/cluster/)
# --------------------------------------------------------------------------


class Store:
    def __init__(self, base: Path) -> None:
        self.dir = base / "cluster"
        self.config_file = base / "cluster.json"
        self.jobs_file = self.dir / "jobs.json"

    def config(self) -> dict[str, Any]:
        cfg = dict(DEFAULTS)
        if self.config_file.exists():
            try:
                cfg.update(json.loads(self.config_file.read_text(encoding="utf-8")))
            except Exception as exc:
                raise ClusterError(f"cluster.json ist kein gültiges JSON: {exc}") from exc
        for key, env in ENV_KEYS.items():
            if os.environ.get(env):
                cfg[key] = os.environ[env]
        return cfg

    def save_config(self, values: dict[str, Any]) -> dict[str, Any]:
        unknown = sorted(set(values) - set(DEFAULTS))
        if unknown:
            raise ClusterError(
                f"Unbekannte Einstellung(en): {', '.join(unknown)}",
                code="BAD_CONFIG",
                hint=f"Erlaubt: {', '.join(DEFAULTS)}",
            )
        current: dict[str, Any] = {}
        if self.config_file.exists():
            current = json.loads(self.config_file.read_text(encoding="utf-8"))
        current.update(values)
        self.config_file.write_text(
            json.dumps(current, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return self.config()

    def jobs(self) -> dict[str, dict[str, Any]]:
        if not self.jobs_file.exists():
            return {}
        try:
            return json.loads(self.jobs_file.read_text(encoding="utf-8"))
        except Exception:
            return {}

    def put_job(self, job_id: str, record: dict[str, Any]) -> None:
        with _LOCK:
            self.dir.mkdir(parents=True, exist_ok=True)
            jobs = self.jobs()
            jobs[job_id] = {**jobs.get(job_id, {}), **record}
            tmp = self.jobs_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(jobs, indent=2, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self.jobs_file)


# --------------------------------------------------------------------------
# SSH / SCP
# --------------------------------------------------------------------------


def _target(cfg: dict[str, Any]) -> str:
    if not cfg.get("user"):
        raise ClusterError(
            "Kein Cluster-Benutzer gesetzt.",
            code="NOT_CONFIGURED",
            hint="comsol_cluster_config(values={'user': 'ka_ab1234'}) aufrufen.",
        )
    return f"{cfg['user']}@{cfg['host']}"


def _ssh_opts(cfg: dict[str, Any], port_flag: str) -> list[str]:
    opts = [
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=20",
        "-o", "ServerAliveInterval=30",
        port_flag, str(cfg.get("port") or 22),
    ]
    if cfg.get("identity_file"):
        opts += ["-i", os.path.expanduser(str(cfg["identity_file"]))]
    return opts


_AUTH_HINT = (
    "SSH-Login ohne Rückfrage nicht möglich. Am bwUniCluster: SSH-Key im bwIDM-Portal "
    "registrieren und einmal im Terminal `ssh {target}` mit Passwort und OTP einloggen; "
    "danach ist der Key 8 Stunden ohne Rückfrage gültig."
)


def _run(
    args: list[str],
    timeout: float,
    stdin_path: Path | None = None,
    binary: bool = False,
) -> subprocess.CompletedProcess:
    """ssh/scp starten. binary=True liefert stdout als bytes (für tar-Streams)."""
    try:
        if stdin_path is not None:
            with open(stdin_path, "rb") as fh:
                proc = subprocess.run(
                    args, check=False, stdin=fh, capture_output=True, timeout=timeout
                )
        else:
            proc = subprocess.run(
                args, check=False, stdin=subprocess.DEVNULL, capture_output=True,
                timeout=timeout,
            )
    except FileNotFoundError as exc:
        raise ClusterError(
            f"{args[0]} nicht gefunden.",
            code="SSH_MISSING",
            hint="OpenSSH-Client installieren (Windows: Optionale Features > OpenSSH-Client) "
            "oder ssh_command/scp_command in cluster.json setzen.",
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise ClusterError(f"{args[0]} nach {timeout:.0f}s abgebrochen.", code="SSH_TIMEOUT") from exc
    proc.stderr = proc.stderr.decode("utf-8", "replace")
    if not binary:
        proc.stdout = proc.stdout.decode("utf-8", "replace")
    return proc


# Abbrüche vor der Anmeldung (Server drosselt neue Verbindungen) sind vorübergehend:
# kurz warten und erneut versuchen statt sofort zu scheitern.
_TRANSIENT = ("connection closed", "connection reset", "kex_exchange_identification",
              "timed out", "broken pipe")
RETRY_DELAYS = (5, 15)


def _transient(proc: subprocess.CompletedProcess) -> bool:
    err = (proc.stderr or "").lower()
    return proc.returncode == 255 and "permission denied" not in err and any(
        t in err for t in _TRANSIENT
    )


def _check_auth(proc: subprocess.CompletedProcess, cfg: dict[str, Any]) -> None:
    err = (proc.stderr or "").lower()
    if proc.returncode == 255 and (
        "permission denied" in err or "authentication" in err or "host key" in err
    ):
        raise ClusterError(
            f"SSH-Anmeldung fehlgeschlagen: {proc.stderr.strip()[:300]}",
            code="SSH_AUTH",
            hint=_AUTH_HINT.format(target=_target(cfg)),
        )
    if proc.returncode == 255:
        raise ClusterError(
            f"SSH-Verbindung fehlgeschlagen: {proc.stderr.strip()[:300]}",
            code="SSH_CONNECT",
            hint="Netzwerk/VPN prüfen (außerhalb des KIT-Netzes ggf. VPN nötig).",
        )


def ssh(
    cfg: dict[str, Any],
    command: str,
    timeout: float | None = None,
    check: bool = True,
    stdin_path: Path | None = None,
    binary: bool = False,
):
    """Befehl auf dem Login-Knoten in einer Login-Shell (für `module`) ausführen.

    Eine Verbindung pro Aufruf; bei vorübergehendem Abbruch bis zu zwei Wiederholungen.
    """
    args = [cfg["ssh_command"], *_ssh_opts(cfg, "-p"), _target(cfg), "bash -lc " + shlex.quote(command)]
    for delay in (*RETRY_DELAYS, None):
        proc = _run(args, timeout or float(cfg["ssh_timeout"]), stdin_path, binary)
        if delay is None or not _transient(proc):
            break
        time_mod.sleep(delay)
    _check_auth(proc, cfg)
    if check and proc.returncode != 0:
        out = proc.stdout if isinstance(proc.stdout, str) else ""
        raise ClusterError(
            f"Remote-Befehl fehlgeschlagen (exit {proc.returncode}): "
            f"{(proc.stderr or out).strip()[-800:]}",
            code="REMOTE_FAILED",
        )
    return proc


def scp(cfg: dict[str, Any], src: str, dst: str) -> None:
    args = [cfg["scp_command"], *_ssh_opts(cfg, "-P"), "-q", src, dst]
    proc = _run(args, float(cfg["transfer_timeout"]))
    _check_auth(proc, cfg)
    if proc.returncode != 0:
        raise ClusterError(
            f"Dateiübertragung fehlgeschlagen: {proc.stderr.strip()[-500:]}",
            code="TRANSFER_FAILED",
        )


def _remote(cfg: dict[str, Any], path: str) -> str:
    return f"{_target(cfg)}:{path}"


# --------------------------------------------------------------------------
# Jobskript
# --------------------------------------------------------------------------


def _q(value: Any) -> str:
    return shlex.quote(str(value))


def build_job_script(
    cfg: dict[str, Any],
    *,
    job_name: str,
    study: str = "",
    params: dict[str, Any] | None = None,
    partition: str = "",
    time_limit: str = "",
    nodes: int = 0,
    cores: int = 0,
    mem: str = "",
    extra_args: str = "",
) -> str:
    partition = partition or cfg["partition"]
    time_limit = time_limit or cfg["time"]
    nodes = int(nodes or cfg["nodes"])
    cores = int(cores or cfg["cores"])
    mem = mem or cfg.get("mem") or ""
    if not _TIME.match(time_limit):
        raise ClusterError(f"Ungültiges Zeitlimit: {time_limit}", code="BAD_ARGUMENT",
                           hint="Format HH:MM:SS oder D-HH:MM:SS")
    if nodes < 1 or cores < 1:
        raise ClusterError("nodes und cores müssen >= 1 sein.", code="BAD_ARGUMENT")

    lines = [
        "#!/bin/bash",
        f"#SBATCH --job-name={job_name}",
        f"#SBATCH --partition={partition}",
        f"#SBATCH --nodes={nodes}",
        "#SBATCH --ntasks-per-node=1",
        f"#SBATCH --cpus-per-task={cores}",
        f"#SBATCH --time={time_limit}",
        "#SBATCH --output=slurm-%j.out",
    ]
    if mem:
        lines.append(f"#SBATCH --mem={mem}")
    if cfg.get("account"):
        lines.append(f"#SBATCH --account={cfg['account']}")
    if cfg.get("mail_user") and cfg.get("mail_type"):
        lines.append(f"#SBATCH --mail-user={cfg['mail_user']}")
        lines.append(f"#SBATCH --mail-type={cfg['mail_type']}")
    for extra in cfg.get("extra_sbatch") or []:
        extra = str(extra).strip()
        if extra:
            lines.append(extra if extra.startswith("#SBATCH") else f"#SBATCH {extra}")

    lines += [
        "",
        "set -u",
        'cd "$SLURM_SUBMIT_DIR"',
        f"module load {cfg['comsol_module']}" if cfg.get("comsol_module") else "",
        *[str(c) for c in (cfg.get("pre_commands") or [])],
        'TMP="${TMPDIR:-$SLURM_SUBMIT_DIR/tmp}"; mkdir -p "$TMP" recovery',
        (
            'echo "COMSOL job $SLURM_JOB_ID on $(hostname), nodes=$SLURM_NNODES, '
            'cpus=$SLURM_CPUS_PER_TASK, start $(date -Is)"'
        ),
    ]

    cmd = [cfg["comsol_command"]]
    if nodes > 1:
        cmd += ["-nn", "$SLURM_NNODES", "-nnhost", "1", "-mpibootstrap", "slurm"]
    cmd += [
        "batch",
        "-np", "$SLURM_CPUS_PER_TASK",
        "-inputfile", "input.mph",
        "-outputfile", "output.mph",
        "-batchlog", "batch.log",
        "-tmpdir", '"$TMP"',
        "-recoverydir", "recovery",
    ]
    if study:
        cmd += ["-study", _q(study)]
    if params:
        names = ",".join(str(k) for k in params)
        values = ",".join(str(v) for v in params.values())
        cmd += ["-pname", _q(names), "-plist", _q(values)]
    if extra_args:
        cmd.append(extra_args)
    lines += [
        " ".join(cmd),
        "rc=$?",
        'echo "COMSOL exit $rc, end $(date -Is)"',
        'echo "$rc" > exitcode',
        "exit $rc",
        "",
    ]
    return "\n".join(line for line in lines if line is not None)


def _extract(data: bytes, target: Path, allowed: set[str]) -> list[str]:
    """Nur erwartete, flache Dateien aus dem tar-Stream schreiben."""
    written = []
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tar:
        for member in tar.getmembers():
            if not member.isfile() or member.name not in allowed:
                continue
            src = tar.extractfile(member)
            if src is None:
                continue
            (target / member.name).write_bytes(src.read())
            written.append(member.name)
    return written


# --------------------------------------------------------------------------
# Tools
# --------------------------------------------------------------------------


def register(
    mcp,
    *,
    base: Path,
    log,
    resolve: Callable[[str], Path],
    current_model_file: Callable[[], str] | None = None,
    to_json: Callable[[Any], str] | None = None,
    error_payload: Callable[[BaseException], dict] | None = None,
) -> None:
    """Hängt die Cluster-Tools an einen bestehenden MCP-Server."""

    store = Store(base)
    dump = to_json or (lambda d: json.dumps(d, ensure_ascii=False, indent=2, default=str))

    def fail(exc: BaseException) -> str:
        log.warning("cluster tool failed: %s", str(exc)[:500])
        if error_payload:
            return dump(error_payload(exc))
        return dump({"error": str(exc), "error_code": getattr(exc, "code", None),
                     "hint": getattr(exc, "hint", None)})

    def job_record(job_id: str) -> dict[str, Any]:
        job_id = str(job_id).strip()
        jobs = store.jobs()
        if not job_id:
            if not jobs:
                raise ClusterError("Noch keine Cluster-Jobs.", code="NO_JOBS")
            job_id = max(jobs, key=lambda k: jobs[k].get("submitted", 0))
        if job_id not in jobs:
            raise ClusterError(f"Job {job_id} ist nicht im lokalen Register.", code="UNKNOWN_JOB",
                               hint="comsol_cluster_status() ohne job_id listet bekannte Jobs.")
        return {"job_id": job_id, **jobs[job_id]}

    @mcp.tool(
        description=(
            "Cluster (Slurm/SCC): Einstellungen anzeigen oder ändern. Ohne values: anzeigen. "
            "values z. B. {'user': 'ka_ab1234', 'host': 'uc3.scc.kit.edu', 'partition': 'cpu', "
            "'cores': 32, 'time': '04:00:00', 'comsol_module': 'cae/comsol/6.3', "
            "'remote_dir': '/hkfs/work/workspace/scratch/<ws>'}. Gespeichert in cluster.json."
        )
    )
    def comsol_cluster_config(values: dict[str, Any] | None = None) -> str:
        try:
            cfg = store.save_config(values) if values else store.config()
            return dump({"config": cfg, "config_file": str(store.config_file)})
        except Exception as exc:
            return fail(exc)

    @mcp.tool(
        description=(
            "Cluster: Verbindung prüfen (SSH ohne Rückfrage), Slurm-Partitionen und "
            "verfügbare COMSOL-Module auflisten. Vor dem ersten Submit aufrufen. "
            "Rechnet nichts auf dem Login-Knoten."
        )
    )
    def comsol_cluster_check() -> str:
        try:
            cfg = store.config()
            proc = ssh(
                cfg,
                "echo HOST=$(hostname); echo HOME=$HOME; "
                "echo '--- module avail comsol'; module -t avail comsol 2>&1 | grep -i comsol; "
                "echo '--- partitions'; sinfo -h -o '%P %l %c %D' 2>&1 | head -30; "
                f"echo '--- remote_dir'; mkdir -p {_q(cfg['remote_dir'])} && "
                f"cd {_q(cfg['remote_dir'])} && pwd && df -h . | tail -1",
                check=False,
            )
            out = proc.stdout
            modules = []
            if "--- module avail comsol" in out:
                block = out.split("--- module avail comsol", 1)[1].split("---", 1)[0]
                modules = [m.strip() for m in block.splitlines() if m.strip()]
            data: dict[str, Any] = {
                "ok": proc.returncode == 0,
                "target": _target(cfg),
                "comsol_modules": modules,
                "configured_module": cfg["comsol_module"],
                "output": out[-3000:],
            }
            if proc.stderr.strip():
                data["stderr"] = proc.stderr.strip()[-800:]
            if modules and not any(m.rstrip("/").startswith(cfg["comsol_module"]) for m in modules):
                data["hint"] = (
                    "Konfiguriertes COMSOL-Modul nicht gefunden; "
                    "comsol_cluster_config(values={'comsol_module': '<eins aus der Liste>'})."
                )
            elif not modules:
                data["hint"] = (
                    "Kein COMSOL-Modul gefunden. Lizenz/Zugang beim SCC klären "
                    "(scs-contact@scc.kit.edu) oder comsol_command auf den vollen Pfad setzen."
                )
            return dump(data)
        except Exception as exc:
            return fail(exc)

    @mcp.tool(
        description=(
            "Cluster: COMSOL-Modell als Slurm-Batchjob rechnen. mph_file leer = aktuell "
            "lokal geöffnetes Modell in seiner gespeicherten Fassung (vorher comsol_save!). "
            "study: Studien-Tag (z. B. std1), leer = alle. params: {'name': 'wert'} "
            "überschreibt Parameter (comsol batch -pname/-plist). partition/time/nodes/cores/"
            "mem überschreiben cluster.json für diesen Job. Gibt job_id zurück; danach "
            "comsol_cluster_status und comsol_cluster_fetch."
        )
    )
    def comsol_cluster_submit(
        mph_file: str = "",
        study: str = "",
        params: dict[str, Any] | None = None,
        job_name: str = "",
        partition: str = "",
        time: str = "",
        nodes: int = 0,
        cores: int = 0,
        mem: str = "",
        extra_args: str = "",
        dry_run: bool = False,
    ) -> str:
        try:
            cfg = store.config()
            if mph_file:
                local = resolve(mph_file)
            elif current_model_file is not None:
                local = Path(current_model_file())
            else:
                raise ClusterError("mph_file angeben.", code="BAD_ARGUMENT")
            if not local.exists():
                raise ClusterError(f"Datei nicht gefunden: {local}", code="NO_FILE",
                                   hint="Modell zuerst mit comsol_save speichern.")

            name = _SAFE_NAME.sub("_", job_name or local.stem)[:40] or "comsol"
            stamp = time_mod.strftime("%Y%m%d-%H%M%S")
            run_dir = f"{cfg['remote_dir'].rstrip('/')}/{name}_{stamp}"
            script = build_job_script(
                cfg, job_name=name, study=study, params=params, partition=partition,
                time_limit=time, nodes=nodes, cores=cores, mem=mem, extra_args=extra_args,
            )
            local_dir = store.dir / "runs" / f"{name}_{stamp}"
            local_dir.mkdir(parents=True, exist_ok=True)
            script_path = local_dir / "job.sh"
            script_path.write_bytes(script.encode("utf-8"))  # LF-Zeilenenden auch unter Windows

            if dry_run:
                return dump({"dry_run": True, "remote_dir": run_dir, "job_script": script,
                             "input": str(local), "size_mb": round(local.stat().st_size / 1e6, 2)})

            # Eine einzige SSH-Verbindung: Verzeichnis anlegen, Modell über stdin
            # hochladen, Jobskript schreiben, sbatch. Existiert job.sh schon, wurde
            # der Job bereits abgeschickt (z. B. Abbruch nach sbatch): nicht doppelt.
            d = _q(run_dir)
            proc = ssh(
                cfg,
                f"if [ -e {d}/job.sh ]; then echo 'job.sh existiert bereits' >&2; exit 17; fi; "
                f"mkdir -p {d} && cd {d} && cat > input.mph && "
                f"printf '%s' {_q(script)} > job.sh && sbatch --parsable job.sh",
                timeout=float(cfg["transfer_timeout"]),
                stdin_path=local,
            )
            job_id = proc.stdout.strip().splitlines()[-1].split(";")[0].strip()
            if not _JOB_ID.match(job_id):
                raise ClusterError(f"Unerwartete sbatch-Ausgabe: {proc.stdout[-300:]}",
                                   code="SUBMIT_FAILED")
            store.put_job(job_id, {
                "name": name,
                "input": str(local),
                "remote_dir": run_dir,
                "local_dir": str(local_dir),
                "study": study,
                "params": params or {},
                "host": cfg["host"],
                "submitted": time_mod.time(),
                "submitted_at": stamp,
            })
            log.info("cluster job %s submitted (%s)", job_id, run_dir)
            return dump({
                "job_id": job_id,
                "remote_dir": run_dir,
                "hint": "Status mit comsol_cluster_status, nach Abschluss comsol_cluster_fetch.",
            })
        except Exception as exc:
            return fail(exc)

    @mcp.tool(
        description=(
            "Cluster: Status eines Jobs (Slurm-Zustand, Laufzeit, Ende von batch.log). "
            "job_id leer = alle bekannten Jobs mit Slurm-Zustand auflisten."
        )
    )
    def comsol_cluster_status(job_id: str = "", log_lines: int = 20) -> str:
        try:
            cfg = store.config()
            jobs = store.jobs()
            if not job_id:
                if not jobs:
                    return dump({"jobs": [], "hint": "Noch keine Cluster-Jobs."})
                ids = ",".join(sorted(jobs, key=lambda k: jobs[k].get("submitted", 0))[-30:])
                proc = ssh(cfg, f"sacct -n -P -X -j {ids} -o JobID,State,Elapsed,ExitCode",
                           check=False)
                states = {}
                for line in proc.stdout.splitlines():
                    parts = line.split("|")
                    if len(parts) >= 4:
                        states[parts[0]] = {"state": parts[1], "elapsed": parts[2],
                                            "exit": parts[3]}
                rows = []
                for jid in ids.split(","):
                    rec = jobs[jid]
                    rows.append({"job_id": jid, "name": rec.get("name"),
                                 "submitted_at": rec.get("submitted_at"),
                                 "fetched": bool(rec.get("fetched_to")),
                                 **states.get(jid, {"state": "unknown"})})
                return dump({"jobs": rows})

            rec = job_record(job_id)
            jid = rec["job_id"]
            n = max(1, min(int(log_lines), 200))
            rd = _q(rec["remote_dir"])
            proc = ssh(
                cfg,
                f"echo @@sacct@@; sacct -n -P -X -j {jid} -o State,Elapsed,ExitCode,NodeList; "
                f"echo @@queue@@; squeue -h -j {jid} -o '%T %M %L %R' 2>/dev/null; "
                f"echo @@log@@; tail -n {n} {rd}/batch.log 2>/dev/null; "
                f"echo @@slurm@@; tail -n 10 {rd}/slurm-{jid}.out 2>/dev/null; "
                f"echo @@files@@; ls -la {rd} 2>/dev/null",
                check=False,
            )
            chunks = re.split(r"^@@(\w+)@@\s*$", proc.stdout, flags=re.MULTILINE)
            sections = {chunks[i]: chunks[i + 1].strip() for i in range(1, len(chunks) - 1, 2)}

            def part(name: str) -> str:
                return sections.get(name, "")

            head = (part("sacct").splitlines() or [""])[0].split("|")
            data = {
                "job_id": jid,
                "name": rec.get("name"),
                "remote_dir": rec["remote_dir"],
                "state": head[0] if head and head[0] else "unknown",
                "elapsed": head[1] if len(head) > 1 else None,
                "exit_code": head[2] if len(head) > 2 else None,
                "nodes": head[3] if len(head) > 3 else None,
                "queue": part("queue") or None,
                "batch_log_tail": part("log"),
                "slurm_out_tail": part("slurm"),
                "files": part("files"),
            }
            state = data["state"]
            if state.startswith("COMPLETED"):
                data["hint"] = "Fertig. comsol_cluster_fetch holt output.mph zurück."
            elif state.startswith(("PENDING", "RUNNING")):
                data["hint"] = "Läuft noch; später erneut abfragen (nicht im Sekundentakt)."
            elif state not in ("unknown",):
                data["hint"] = "Job nicht erfolgreich; batch_log_tail und slurm_out_tail prüfen."
            return dump(data)
        except Exception as exc:
            return fail(exc)

    @mcp.tool(
        description=(
            "Cluster: Ergebnisse eines Jobs herunterladen (output.mph, batch.log, slurm-*.out) "
            "nach <comsol-mcp>/cluster/runs/<job>/. Danach mit comsol_open(path=...) lokal "
            "öffnen und mit comsol_eval/comsol_plot auswerten. include_mph=false holt nur Logs."
        )
    )
    def comsol_cluster_fetch(job_id: str = "", include_mph: bool = True) -> str:
        try:
            cfg = store.config()
            rec = job_record(job_id)
            jid = rec["job_id"]
            local_dir = Path(rec.get("local_dir") or store.dir / "runs" / jid)
            local_dir.mkdir(parents=True, exist_ok=True)
            rd = rec["remote_dir"]
            names = [f"slurm-{jid}.out", "batch.log", "exitcode"]
            if include_mph:
                names.append("output.mph")
            # Eine einzige SSH-Verbindung: vorhandene Dateien als tar-Stream holen.
            listing = " ".join(_q(n) for n in names)
            proc = ssh(
                cfg,
                f"cd {_q(rd)} && for f in {listing}; do [ -f \"$f\" ] && echo \"$f\"; done "
                "| tar -cf - -T -",
                timeout=float(cfg["transfer_timeout"]),
                binary=True,
            )
            fetched = _extract(proc.stdout, local_dir, set(names))
            missing = [n for n in names if n not in fetched]
            out_mph = local_dir / "output.mph"
            data: dict[str, Any] = {
                "job_id": jid,
                "local_dir": str(local_dir),
                "fetched": fetched,
                "missing": missing,
            }
            if out_mph.exists() and "output.mph" in fetched:
                data["output_mph"] = str(out_mph)
                data["hint"] = f"Lokal öffnen: comsol_open(path=r'{out_mph}')"
                store.put_job(jid, {"fetched_to": str(local_dir)})
            elif include_mph:
                data["hint"] = ("output.mph fehlt: Job noch nicht fertig oder fehlgeschlagen; "
                                "comsol_cluster_status prüfen.")
            return dump(data)
        except Exception as exc:
            return fail(exc)

    @mcp.tool(description="Cluster: Slurm-Job abbrechen (scancel).")
    def comsol_cluster_cancel(job_id: str) -> str:
        try:
            cfg = store.config()
            rec = job_record(job_id)
            ssh(cfg, f"scancel {rec['job_id']}")
            store.put_job(rec["job_id"], {"cancelled": time_mod.time()})
            return dump({"job_id": rec["job_id"], "cancelled": True})
        except Exception as exc:
            return fail(exc)

    log.info("Cluster tools registered (config: %s)", store.config_file)

