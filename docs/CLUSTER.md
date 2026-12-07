# COMSOL auf dem SCC-Cluster (bwUniCluster 3.0 / HoreKa)

Die Cluster-Erweiterung ergänzt den lokalen COMSOL-MCP-Server um sechs Tools, mit denen
ein Modell als Slurm-Batchjob am KIT SCC gerechnet wird. Die lokalen Tools bleiben
unverändert. Lokal modellieren und auf dem Cluster rechnen geht im selben Server.

```
Claude ──stdio──▶ comsol-mcp (lokal)
                    ├─ comsol_*          ──▶ lokales COMSOL (wie bisher)
                    └─ comsol_cluster_*  ──ssh/scp──▶ uc3.scc.kit.edu ──sbatch──▶ Rechenknoten
                                                                       (comsol batch)
```

## Tools

| Tool | Zweck |
|---|---|
| `comsol_cluster_config` | Einstellungen anzeigen oder ändern (gespeichert in `cluster.json`) |
| `comsol_cluster_check` | SSH testen, Partitionen und verfügbare COMSOL-Module anzeigen |
| `comsol_cluster_submit` | `.mph` hochladen, Jobskript erzeugen, `sbatch` (optional `dry_run=true`) |
| `comsol_cluster_status` | Slurm-Zustand, Laufzeit, Ende von `batch.log`; ohne `job_id` Liste aller Jobs |
| `comsol_cluster_fetch` | `output.mph` und Logs nach `cluster/runs/<job>/` holen |
| `comsol_cluster_cancel` | Job abbrechen |

Typischer Ablauf:

1. Lokal modellieren wie bisher, dann `comsol_save`.
2. `comsol_cluster_submit(study="std1", cores=64, time="04:00:00")`. Ohne `mph_file` wird
   das aktuell geöffnete Modell in seiner gespeicherten Fassung hochgeladen.
3. `comsol_cluster_status()` ab und zu abfragen.
4. `comsol_cluster_fetch()` und danach `comsol_open(path=...)` auf das gemeldete `output.mph`.
   Auswertung dann lokal mit `comsol_eval`, `comsol_plot` und `comsol_export`.

Parameter lassen sich pro Job überschreiben: `params={"L": "2[mm]", "T0": "350[K]"}` wird zu
`comsol batch -pname L,T0 -plist ...`.

## Einmalige Einrichtung

1. **Cluster-Zugang** für bwUniCluster 3.0 beantragen (Entitlement am KIT) und im
   bwIDM-Portal registrieren, 2FA-Token (TOTP) einrichten.
2. **SSH-Key** erzeugen (`ssh-keygen -t ed25519`) und im bwIDM-Portal als *interaktiven* Key
   für bwUniCluster 3.0 registrieren. Nach einem Login mit OTP ist der Key dort 8 Stunden
   lang ohne weitere Rückfrage gültig. Ein FIDO2-Key (`ed25519-sk`) braucht keinen
   Vor-Login, nur eine Berührung des Tokens.
3. **Windows-OpenSSH-Client** muss installiert sein (`ssh -V` in PowerShell).
4. Benutzer setzen, z. B. per Claude: „Setze den Cluster-Benutzer auf ka_ab1234“, oder direkt in
   `cluster.json` im Projektordner:

   ```json
   {
     "user": "ka_ab1234",
     "host": "uc3.scc.kit.edu",
     "partition": "cpu",
     "cores": 32,
     "time": "02:00:00",
     "comsol_module": "cae/comsol"
   }
   ```

5. `comsol_cluster_check` aufrufen. Es listet die vorhandenen COMSOL-Module. Den passenden
   Modulnamen mit `comsol_cluster_config(values={"comsol_module": "..."})` übernehmen.

**Täglich:** einmal im Terminal `ssh ka_ab1234@uc3.scc.kit.edu` mit OTP und Passwort einloggen
und wieder abmelden. Danach arbeitet der MCP-Server 8 Stunden ohne Rückfrage. Schlägt SSH fehl,
melden die Tools `SSH_AUTH` mit genau diesem Hinweis.

## Einstellungen (`cluster.json`)

| Schlüssel | Standard | Bedeutung |
|---|---|---|
| `host` | `uc3.scc.kit.edu` | Login-Knoten (HoreKa: `horeka.scc.kit.edu`) |
| `user` | – | Cluster-Benutzername |
| `identity_file` | – | Pfad zum privaten Key, leer = `~/.ssh/config`/Agent |
| `remote_dir` | `comsol-mcp-jobs` | Jobverzeichnis, relativ zum Home oder absolut. Für große Modelle besser einen Workspace nutzen (`ws_allocate comsol 60`, dann den Pfad eintragen). |
| `partition` | `cpu` | Slurm-Partition (`dev_cpu` für kurze Tests) |
| `time` | `02:00:00` | Zeitlimit |
| `nodes` | `1` | Knotenzahl; bei >1 wird COMSOL im Cluster-Modus mit `-mpibootstrap slurm` gestartet |
| `cores` | `32` | CPUs je Knoten (`--cpus-per-task`, an `comsol -np` übergeben) |
| `mem` | – | Speicher, leer = Slurm-Standard |
| `account` | – | Slurm-Account, falls nötig |
| `comsol_module` | `cae/comsol` | `module load`-Name, mit `comsol_cluster_check` prüfen |
| `comsol_command` | `comsol` | COMSOL-Befehl nach dem `module load` |
| `mail_user`, `mail_type` | – | Slurm-Mail, z. B. `END,FAIL` |
| `extra_sbatch` | `[]` | weitere sbatch-Optionen, z. B. `["--constraint=LSDF"]` |
| `pre_commands` | `[]` | Shell-Zeilen vor dem COMSOL-Aufruf |

Umgebungsvariablen überschreiben `cluster.json`: `COMSOL_CLUSTER_HOST`, `COMSOL_CLUSTER_USER`,
`COMSOL_CLUSTER_IDENTITY`, `COMSOL_CLUSTER_REMOTE_DIR`, `COMSOL_CLUSTER_MODULE`.
`COMSOL_MCP_CLUSTER=0` schaltet die Erweiterung ganz ab.

## Was auf dem Cluster passiert

Pro Job entsteht `<remote_dir>/<name>_<zeitstempel>/` mit `input.mph`, `job.sh`,
`slurm-<id>.out`, `batch.log`, `output.mph` und `exitcode`. Lokal liegt eine Kopie des
Jobskripts und später der Ergebnisse unter `cluster/runs/<name>_<zeitstempel>/`, das
Job-Register unter `cluster/jobs.json`.

Auf dem Login-Knoten laufen nur `mkdir`, `sbatch`, `squeue`/`sacct`, `tail` und `module avail`.
COMSOL selbst startet ausschließlich im Slurm-Job, denn Rechnen auf Login-Knoten ist am SCC
verboten.

## Verbindungsabbrüche

- Jeder Tool-Aufruf öffnet genau eine SSH-Verbindung (Submit lädt das Modell über dieselbe
  Verbindung hoch, Fetch holt alle Dateien als ein tar-Stream). Bricht der Server eine
  Verbindung vor der Anmeldung ab („Connection closed“), wird nach 5 s und 15 s erneut
  versucht.
- Viele Statusabfragen in kurzer Folge vermeiden: lieber alle paar Minuten fragen, und
  `comsol_cluster_status()` ohne `job_id` fragt alle Jobs mit einer Verbindung ab.
- Zugang nur aus dem Uni-Netz (BelWü) bzw. per VPN. Wechselt der Laptop das Netz (WLAN,
  VPN aus), schlagen Verbindungen fehl.
- `Permission denied (publickey,...)` heißt: Key-Freischaltung abgelaufen oder ungültig.
  Dann einmal `ssh ka_xxxx@uc3.scc.kit.edu` mit OTP im Terminal.

## Grenzen

- Nicht am echten Cluster getestet, nur gegen ein simuliertes ssh/Slurm. Der Name des
  COMSOL-Moduls und die Lizenzanbindung am SCC sind zu prüfen (`comsol_cluster_check`, bei
  Fragen scs-contact@scc.kit.edu).
- Interaktive Steuerung (MPh-Client gegen einen COMSOL-Server im Job) ist bewusst nicht
  enthalten. Gerechnet wird im Batch, ausgewertet lokal.
- Ungesicherte Änderungen im lokalen Modell werden nicht hochgeladen; vorher `comsol_save`.
