from pathlib import Path
import shutil
import re
import time
import py_compile

ROOT = Path.cwd()

if not (ROOT / "app.py").exists():
    raise SystemExit("ERROR: Run this from D:\\DataDoctorAI")

files = {
    "dashboard": ROOT / "ui" / "Dashboard.py",
    "server": ROOT / "ui" / "live_status_server.py",
    "browser": ROOT / "ui" / "browser_live.py",
    "monitor": ROOT / "ui" / "Monitor.py",
}

original = {k: p.read_text(encoding="utf-8-sig") for k, p in files.items()}
updated = dict(original)


def require(condition, message):
    if not condition:
        raise SystemExit("PATCH STOPPED: " + message)


# ---------------------------------------------------------
# 1. DASHBOARD: repair fragment placement and recursion
# ---------------------------------------------------------

dash = updated["dashboard"]

start_token = '@st.fragment(run_every="2s")\ndef _render_live_pipeline():\n'
health_marker = '    # ------------------------------------------------------------------\n    # Health + incident\n'

require(dash.count(start_token) == 1,
        "Could not uniquely locate Dashboard live fragment.")

start = dash.index(start_token)
end = dash.find(health_marker, start)

require(end != -1, "Could not locate Dashboard Health section.")

# Remove the misplaced fragment and recursive call.
dash = (
    dash[:start]
    + '    _render_live_pipeline()\n'
      '    browser_live.render(mode=mode, height=430)\n\n'
    + dash[end:]
)

helper = (
    '@st.fragment(run_every="2s")\n'
    'def _render_live_pipeline():\n'
    '    """Synchronize persisted Databricks runs without rebuilding the page."""\n'
    '    try:\n'
    '        _sync_persistent_databricks_runs()\n'
    '    except Exception as exc:\n'
    '        print("WARNING: Databricks live sync failed:", repr(exc))\n'
    '\n\n'
)

require(dash.count("def render():\n") == 1,
        "Could not uniquely locate Dashboard render function.")

dash = dash.replace("def render():\n", helper + "def render():\n", 1)

require("_render_live_pipeline()" in dash,
        "Dashboard fragment invocation is missing.")
require(dash.count("browser_live.render(") == 1,
        "Unexpected number of Dashboard browser render calls.")

updated["dashboard"] = dash


# ---------------------------------------------------------
# 2. STATUS SERVER: correct all history imports
# ---------------------------------------------------------

server = updated["server"]

require("from storage import history" in server,
        "Expected invalid history import was not found.")

server = server.replace(
    "from storage import history",
    "from database import history",
)

# Replace active-run discovery. A terminal Databricks job must
# not be rediscovered simply because local history says running.
fn_start = 'def _find_active_run(mode: str = "enterprise"):\n'
fn_end = '\ndef _status_payload('

require(server.count(fn_start) == 1,
        "Could not uniquely locate _find_active_run.")

a = server.index(fn_start)
b = server.find(fn_end, a)

require(b != -1, "Could not locate end of active-run function.")

new_function = '''def _find_active_run(mode: str = "enterprise"):
    """Find the active DataDoctor run using shared history and Databricks."""

    try:
        from database import history
        from dbx_enterprise import jobs as dbx_jobs

        wanted_mode = str(mode or "enterprise").strip().lower()

        for saved_run in history.get_runs(limit=100):
            internal_run_id = str(saved_run.get("run_id") or "").strip()
            if not internal_run_id:
                continue

            summary = saved_run.get("summary") or {}

            if isinstance(summary, str):
                try:
                    summary = json.loads(summary)
                except Exception:
                    summary = {}

            if not isinstance(summary, dict):
                continue

            run_mode = str(
                summary.get("mode") or wanted_mode
            ).strip().lower()

            if run_mode != wanted_mode:
                continue

            engine = str(
                summary.get("engine") or summary.get("backend") or ""
            ).strip().lower()

            if engine != "databricks":
                continue

            saved_status = str(
                saved_run.get("status") or ""
            ).strip().lower()

            remote_run_id = str(
                summary.get("dbx_run_id") or ""
            ).strip()

            # The worker may still be submitting the remote job.
            if not remote_run_id:
                if saved_status in {"running", "pending", "queued"}:
                    return {
                        "run_id": internal_run_id,
                        "mode": run_mode,
                    }
                continue

            # Verify the real Databricks lifecycle whenever possible.
            try:
                dbx = dbx_jobs.get_run_status(
                    remote_run_id,
                    mode=run_mode,
                ) or {}
            except Exception:
                # Preserve a known running run during temporary API outages.
                if saved_status == "running":
                    return {
                        "run_id": internal_run_id,
                        "mode": run_mode,
                    }
                continue

            lifecycle = str(
                dbx.get("life_cycle_state") or ""
            ).strip().upper()

            if lifecycle in {
                "PENDING", "QUEUED", "RUNNING", "TERMINATING"
            }:
                return {
                    "run_id": internal_run_id,
                    "mode": run_mode,
                }

            # If the API returned no lifecycle, retain the existing
            # running record rather than incorrectly hiding its progress.
            if not lifecycle and saved_status == "running":
                return {
                    "run_id": internal_run_id,
                    "mode": run_mode,
                }

        return None

    except Exception as exc:
        print("WARNING: Active Databricks run discovery failed:", repr(exc))
        return None


'''

server = server[:a] + new_function + server[b + 1:]

# Do not report RUNNING when the remote lifecycle is unavailable.
old_lifecycle = '''"lifecycle": str(
                dbx.get("life_cycle_state") or "RUNNING"
            ),'''

new_lifecycle = '''"lifecycle": str(
                dbx.get("life_cycle_state")
                or ("SUBMITTING" if not dbx_run_id else "UNKNOWN")
            ),'''

require(old_lifecycle in server,
        "Could not locate status lifecycle fallback.")

server = server.replace(old_lifecycle, new_lifecycle, 1)

updated["server"] = server


# ---------------------------------------------------------
# 3. BROWSER: pass selected mode to active-run discovery
# ---------------------------------------------------------

browser = updated["browser"]

old_active_url = '''"http://127.0.0.1:8765/active?_=" +
            Date.now(),'''

new_active_url = '''"http://127.0.0.1:8765/active?mode=" +
            encodeURIComponent(currentMode) +
            "&_=" +
            Date.now(),'''

require(old_active_url in browser,
        "Could not locate browser active-run URL.")

require("currentMode" in browser,
        "Browser currentMode variable was not found.")

browser = browser.replace(old_active_url, new_active_url, 1)
updated["browser"] = browser


# ---------------------------------------------------------
# 4. MONITOR: mount the same browser live component
# ---------------------------------------------------------

monitor = updated["monitor"]

old_settings_import = (
    "from config.settings import "
    "get_monitoring_settings, get_quality_settings, load_settings"
)

new_settings_import = (
    "from config.settings import "
    "current_mode, get_monitoring_settings, get_quality_settings, load_settings"
)

require(old_settings_import in monitor,
        "Could not locate Monitor settings import.")

monitor = monitor.replace(
    old_settings_import, new_settings_import, 1
)

require("from ui import browser_live" not in monitor,
        "Monitor already imports browser_live; inspect before patching.")

monitor = monitor.replace(
    "from storage import router as db\n",
    "from storage import router as db\nfrom ui import browser_live\n",
    1,
)

old_render_start = '''def render():
    st.title("Monitor")

    history_days = get_monitoring_settings(load_settings()).get("history_days", 30)'''

new_render_start = '''def render():
    st.title("Monitor")

    settings = load_settings()
    monitor_mode = current_mode(settings)
    browser_live.render(mode=monitor_mode, height=430)

    history_days = get_monitoring_settings(settings).get("history_days", 30)'''

require(old_render_start in monitor,
        "Could not locate Monitor render start.")

monitor = monitor.replace(old_render_start, new_render_start, 1)
updated["monitor"] = monitor


# ---------------------------------------------------------
# Backup, write and validate
# ---------------------------------------------------------

stamp = time.strftime("%Y%m%d_%H%M%S")
backups = {}

for key, path in files.items():
    backup = path.with_name(path.name + ".before_coordinated_fix_" + stamp)
    shutil.copy2(path, backup)
    backups[key] = backup

try:
    for key, path in files.items():
        path.write_text(updated[key], encoding="utf-8")

    for key, path in files.items():
        py_compile.compile(str(path), doraise=True)

except Exception:
    print("Validation failed. Restoring original files...")
    for key, path in files.items():
        shutil.copy2(backups[key], path)
    raise

print("\nPATCH SUCCESSFUL")
for key, path in files.items():
    print(f"{path}  [backup: {backups[key].name}]")

print("\nAll four Python files compiled successfully.")
