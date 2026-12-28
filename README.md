# MilkyWay@home Duplicate Monitor

**How often does your PC receive the same simulation under different workunit names?** This independent community tool compares incoming MilkyWay@home N-Body v1.96 and Orbit Fitting v1.97 workunits (WUs). It runs alongside your usual stock or custom application.

[**Download the latest ZIP**](https://github.com/DavidSHolder/milkyway-duplicate-monitor/releases/latest/download/MW-Duplicate-Monitor.zip) · [Release notes](https://github.com/DavidSHolder/milkyway-duplicate-monitor/releases/latest) · [Report a problem](https://github.com/DavidSHolder/milkyway-duplicate-monitor/issues)

The monitor reads local BOINC files and stores its own observations beside the program. It makes no network requests, changes no BOINC files and never reuses results.

## Screenshots

**Dashboard** · Compare repeat rates by workload and see how many matches fell within the last 50 or 500 successful finishes.

[![Dashboard in view-only mode showing 135 extra copies among 3,711 classified workunits](docs/dashboard.webp)](docs/dashboard.webp)

**Timeline** · See when repeats arrived alongside the total number of incoming workunits. In the app, hover over a bar to inspect an individual hour.

[![Timeline showing Core 110k and Erkal repeats from 25 to 29 December, with a shaded gap in monitoring](docs/timeline.webp)](docs/timeline.webp)

## Getting started

1. Extract the whole ZIP to a writable folder outside BOINC. Use a separate folder for each PC.
2. Use Python 3.8 or newer with Tk and SQLite. A current Python 3 desktop installation is recommended. No pip packages or administrator rights are needed.
3. On Windows, double-click **Open-monitor.cmd**. Keep the console minimised. On Linux, open a terminal in the extracted folder and run `python3 -B dashboard.py`. Some Linux distributions package Tk separately as `python3-tk`. The desktop has been tested on Windows.
4. Click **Start monitoring**. If the monitor cannot find BOINC, select the data folder containing client_state.xml. The usual locations are C:\ProgramData\BOINC and /var/lib/boinc-client. Your account needs read access. To select a custom folder manually use `python dashboard.py --boinc-dir "path to folder"`.
5. Leave the dashboard minimised while BOINC runs. It polls every 10 seconds and updates the display every 15 seconds. **Refresh** updates the display from the database. Double-click a group for local WU names, seeds and outcomes.
6. **Stop monitoring** pauses collection. To resume, reopen the same folder and click **Start monitoring**. Previously recorded WUs stay in the database. Closing the dashboard stops its collector. It does not run automatically after a reboot.

## Arrival timeline

Click **Timeline** and hover over a bar to see the count and repeat rate for that period. Filter by workload or choose the last day or week. A repeat is measured against all earlier observations even when the graph shows a shorter period. Timestamps come from BOINC receipt times on the local clock. The lower bars include all classified arrivals in the selected workload. Shading marks time outside recorded watch sessions. Arrivals recovered from the queue may appear there. WUs without usable timestamps are omitted. Times at the edges may cover partial hours.

**Save SVG** exports the current graph with dates and local times. Open it in a browser for hover details. Use the text summary instead if you prefer to keep your activity times private.

## Sharing your figures

Click **Share summary**, review the text, then click **Save share-summary.txt**. This replaces the previous summary in this folder. You can paste the text on the forum. Nothing is uploaded. Keep the data folder and any detailed logs, exports or screenshots private. They can contain task identifiers, file names, parameters and times.

## Reading the dashboard

- **WUs** counts different classified workunits seen in the queue, including any already waiting when monitoring began. BOINC replicas of one WU count once. Unclassified WUs are excluded and counted in the footer.
- **Extra copies** counts each appearance after the first. A group with 10 WUs contributes 9 repeats. The repeat rate divides these extras by classified WUs. Workunits can take different amounts of time and energy to run.
- **Matches** require the same project, app, version, ordered parameters and SHA-256 hashes of the logical input files. For four reviewed Lua files the simulation uses the fixed seed 34086709. The monitor accounts for this only when the script matches a reviewed hash. Other scripts retain the supplied seed and are grouped under Other.
- **Starts** requires a recorded task start. For each start, **Last 50**, **Last 500** and **All prior** count matches among earlier recorded successful finishes of the same workload. A finish must agree with a successful job log entry within one second. Each workload has its own history. The v1.96 subtotal sums the individual workloads. Gaps in collection or missing logs can reduce coverage.
- A local successful exit does not establish server validation. Matching inputs alone do not guarantee identical outputs across operating systems or hardware.
- If the last poll goes stale, check whether the collector is still running. XML errors count polling problems, not BOINC computation failures.

## Existing monitors and headless computers

To view an existing single-PC database without starting a collector, run `python dashboard.py --view "path to monitor.sqlite"`. Closing a viewer leaves the original collector running.

For Linux without a graphical desktop, run the following commands from the extracted directory. Use Ctrl+C to stop watching. The second command also works in a separate terminal while the monitor runs. Use one collector per database.

```sh
python3 -B mw_dup_monitor.py watch --host local --no-slot-stderr
python3 -B dashboard.py --summary data/local.sqlite
```

The dashboard stores private records in data/local.sqlite using the alias local. It reads client_state.xml, local project files, BOINC event logs and the MilkyWay job log. The dashboard disables slot stderr inspection. The advanced command-line collector supports additional options, including optional slot build information. Use `--no-slot-stderr` as shown above.

## Testing

Run `python -B -m unittest discover -s tests -b` in the extracted directory. The tests use synthetic BOINC data in temporary folders. The desktop test requires a graphical session with Tk.

## Thanks

Thanks to Link for suggesting the last-50 comparison, Ian & Steve C. ([@IanSteveC](https://github.com/IanSteveC)) for reporting repeats, Pavel Rosicky ([@ahorek](https://github.com/ahorek)) and his team for identifying the fixed Lua seed and suggesting server-side detection, and gimmyk for explaining convergence.
