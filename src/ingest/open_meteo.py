"""Download hourly historical weather from Open-Meteo into the bronze landing volume."""

import datetime as dt, json, time, requests
from pathlib import Path
from typing import Any
from src.config import OPEN_METEO_URL, WEATHER_VARS, LANDING, CALLS_PER_HOUR

Cell = dict[str, Any]   # {"cell_id", "lat", "lon"}: the grid cell; {"req_lat", "req_lon"}: the point to request it by
OUT = Path(LANDING, "weather")


def call_weight(n_locations: int, start: str, end: str) -> float:
    """How many API calls Open-Meteo counts for one request (more than 14 days or 10 variables cost extra)."""
    days = (dt.date.fromisoformat(end) - dt.date.fromisoformat(start)).days + 1
    return n_locations * max(1.0, days / 14) * max(1.0, len(WEATHER_VARS) / 10)


def fetch(lats: list[float], lons: list[float], start: str, end: str, hourly: list[str] = WEATHER_VARS,
          tries: int = 6) -> list[dict]:
    """One request for several locations. Times come back in UTC. Always returns a list."""
    params = {"latitude": ",".join(f"{x:.4f}" for x in lats), "longitude": ",".join(f"{x:.4f}" for x in lons),
              "start_date": start, "end_date": end, "hourly": ",".join(hourly), "timezone": "GMT"}
    for i in range(tries):
        try:
            r = requests.get(OPEN_METEO_URL, params=params, timeout=300)
            if r.status_code == 429:
                reason = r.json().get("reason", "")
                if "Daily" in reason:
                    raise RuntimeError(f"Open-Meteo daily limit reached, run again tomorrow: {reason}")
                wait = 600 if "Hourly" in reason else 60 * (i + 1)
                print(f"rate limited ({reason}), waiting {wait} s")
                time.sleep(wait)
                continue
            r.raise_for_status()
            data = r.json()
            return data if isinstance(data, list) else [data]
        except requests.RequestException:
            if i == tries - 1:
                raise
            time.sleep(2 ** i)
    raise RuntimeError("Open-Meteo request failed after retries")


def _save(cells: list[Cell], start: str, end: str, path: Path) -> int:
    """Fetch all cells for one period and write one JSON line per cell, exactly as returned plus the cell id."""
    rows = fetch([c["req_lat"] for c in cells], [c["req_lon"] for c in cells], start, end)
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    lines = []
    for cell, row in zip(cells, rows):
        # Each request point was chosen because it snaps to this cell; make sure it still does.
        if abs(row["latitude"] - cell["lat"]) > 0.001 or abs(row["longitude"] - cell["lon"]) > 0.001:
            raise ValueError(f"cell {cell['cell_id']} came back as {row['latitude']}, {row['longitude']}")
        lines.append(json.dumps({"_cell_id": cell["cell_id"], "_start": start, "_end": end,
                                 "_requested_at": now, **row}))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines))
    return len(lines)


def download_history(cells: list[Cell], start: str, end: str) -> int:
    """Initial load: one request per year for all cells. Years already on disk are skipped,
    so the download can be stopped and resumed. Waits between requests to respect the hourly limit."""
    saved, year = 0, dt.date.fromisoformat(start).year
    while year <= dt.date.fromisoformat(end).year:
        y_start, y_end = max(start, f"{year}-01-01"), min(end, f"{year}-12-31")
        path = OUT / "history" / f"{y_start}_{y_end}.json"
        if path.exists():
            print(f"{path.name} already downloaded, skipped")
        else:
            saved += _save(cells, y_start, y_end, path)
            weight = call_weight(len(cells), y_start, y_end)
            wait = weight * 3600 / CALLS_PER_HOUR if year < dt.date.fromisoformat(end).year else 0
            print(f"{path.name}: {len(cells)} cells saved (~{weight:.0f} API calls), waiting {wait:.0f} s")
            time.sleep(wait)
        year += 1
    return saved


def download_recent(cells: list[Cell], start: str, end: str) -> int:
    """Daily load: the last few days for all cells, in a new folder named by the run time."""
    path = OUT / time.strftime("%Y-%m-%d_%H%M%S") / f"{start}_{end}.json"
    n = _save(cells, start, end, path)
    print(f"weather: {n} cells, {start} to {end}, saved to {path}")
    return n
