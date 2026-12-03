"""Optional Linux measurements of the SDK host; never simulator robot measurements."""

from pathlib import Path


class SystemSampler:
    def __init__(self) -> None:
        self.previous: tuple[int, int] | None = None

    def read(self) -> dict[str, float | str]:
        values: dict[str, float | str] = {"measurement_source": "sdk_host"}
        try:
            parts = [int(v) for v in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
            total, idle = sum(parts), parts[3] + parts[4]
            if self.previous and total > self.previous[0]:
                values["cpu_percent"] = max(
                    0.0,
                    min(100.0, 100 * (1 - (idle - self.previous[1]) / (total - self.previous[0]))),
                )
            self.previous = total, idle
        except (OSError, ValueError, IndexError):
            pass
        try:
            memory = dict(
                (line.split()[0].rstrip(":"), int(line.split()[1]))
                for line in Path("/proc/meminfo").read_text().splitlines()
            )
            if memory["MemTotal"] > 0:
                values["memory_percent"] = max(
                    0.0, min(100.0, 100 * (1 - memory["MemAvailable"] / memory["MemTotal"]))
                )
        except (OSError, ValueError, KeyError, IndexError):
            pass
        # Source labels are OS interface names, not an inferred robot sensor identity.
        for path in sorted(Path("/sys/class/power_supply").glob("*/capacity"))[:8]:
            try:
                if (path.parent / "type").read_text().strip() == "Battery":
                    value = float(path.read_text())
                    if 0 <= value <= 100:
                        values["battery_percent"] = value
                        values["measurement_source"] = (
                            str(values["measurement_source"]) + "; battery=" + path.parent.name[:40]
                        )
                        break
            except (OSError, ValueError):
                continue
        for path in sorted(Path("/sys/class/thermal").glob("thermal_zone*/temp"))[:8]:
            try:
                value = float(path.read_text()) / 1000
                if -50 <= value <= 200:
                    values["temperature_c"] = value
                    values["measurement_source"] = (
                        str(values["measurement_source"]) + "; temperature=" + path.parent.name[:40]
                    )
                    break
            except (OSError, ValueError):
                continue
        return values
