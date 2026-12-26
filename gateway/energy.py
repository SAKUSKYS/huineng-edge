"""Park PV (410 kWp DC / 350 kW AC), battery and microgrid simulation."""

from datetime import datetime, timezone
from math import cos, floor, pi, radians, sin


DAY_MS = 86_400_000
LAT, LON = 31.227, 121.511
TILT = radians(25)  # South-facing panels.
BATTERY_KWH, EFFICIENCY = 480, 0.94
CHARGE_KW = 77.5
DISCHARGE_KW = CHARGE_KW * 4 * EFFICIENCY ** 2 / 3.5


def panel_irradiance(timestamp, hour, ordinal):
    declination = 0.4093 * sin((ordinal - 81) * 2 * pi / 365.25)
    angle = radians((hour + LON / 15 - 8 - 12) * 15)
    lat = radians(LAT)
    south = cos(declination) * cos(angle)
    up = sin(lat) * sin(declination) + cos(lat) * south
    if up <= 0:
        return 0
    day, phase = timestamp / DAY_MS, LON * 11.3 + LAT * 8.9
    clouds = (0.35 + 0.19 * sin(day * 1.7 + phase) + 0.14 * cos(day * 5.1 - phase)
              + 0.06 * sin(day * 11 + phase))
    clouds = min(0.88, max(0.04, clouds))
    ghi = 1075 * up ** 1.18 * (1 - 0.62 * clouds ** 1.28)
    north = cos(lat) * sin(declination) - sin(lat) * south
    incidence = up * cos(TILT) - north * sin(TILT)
    diffuse = ghi * (0.18 + 0.64 * clouds)
    direct = (ghi - diffuse) * max(0, incidence) / up
    sky = diffuse * (1 + cos(TILT)) / 2
    reflected = 0.18 * ghi * (1 - cos(TILT)) / 2
    return min(1400, floor(direct + sky + reflected + 0.5))


def ac_output(irradiance):
    return round(min(350, irradiance / 1000 * 410 * 0.86), 3)


def solar_power(timestamp, hour, ordinal):
    return ac_output(panel_irradiance(timestamp, hour, ordinal))


def energy_measurements(timestamp):
    """Sample the array and storage controller once, including inverter clipping."""
    local = timestamp + 8 * 3_600_000
    elapsed = local % DAY_MS
    hour = elapsed / 3_600_000
    ordinal = datetime.fromtimestamp(local / 1000, timezone.utc).timetuple().tm_yday
    irradiance = panel_irradiance(timestamp, (elapsed // 1000) / 3600, ordinal)
    charged = max(0, min(hour, 14) - 10) * CHARGE_KW * EFFICIENCY
    discharged = max(0, min(hour, 21) - 17.5) * DISCHARGE_KW / EFFICIENCY
    battery = -CHARGE_KW if 10 <= hour < 14 else round(DISCHARGE_KW, 3) if 17.5 <= hour < 21 else 0
    soc = round(28 + (charged - discharged) / BATTERY_KWH * 100, 3)
    return irradiance, ac_output(irradiance), battery, soc


def power_balance(load_kw, solar, battery, soc):
    """Positive battery power means discharge. Positive grid power means import."""
    return dict(solarKw=solar, loadKw=load_kw, batteryKw=battery, gridKw=round(load_kw - solar - battery, 3), soc=soc)


def energy_frame(timestamp, load_kw):
    _, solar, battery, soc = energy_measurements(timestamp)
    return power_balance(load_kw, solar, battery, soc)
