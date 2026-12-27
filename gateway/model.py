"""Station point catalog, standalone demo, and gateway-only instruments."""

import math
from functools import lru_cache
from random import Random

from gateway.energy import EFFICIENCY, energy_measurements


LEGACY_DEVICE_NAMES = {
    "in1": "1号进线", "out1": "动力回路", "out2": "照明回路", "out3": "空调回路", "out4": "低压备用出线",
    "hv-in": "10 kV 进线柜", "hv-pt": "10 kV PT 柜", "hv-t1": "1号主变馈线柜", "hv-spare": "10 kV 备用出线柜",
}
DEVICE_NAMES = {**LEGACY_DEVICE_NAMES, "pv1": "屋顶光伏逆变器", "ess1": "储能系统"}
MEASURES = {
    "u": ("线电压", "V"),
    "i": ("电流", "A"),
    "p": ("有功功率", "kW"),
    "s": ("开关状态", ""),
    "ia": ("Ia", "A"), "ib": ("Ib", "A"), "ic": ("Ic", "A"),
    "uab": ("Uab", "kV"), "ubc": ("Ubc", "kV"), "uca": ("Uca", "kV"),
    "ua": ("A 相电压", "V"), "ub": ("B 相电压", "V"), "uc": ("C 相电压", "V"),
    "vab": ("AB 线电压", "V"), "vbc": ("BC 线电压", "V"), "vca": ("CA 线电压", "V"),
    "q": ("无功功率", "kvar"), "kva": ("视在功率", "kVA"), "pf": ("功率因数", ""),
    "f": ("频率", "Hz"), "temp": ("设备温度", "℃"),
    "thdu": ("电压总谐波畸变率", "%"), "thdi": ("电流总谐波畸变率", "%"),
    "unbu": ("三相电压不平衡度", "%"), "unbi": ("三相电流不平衡度", "%"),
    "rpm": ("电机转速", "rpm"), "torque": ("轴扭矩", "N·m"), "vibration": ("振动速度", "mm/s"),
    "lux": ("工作面照度", "lx"), "dimming": ("调光比例", "%"),
    "supply": ("冷冻水供水温度", "℃"), "ret": ("冷冻水回水温度", "℃"), "flow": ("冷冻水流量", "m³/h"),
    "udc": ("直流电压", "V"), "idc": ("直流电流", "A"), "pdc": ("直流功率", "kW"),
    "irr": ("组件面辐照度", "W/m²"), "panel": ("组件温度", "℃"), "eff": ("逆变效率", "%"),
    "soc": ("荷电状态", "%"), "soh": ("电池健康度", "%"),
    "vmin": ("单体最低电压", "V"), "vmax": ("单体最高电压", "V"),
    "tmin": ("单体最低温度", "℃"), "tmax": ("单体最高温度", "℃"),
    "insulation": ("绝缘电阻", "kΩ"),
}
LEGACY_POINT_IDS = tuple(
    f"{device}.{measure}"
    for device, measures in (
        ("in1", ("u", "i", "p", "s")), ("out1", ("i", "s")), ("out2", ("i", "s")), ("out3", ("i", "s")),
        ("in1", ("ia", "ib", "ic")), ("out1", ("ia", "ib", "ic", "p")), ("out2", ("ia", "ib", "ic", "p")),
        ("out3", ("ia", "ib", "ic", "p")), ("out4", ("ia", "ib", "ic", "p", "s")),
        ("hv-in", ("ia", "ib", "ic", "s")), ("hv-pt", ("uab", "ubc", "uca")),
        ("hv-t1", ("ia", "ib", "ic", "s")), ("hv-spare", ("ia", "ib", "ic", "s")),
    )
    for measure in measures
)

HV_FEEDERS = ("hv-in", "hv-t1", "hv-spare")
COMMON = ("q", "kva", "pf", "f", "temp")
LV_METER = ("ua", "ub", "uc", "vab", "vbc", "vca", *COMMON, "thdu", "thdi", "unbu", "unbi")
CONVERTER = ("u", "i", "ia", "ib", "ic", "p", "s", *COMMON, "udc", "idc", "pdc")
ADDITIONAL_MEASURES = {
    "in1": LV_METER,
    "out1": (*LV_METER, "rpm", "torque", "vibration"),
    "out2": (*LV_METER, "lux", "dimming"),
    "out3": (*LV_METER, "supply", "ret", "flow"),
    "out4": (*LV_METER, "i"),
    **{d: ("i", "p", *COMMON, "thdi") for d in HV_FEEDERS},
    "hv-pt": ("f", "temp", "thdu"),
    "pv1": (*CONVERTER, "irr", "panel", "eff"),
    "ess1": (*CONVERTER, "soc", "soh", "vmin", "vmax", "tmin", "tmax", "insulation"),
}
POINT_IDS = LEGACY_POINT_IDS + tuple(
    f"{device}.{measure}"
    for device, measures in ADDITIONAL_MEASURES.items()
    for measure in measures
)


@lru_cache(maxsize=4096)
def _level(index, channel):
    # Coordinate-based seed: replay and historical queries are independent
    # of request order, process lifetime and the publisher's polling period.
    return Random(index * 64 + channel).random() * 2 - 1


def _ramp(value):
    t = min(1, max(0, value))
    return t * t * (3 - 2 * t)


def _drift(seconds, period, channel):
    slot, elapsed = divmod(seconds, period)
    a = _level(slot, channel)
    return a + (_level(slot + 1, channel) - a) * _ramp(elapsed / period)


def _workload(seconds, scenario):
    day, elapsed = divmod(seconds + 8 * 3600, 86400)
    hour = elapsed / 3600
    # Stagger the shifts, reduce weekend production and retain the overnight
    # base load. Lighting leads the machines, cooling trails their heat load.
    start = 6.85 + .24 * _level(day, 1)
    finish = 18.1 + .48 * _level(day, 2)
    staffed = _ramp((hour - start) / 1.1) * _ramp((finish - hour) / 1.3)
    lunch = _ramp((hour - 11.45) / .44) * _ramp((13.32 - hour) / .53)
    weekday = (day + 3) % 7
    activity = (.63 if weekday == 5 else .37 if weekday == 6 else .94) + .06 * _level(day, 3)
    work = staffed * activity * (1 - .49 * lunch)
    occupied = _ramp((hour - start + .55) / .65) * _ramp((finish + 1 - hour) / 1.1)
    heat = _ramp((hour - 7.9) / 5.6) * _ramp((20.6 - hour) / 4.8)

    # Short production batches have different start times, durations and
    # ramp rates. Slow process drift and fast sensor noise are independent.
    batch, phase = divmod(seconds, 247)
    phase -= 30 + 22 * _level(batch, 4)
    cycle = _ramp(phase / 8) * _ramp((131 + 51 * _level(batch, 5) - phase) / 12)
    drive = (2.8 * _drift(seconds, 530, 6) + 1.6 * _drift(seconds, 27, 7)
             + .72 * _drift(seconds, 5, 8) + .37 * _level(seconds, 9))
    motor = 43 + 21 * work + (4.6 + 1.8 * _level(batch, 10)) * cycle + drive
    lighting = (24.6 + occupied * (9.2 * activity + 3.3 * (1 - heat))
                + 1.65 * _drift(seconds, 814, 11) + .64 * _drift(seconds, 42, 12)
                + .23 * _level(seconds, 13))
    cooling = (39.5 + 6 * work + 6.5 * heat + 2.1 * _drift(seconds, 1140, 14)
               + 1.7 * _drift(seconds, 91, 15) + .54 * _drift(seconds, 12, 16)
               + .25 * _level(seconds, 17))

    # Only an explicit fault command should cross a configured alarm limit.
    motor = 157 + .55 * drive if scenario == "overload" else min(75, max(38, motor))
    lighting = 56 + _drift(seconds, 17, 18) if scenario == "lighting_overload" else min(40, max(23, lighting))
    cooling = 78 + _drift(seconds, 25, 19) if scenario == "cooling_overload" else min(56, max(37, cooling))
    return round(motor, 1), round(lighting, 1), round(cooling, 1)


def legacy_sampled_values(tick, scenario):
    seconds = tick // 1000
    motor, lighting, cooling = _workload(seconds, scenario)
    current = round(motor + lighting + cooling, 1)
    voltage = round(397.4 - .025 * (current - 119) + 1.35 * _drift(seconds, 661, 20)
                    + .48 * _drift(seconds, 51, 21) + .19 * _level(seconds, 22), 1)
    values = {
        "in1.u": voltage, "in1.i": current, "in1.s": 1,
        "out1.i": motor, "out1.s": 1,
        "out2.i": lighting, "out2.s": 1,
        "out3.i": cooling, "out3.s": 1,
        "hv-in.s": 1, "hv-t1.s": 1, "hv-spare.s": 0, "out4.s": 0,
    }
    for measure, offset in (("uab", 0.03), ("ubc", -0.01), ("uca", 0.01)):
        values[f"hv-pt.{measure}"] = round(voltage / 40 + offset, 2)

    feeders = (("out1", motor, 0.87, 0.03), ("out2", lighting, 0.96, 0.07), ("out3", cooling, 0.85, 0.04))
    for measure, phase in (("ia", 1), ("ib", -0.8), ("ic", -0.2)):
        incoming = 0
        for device, average, _, imbalance in feeders:
            phase_current = round(average * (1 + phase * imbalance), 1)
            values[f"{device}.{measure}"] = phase_current
            incoming += phase_current
        values[f"in1.{measure}"] = round(incoming, 1)
        values[f"hv-in.{measure}"] = values[f"hv-t1.{measure}"] = round(incoming * 0.04, 2)
        values[f"hv-spare.{measure}"] = values[f"out4.{measure}"] = 0
    for device, average, power_factor, _ in feeders:
        values[f"{device}.p"] = round(voltage * average * math.sqrt(3) * power_factor / 1000, 1)
    values["in1.p"] = round(sum(values[f"{device}.p"] for device, *_ in feeders), 1)
    values["out4.p"] = 0
    return values


def _imbalance(phases):
    """Maximum deviation from the three-phase mean, in percent."""
    mean = sum(phases) / 3
    return round(100 * max(abs(x - mean) for x in phases) / mean, 2) if mean else 0


def _distribution(values, seconds, ambient):
    # The original model meters the three loads behind an ideal 10/0.4 kV
    # transformer. PV and storage connect separately at the park boundary.
    frequency = round(50 + .026 * _drift(seconds, 127, 23) + .009 * _drift(seconds, 11, 24)
                      + .003 * _level(seconds, 25), 3)
    distortion = 1.03 + .004 * values["in1.i"] + .08 * _drift(seconds, 83, 26)
    values["out4.i"] = 0
    for device, rated, harmonics in (("in1", 205, 4), ("out1", 140, 5), ("out2", 45, 12),
                                     ("out3", 62, 7), ("out4", 62, 0)):
        closed = values[f"{device}.s"]
        current, power = values[f"{device}.i"], values[f"{device}.p"]
        load = current / rated
        apparent = math.sqrt(3) * values["in1.u"] * current / 1000
        values[f"{device}.kva"] = round(apparent, 3)
        values[f"{device}.q"] = round(math.sqrt(apparent ** 2 - power ** 2), 3)
        values[f"{device}.pf"] = round(power / apparent, 3) if apparent else 0
        values[f"{device}.f"] = frequency * closed
        values[f"{device}.temp"] = round(ambient + 3 + 23 * load ** 2, 1)
        values[f"{device}.thdu"] = round((distortion + 0.03 * harmonics * load) * closed, 2)
        values[f"{device}.thdi"] = round(harmonics * (0.76 + 0.55 * load), 2)

        # Load-side PTs. Unequal conductor drops with 120° between phases.
        currents = [values[f"{device}.i{phase}"] for phase in "abc"]
        nominal = values["in1.u"] / math.sqrt(3)
        phases = [round((nominal + 0.01 * (current - i) + offset) * closed, 2)
                  for i, offset in zip(currents, (-0.7, 0.4, 0.3))]
        for phase, voltage in zip("abc", phases):
            values[f"{device}.u{phase}"] = voltage
        for line, x, y in zip(("ab", "bc", "ca"), phases, phases[1:] + phases[:1]):
            values[f"{device}.v{line}"] = round(math.sqrt(x * x + x * y + y * y), 2)
        values[f"{device}.unbu"] = _imbalance(phases)
        values[f"{device}.unbi"] = _imbalance(currents)

    for device in HV_FEEDERS:
        closed = values[f"{device}.s"]
        current = round(values["in1.i"] * 0.04 * closed, 2)
        values[f"{device}.i"] = current
        values[f"{device}.temp"] = round(ambient + 2 + 14 * (current / 8.2) ** 2, 1)
        for measure in ("p", "q", "kva", "pf", "f", "thdi"):
            values[f"{device}.{measure}"] = values[f"in1.{measure}"] * closed
    values["hv-pt.f"] = frequency
    values["hv-pt.temp"] = round(ambient + 4, 1)
    values["hv-pt.thdu"] = round(distortion * 0.8, 2)


def _workshop(values, irradiance):
    # Four-pole induction motor, nominal mechanical efficiency 91%.
    motor = values["out1.p"]
    speed = round(30 * values["out1.f"] - 0.82 * motor)
    values["out1.rpm"] = speed
    values["out1.torque"] = round(motor * 0.91 * 30_000 / (math.pi * speed), 1)
    values["out1.vibration"] = round(0.8 + 0.0005 * motor ** 2, 2)
    dimming = min(100, round(100 * values["out2.p"] / 30, 1))
    values["out2.dimming"] = dimming
    values["out2.lux"] = round(6.5 * dimming + 0.15 * irradiance)

    # Chiller COP 3.6. Water carries 1.163 kW per m³/h and kelvin.
    cooling = values["out3.p"]
    flow = round(8 + 0.32 * cooling, 2)
    supply = round(6.5 + 0.018 * cooling, 2)
    values["out3.flow"] = flow
    values["out3.supply"] = supply
    values["out3.ret"] = round(supply + 3.6 * cooling / (1.163 * flow), 2)


def _converter(values, device, power, dc_power, dc_voltage, temperature):
    # AC breaker remains closed in standby. The PCS is set to zero reactive
    # power. AC currents are RMS magnitudes, DC current follows the power sign.
    voltage = values["in1.u"]
    current = round(abs(power) * 1000 / (math.sqrt(3) * voltage), 3)
    values[f"{device}.s"] = 1
    values[f"{device}.f"] = values["in1.f"]
    values[f"{device}.u"] = voltage
    values[f"{device}.p"] = power
    values[f"{device}.q"] = 0
    values[f"{device}.kva"] = abs(power)
    values[f"{device}.pf"] = 1 if power else 0
    for measure in ("i", "ia", "ib", "ic"):
        values[f"{device}.{measure}"] = current
    values[f"{device}.pdc"] = round(dc_power, 3)
    values[f"{device}.udc"] = dc_voltage
    values[f"{device}.idc"] = round(dc_power * 1000 / dc_voltage, 3) if dc_voltage else 0
    values[f"{device}.temp"] = round(temperature, 1)


def bound_values(tick, bindings):
    """Generate a common electrical state but publish only this channel's devices."""
    if bindings and bindings[0]["deviceId"] in LEGACY_DEVICE_NAMES:
        owned = {b["deviceId"] for b in bindings}
        return {p: value for p, value in sampled_values(tick, "normal").items()
                if p.partition(".")[0] in owned}
    irradiance, _, battery, soc = energy_measurements(tick)
    seconds = tick // 1000
    ambient = 21 + 0.008 * irradiance + .6 * _drift(seconds, 1663, 27)
    # Common bus readings are internal inputs, not points owned by this gateway.
    values = {"in1.u": round(397.4 + 1.35 * _drift(seconds, 661, 20), 1),
              "in1.f": round(50 + .026 * _drift(seconds, 127, 23), 3)}
    for binding in bindings:
        device, rated = binding["deviceId"], binding["ratedKw"]
        if binding["model"] == "solar-inverter":
            dc = binding.get("dcKwp", rated * 410 / 350)
            power = round(min(rated, irradiance / 1000 * dc * 0.86), 3)
            panel = round(ambient + 0.031 * irradiance, 1)
            voltage = round(750 - 2.1 * (panel - 25), 1) if power else 0
            efficiency = 0.95 + 0.03 * min(1, power / (rated * 0.35)) if power else 0
            _converter(values, device, power, power / efficiency if power else 0, voltage,
                       ambient + 28 * power / rated)
            values[f"{device}.irr"] = irradiance
            values[f"{device}.panel"] = panel
            values[f"{device}.eff"] = round(efficiency * 100, 2)
        elif binding["model"] == "battery-storage":
            power = round(battery * rated / 80, 3)
            dc_power = power * EFFICIENCY if power < 0 else power / EFFICIENCY
            per_unit = dc_power * 80 / rated
            cell = 3.16 + 0.0024 * soc - 0.0003 * per_unit
            temperature = ambient + 0.05 * abs(per_unit)
            _converter(values, device, power, dc_power, round(240 * cell, 2), temperature + 3)
            values.update({f"{device}.soc": soc, f"{device}.soh": 98.6,
                           f"{device}.vmin": round(cell - 0.009, 3), f"{device}.vmax": round(cell + 0.009, 3),
                           f"{device}.tmin": round(temperature - 0.8, 1), f"{device}.tmax": round(temperature + 1.2, 1),
                           f"{device}.insulation": round(2200 - 7 * (temperature - 20))})
        else:
            raise ValueError("不支持的仿真设备型号")
    del values["in1.u"], values["in1.f"]
    return values


def sampled_values(tick, scenario):
    """Complete gateway simulation at one acquisition time, never used for ingest."""
    if scenario == "offline":
        return {}
    values = legacy_sampled_values(tick, scenario)
    irradiance, solar, battery, soc = energy_measurements(tick)
    ambient = 21 + 0.008 * irradiance + .6 * _drift(tick // 1000, 1663, 27)
    _distribution(values, tick // 1000, ambient)
    _workshop(values, irradiance)

    panel = round(ambient + 0.031 * irradiance, 1)
    voltage = round(750 - 2.1 * (panel - 25), 1) if solar else 0
    efficiency = 0.95 + 0.03 * min(1, solar / 120) if solar else 0
    _converter(values, "pv1", solar, solar / efficiency if solar else 0, voltage, ambient + 0.08 * solar)
    values["pv1.irr"] = irradiance
    values["pv1.panel"] = panel
    values["pv1.eff"] = round(efficiency * 100, 2)

    # 240 series cells. Charging raises terminal voltage and discharge lowers it.
    dc_power = battery * EFFICIENCY if battery < 0 else battery / EFFICIENCY
    cell = 3.16 + 0.0024 * soc - 0.0003 * dc_power
    temperature = ambient + 0.05 * abs(dc_power)
    _converter(values, "ess1", battery, dc_power, round(240 * cell, 2), temperature + 3)
    values["ess1.soc"] = soc
    values["ess1.soh"] = 98.6
    values["ess1.vmin"] = round(cell - 0.009, 3)
    values["ess1.vmax"] = round(cell + 0.009, 3)
    values["ess1.tmin"] = round(temperature - 0.8, 1)
    values["ess1.tmax"] = round(temperature + 1.2, 1)
    values["ess1.insulation"] = round(2200 - 7 * (temperature - 20))
    return values
