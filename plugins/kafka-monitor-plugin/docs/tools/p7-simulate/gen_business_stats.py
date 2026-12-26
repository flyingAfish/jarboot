# -*- coding: utf-8 -*-
"""生成业务统计快照（JSONL，每分钟一条，当天累计语义）。"""
import datetime as dt
import json
import os
import random

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "business-data")
TZ = dt.timezone(dt.timedelta(hours=8))
TODAY = dt.datetime.now(TZ).date()
NOW_MINUTE = dt.datetime.now(TZ).hour * 60 + dt.datetime.now(TZ).minute

HOSTS = {
    "hadoop02": {"factor": 0.95, "seed": 11},
    "hadoop03": {"factor": 1.18, "seed": 27},
}
PREFIX_FACTOR = {"ydf": 1.0, "gtt": 0.78, "hhy": 0.55}


def day_minutes(date):
    if date == TODAY:
        return NOW_MINUTE + 1
    return 1440


def build_lines(host, prefix, date):
    rnd = random.Random(f"{host}-{prefix}-{date}-{HOSTS[host]['seed']}")
    factor = HOSTS[host]["factor"] * PREFIX_FACTOR[prefix]
    active_prod = active_cons = active_fail = 0
    maul_prod = maul_cons = maul_fail = 0
    # 小数进位：低流量 Topic 每分钟只生产 1~3 条，直接取整会把滞后放大到 50%
    active_carry = 0.0
    maul_carry = 0.0
    lines = []
    for minute in range(day_minutes(date)):
        if minute > 0:
            da = max(1, int(round(rnd.uniform(1.2, 3.4) * factor)))
            dm = max(8, int(round(rnd.uniform(22, 42) * factor)))
            active_prod += da
            maul_prod += dm
            # 每分钟消费量略低于生产量（消费持续追赶但始终落后）
            active_carry += da * rnd.uniform(0.86, 0.95)
            maul_carry += dm * rnd.uniform(0.86, 0.95)
            ac = int(active_carry)
            mc = int(maul_carry)
            active_carry -= ac
            maul_carry -= mc
            active_cons = min(active_prod, active_cons + ac)
            maul_cons = min(maul_prod, maul_cons + mc)
            if rnd.random() < 0.012:
                active_fail += 1
            if rnd.random() < 0.02:
                maul_fail += 1
        moment = dt.datetime(date.year, date.month, date.day, minute // 60, minute % 60, 0, tzinfo=TZ)
        line = {
            "date": date.isoformat(),
            "updateTime": moment.strftime("%Y-%m-%d %H:%M:%S"),
            "updateTs": int(moment.timestamp() * 1000),
            "consumeSuccess": {
                f"{prefix}.user.active.summary": active_cons,
                f"{prefix}.user.maul.info": maul_cons,
            },
            "produceSuccess": {
                f"{prefix}.user.active.summary": active_prod,
                f"{prefix}.user.maul.info": maul_prod,
            },
            "produceFail": {
                f"{prefix}.user.active.summary": active_fail,
                f"{prefix}.user.maul.info": maul_fail,
            },
        }
        lines.append(json.dumps(line, ensure_ascii=False, separators=(",", ":")))
    return lines


def main():
    start = dt.date(2026, 12, 1)
    days = [start + dt.timedelta(days=i) for i in range((TODAY - start).days + 1)]
    total_files = 0
    total_bytes = 0
    for host in HOSTS:
        for prefix in PREFIX_FACTOR:
            target = os.path.join(OUT, host, prefix)
            os.makedirs(target, exist_ok=True)
            for date in days:
                lines = build_lines(host, prefix, date)
                path = os.path.join(target, date.isoformat() + ".jsonl")
                with open(path, "w", encoding="utf-8", newline="\n") as fp:
                    fp.write("\n".join(lines))
                    fp.write("\n")
                total_files += 1
                total_bytes += os.path.getsize(path)
                print(f"{host}/{prefix}/{date}.jsonl lines={len(lines)} "
                      f"last={lines[-1][:120]}")
    print(f"FILES={total_files} BYTES={total_bytes} DAYS={len(days)}")


if __name__ == "__main__":
    main()
