"""拆开一个 RB V2 会话文件：头部 / 记录流（含 241 系统、242 事件、243 跑次）/ 尾部。

用法：python script/inspect_session.py <file.bin> [--records] [--profile]

只依赖标准库，用来对照手机 App 写出来的文件和我们自己写的有哪些字段不同。

`--profile` 额外打印速度 / 里程剖面，并做一次速度单位自检：用相邻两点的 GPS
位移反算速度，和记录里存的速度比，中位数应当约等于 1.000（单位写错会整体
偏几个数量级，见 doc/racebox-parsing.md §3.2）。
"""
import math
import struct
import sys

PREFIX_KEY = 0
PREFIX_SYSTEM = 240
PREFIX_EVENT = 242
PREFIX_RUN_START = 243


def haversine_m(a, b):
    """两点球面距离（米）。a / b 是 (lat, lng)，单位度。"""
    r = 6371000.0
    lat1, lon1, lat2, lon2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    dlat, dlon = lat2 - lat1, lon2 - lon1
    h = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * r * math.asin(math.sqrt(h))


def profile(pts, step=2.0):
    """速度 / 里程剖面 + 速度单位自检。

    itow 是 GPS 周内毫秒，按相邻差值累加（跨周会回绕，用有符号差值补回来）。
    """
    rows = []
    t = dist = 0.0
    for i in range(1, len(pts)):
        dt = (pts[i][0] - pts[i - 1][0]) & 0xFFFFFFFF
        if dt > 0x7FFFFFFF:
            dt -= 0x100000000
        t += dt / 1000.0
        dist += haversine_m((pts[i - 1][1] / 1e7, pts[i - 1][2] / 1e7),
                            (pts[i][1] / 1e7, pts[i][2] / 1e7))
        rows.append((t, pts[i][4] / 1000.0 * 3.6, dist))
    if not rows:
        print("  没有采样点，跳过剖面")
        return

    print("   时间(s)  速度(km/h)  累计里程(m)")
    last = -1e9
    for t, kmh, d in rows:
        if t - last >= step:
            print(f"   {t:7.1f}   {kmh:8.2f}   {d:11.1f}")
            last = t

    print("   --- 首次达到 ---")
    for thr in (30, 60, 80, 100):
        hit = next((r for r in rows if r[1] >= thr), None)
        print(f"   {thr:>3} km/h: " + (f"t={hit[0]:.2f}s 里程={hit[2]:.1f}m" if hit
                                     else f"未达到（最高 {max(r[1] for r in rows):.2f}）"))
    for thr in (18.288, 100, 200, 400, 1000):
        hit = next((r for r in rows if r[2] >= thr), None)
        print(f"   {thr:>7} m: " + (f"t={hit[0]:.2f}s 速度={hit[1]:.2f} km/h" if hit
                                    else f"未达到（最远 {rows[-1][2]:.1f}m）"))

    # 速度单位自检：位移速度 / 记录速度 的中位数应当约等于 1.000
    ratios = []
    for i in range(1, len(pts)):
        dt = (pts[i][0] - pts[i - 1][0]) & 0xFFFFFFFF
        if dt > 0x7FFFFFFF:
            dt -= 0x100000000
        if dt <= 0:
            continue
        v_gps = haversine_m((pts[i - 1][1] / 1e7, pts[i - 1][2] / 1e7),
                            (pts[i][1] / 1e7, pts[i][2] / 1e7)) / (dt / 1000.0)
        v_rec = pts[i][4] / 1000.0
        if v_rec > 2.0:
            ratios.append(v_gps / v_rec)
    if ratios:
        ratios.sort()
        mid = ratios[len(ratios) // 2]
        print(f"   速度自检：位移/记录 中位比 {mid:.3f}"
              f"（应约 1.000，偏几个数量级就是单位写错了）")

    print(f"   总里程 {rows[-1][2]:.1f} m  最高速度 {max(r[1] for r in rows):.2f} km/h"
          f"  总时长 {rows[-1][0]:.1f}s")


def decode(path, show_records=False, show_profile=False):
    b = open(path, "rb").read()
    hl = struct.unpack_from("<H", b, 4)[0]
    suffix_len = struct.unpack_from("<H", b, 10)[0]
    data_len = struct.unpack_from("<I", b, 12)[0]
    n_sensor = struct.unpack_from("<I", b, 20)[0]
    n_sys = struct.unpack_from("<I", b, 24)[0]
    n_event = struct.unpack_from("<I", b, 28)[0]
    stype = b[16]
    print(f"文件 {path}")
    print(f"  头长 {hl}  类型 {stype}  记录 {data_len} 字节 / {n_sensor} 条"
          f"  系统 {n_sys}  事件 {n_event}  尾部 {suffix_len}")
    modes = {0: "Custom", 1: "SpeedMetric", 3: "DistanceMetric",
             5: "SpeedImperial", 7: "DistanceImperial"}
    print(f"  dragMode {b[68]} ({modes.get(b[68], '?')})  ftRollout {b[69]}"
          f"  目标点 {b[70]}  圣诞树 {b[71]}")
    print(f"  极速 {struct.unpack_from('<h', b, 80)[0] / 100:.2f} km/h  "
          f"跑次 {struct.unpack_from('<H', b, 82)[0]}")
    n = b[70]
    unit_name = {1: "m", 2: "ft", 3: "mile", 4: "1/x mile", 14: "mph", 15: "km/h"}
    is_distance = []
    for i in range(n):
        at = 84 + i * 6
        s, e = struct.unpack_from("<HH", b, at)
        flags, units = b[at + 4], b[at + 4] >> 4
        is_distance.append(bool(flags & 0x02))
        print(f"  目标点 {i}: {s} -> {e} {unit_name.get(units, f'unit{units}')}"
              f"  flags 0x{flags:02x}{' (距离)' if flags & 0x02 else ''}")
    at = 84 + n * 6
    best = struct.unpack_from(f"<{n}i", b, at)
    at += n * 4
    best_run = struct.unpack_from(f"<{n}h", b, at)
    print(f"  成绩 {[x / 1000 for x in best]}  所在跑次 {list(best_run)}")

    # ---- 记录流 ----
    body = b[hl:hl + data_len]
    p, key, idx, rec_i = 0, None, 0, 0
    pts, events, runstarts, systems = [], [], [], []
    while p < len(body):
        pre = body[p]
        if pre == PREFIX_RUN_START:
            n_run = struct.unpack_from("<H", body, p + 1)[0]
            runstarts.append((rec_i, n_run))
            p += 3
            continue
        if pre == PREFIX_EVENT:
            sp = body[p + 1]
            t = struct.unpack_from("<I", body, p + 2)[0]
            slope = struct.unpack_from("<h", body, p + 6)[0]
            si, nn, tail = struct.unpack_from("<HHH", body, p + 8)
            events.append(dict(rec=rec_i, sp=sp, time=t, slope=slope, si=si, n=nn, tail=tail))
            p += 14
            continue
        if pre == PREFIX_SYSTEM:
            bat, storage, ant = body[p + 1], body[p + 2], body[p + 3]
            hacc = struct.unpack_from("<I", body, p + 4)[0] / 1000.0
            systems.append(dict(rec=rec_i, batt=bat >> 1, storage=storage,
                                siv=(ant >> 1) & 0x7F, ext=ant & 1, hacc=hacc))
            p += 8
            continue
        if pre == PREFIX_KEY:
            # 键记录：全量字段，同时作为后续增量记录的基准
            key = list(struct.unpack_from("<IiiiI", body, p + 1))
            motion = struct.unpack_from("<hhh", body, p + 23)
            cur = tuple(key)
            p += 35
            idx = 0
        else:
            # 增量记录存的是「相对上一个键记录」的差值，不是相对上一条记录：
            # 键记录本身不动，当前点 = 键 + 增量。照抄成累加的话，速度会一路
            # 涨到 246 km/h 这种值（实测 21/12 的一条会话）。
            dt, dlat, dlng, dalt, dspd = struct.unpack_from("<Hhhhh", body, p + 1)
            motion = struct.unpack_from("<hhh", body, p + 13)
            cur = (key[0] + dt, key[1] + dlat, key[2] + dlng,
                   key[3] + dalt, key[4] + dspd)
            p += 25
            idx = pre
        pts.append(cur + motion)
        rec_i += 1

    print(f"  解析：{len(pts)} 条采样（声明 {n_sensor}）"
          f"，{len(systems)} 条系统（声明 {n_sys}）"
          f"，{len(events)} 条事件（声明 {n_event}）"
          f"，{len(runstarts)} 条跑次标记")
    if len(pts) != n_sensor:
        print("  !! 采样条数与头部不一致")
    if show_profile:
        print("  ---- 速度 / 里程剖面 ----")
        profile(pts)
    for rec, n_run in runstarts:
        print(f"    跑次 {n_run} 从记录 {rec} 开始")
    if systems:
        last = systems[-1]
        print(f"    最后一条系统记录：记录{last['rec']} 电量{last['batt']}% "
              f"卫星{last['siv']} 水平精度{last['hacc']:.2f} m")
    for e in events:
        tail = (f"末速{e['tail'] / 100:.2f}kph" if e["sp"] < n and is_distance[e["sp"]]
                else f"距离{e['tail']}m")
        print(f"    事件 记录{e['rec']:>6} 目标点{e['sp']} 成绩{e['time'] / 1000:7.3f}s "
              f"坡度{e['slope'] / 10:5.1f}% 起点{e['si']:>5} 条数{e['n']:>5} {tail}")

    # ---- 尾部 ----
    suf = b[hl + data_len:hl + data_len + suffix_len]
    at = 0
    n_runs = struct.unpack_from("<H", b, 82)[0]
    for r in range(n_runs):
        st, nr, top, mg, rt, fti, ftt, res = struct.unpack_from("<IIhhhHHH", suf, at)
        at += 20
        print(f"  跑次 {r}: 起点{st} 条数{nr} 极速{top / 100:.2f} 最大G{mg / 1000:.3f} "
              f"反应{rt} ftIdx{fti} ftTime{ftt}")
        for j in range(n):
            t, sl, si, nn, d = struct.unpack_from("<IhHHH", suf, at)
            at += 12
            if t or nn or d:
                secondary = (f"末速{d / 100:.2f}kph" if j < n and is_distance[j]
                             else f"距离{d}m")
                print(f"      目标点{j}: {t / 1000:.3f}s 坡度{sl / 10:.1f}% 起点{si} 条数{nn} {secondary}")
        if show_records:
            seg = pts[st:st + nr]
            if seg:
                gmax = max((abs(g[5]), abs(g[6]), abs(g[7])) for g in seg)
                mag = max((g[5] ** 2 + g[6] ** 2 + g[7] ** 2) ** 0.5 for g in seg)
                print(f"      实测 gx/gy/gz 最大 {[x / 1000 for x in gmax]} 合成 {mag / 1000:.3f}")
    print(f"  尾部解析用 {at} / {suffix_len} 字节")


if __name__ == "__main__":
    decode(sys.argv[1], "--records" in sys.argv, "--profile" in sys.argv)
