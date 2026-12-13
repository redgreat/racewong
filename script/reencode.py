"""把 cloud_one.bin 按 session.rs 的逻辑重新编码，用来验证（本机没有 MSVC，跑不了 cargo test）。

**这是调试脚本，逻辑必须和 app/src/racebox/session.rs 保持一致。**
改动编码器时两边一起改，别把它当成第二个实现。

用法：
  python script/reencode.py <源会话.bin> <输出.bin>      # 重新编码
  python script/reencode.py <源会话.bin> <输出.bin> --upload
"""
import math
import struct
import sys
import zlib

STATIONARY = 277.778
END_RUN_RECORDS = 10
RUN_START = 243
EVENT = 242
SYSTEM = 240
SYSTEM_EVERY = 50

# 与 session.rs::SETPOINTS 一致：4 个速度档 + 真机那套 4 个距离档。
# flags = bit0 已配置 | bit1 距离模式 | bit4-7 DeviceUnits(1=米 2=英尺 15=km/h)
SETPOINTS = [
    dict(kind="speed", start=0, end=30, units=15),
    dict(kind="speed", start=0, end=60, units=15),
    dict(kind="speed", start=0, end=100, units=15),
    dict(kind="speed", start=0, end=150, units=15),
    dict(kind="distance", start=0, end=60, units=2, meters=60 * 0.3048),
    dict(kind="distance", start=0, end=100, units=1, meters=100.0),
    dict(kind="distance", start=0, end=200, units=1, meters=200.0),
    dict(kind="distance", start=0, end=400, units=1, meters=400.0),
]
for _sp in SETPOINTS:
    _sp["flags"] = 0x01 | (0x02 if _sp["kind"] == "distance" else 0) | (_sp["units"] << 4)
N = len(SETPOINTS)
HEADER_LEN = 96 + 12 * N


def load(src):
    blob = open(src, "rb").read()
    hl = struct.unpack_from("<H", blob, 4)[0]
    dl = struct.unpack_from("<I", blob, 12)[0]
    body = blob[hl:hl + dl]
    pts, pos, p, key = [], [], 0, None
    while p < len(body):
        pre = body[p]
        if pre in (240, 242):
            p += 8 if pre == SYSTEM else 14
            continue
        if pre == RUN_START:
            p += 3
            continue
        # 只保留「纯采样记录」的区间，不要连带源文件里的 242/243/240 旁挂记录，
        # 否则重新编码时会把旧事件又抄一遍（事件数翻倍）。
        rec_len = 0
        if pre == 0:
            itow, lat, lng, alt, spd = struct.unpack_from("<IiiiI", body, p + 1)
            g = struct.unpack_from("<hhh", body, p + 23)
            key = [itow, lat, lng, alt, spd, g[0], g[1], g[2]]
            rec_len = 35
        else:
            # 增量记录是相对**上一条键记录**的，不是上一条记录
            dt, dlat, dlng, dalt, dspd = struct.unpack_from("<Hhhhh", body, p + 1)
            g = struct.unpack_from("<hhh", body, p + 13)
            cur = (key[0] + dt, key[1] + dlat, key[2] + dlng, key[3] + dalt, key[4] + dspd,
                   g[0], g[1], g[2])
            rec_len = 25
        pos.append((p, p + rec_len))
        p += rec_len
        if pre == 0:
            pts.append(tuple(key))
        else:
            pts.append(cur)
    return blob, hl, body, pts, pos


def filt(v):
    return 0.0 if v < STATIONARY else float(v)


def detect_runs(pts):
    runs, running, stationary, start = [], False, 0, 0
    for i, p in enumerate(pts):
        v = filt(p[4])
        if not running:
            if v >= STATIONARY:
                running, start, stationary = True, i, 0
        elif v >= STATIONARY:
            stationary = 0
        else:
            stationary += 1
            if stationary > END_RUN_RECORDS:
                end = i - stationary
                if end >= start:
                    runs.append((start, end))
                running = False
    if running:
        runs.append((start, len(pts) - 1))
    return runs


def dist_m(a, b):
    R = 6371000.0
    p1, p2 = math.radians(a[0]), math.radians(b[0])
    dl = math.radians(b[1] - a[1])
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(h))


def ll(p):
    return (p[1] / 1e7, p[2] / 1e7)


def track(pts, run, sp):
    """速度档：穿越目标速度；距离档：累计 haversine 路程到目标距离（与 session.rs 同）。"""
    a, b = run
    s_th = sp["start"] * 1000.0 / 3.6
    e_th = sp["end"] * 1000.0 / 3.6 if sp["kind"] == "speed" else 0.0
    target = sp.get("meters", 0.0)
    started, start_at, start_itow = False, a, 0
    start_ll, start_alt, prev_ll = None, 0.0, None
    elapsed, acc = 0, 0.0
    for i in range(max(a, 1), b + 1):
        dt = pts[i][0] - pts[i - 1][0]
        if dt <= 0:
            started = False
            continue
        previous_time = elapsed
        elapsed += dt
        prev, new = filt(pts[i - 1][4]), filt(pts[i][4])
        if not started:
            if prev <= s_th <= new and (s_th != 0.0 or new != 0.0):
                started, start_at = True, max(i - 1, a)
                frac = ((s_th - prev) / (new - prev)) if new > prev else 0.0
                start_itow = previous_time + int(dt * frac)
                start_ll = (pts[i - 1][1] / 1e7 + (pts[i][1] - pts[i - 1][1]) / 1e7 * frac,
                            pts[i - 1][2] / 1e7 + (pts[i][2] - pts[i - 1][2]) / 1e7 * frac)
                start_alt = (pts[i - 1][3] + (pts[i][3] - pts[i - 1][3]) * frac) / 1000.0
                acc = dist_m(start_ll, ll(pts[i]))
                prev_ll = ll(pts[i])
            continue
        if sp["kind"] == "speed":
            if prev <= e_th <= new and prev < new:
                frac = (e_th - prev) / (new - prev)
                end_itow = previous_time + int(dt * frac)
                d = dist_m(start_ll, ll(pts[i]))
                slope = (pts[i][3] / 1000.0 - start_alt) * 100.0 / d if d > 0 else 0.0
                return dict(time_ms=max(0, end_itow - start_itow), slope=int(slope * 10),
                            start_idx=start_at - a, n_rec=i - start_at + 1,
                            tail=min(65535, int(round(d))), end_idx=i)
        else:
            step = dist_m(prev_ll, ll(pts[i]))
            d = acc + step
            if d >= target and step > 0:
                frac = (target - acc) / step
                end_itow = previous_time + int(dt * frac)
                terminal = (prev + (new - prev) * frac) / 1000 * 3.6 * 100
                end_alt = (pts[i - 1][3] + (pts[i][3] - pts[i - 1][3]) * frac) / 1000.0
                slope = (end_alt - start_alt) * 100.0 / target if target > 0 else 0.0
                return dict(time_ms=max(0, end_itow - start_itow), slope=int(slope * 10),
                            start_idx=start_at - a, n_rec=i - start_at + 1,
                            tail=max(0, min(65535, int(round(terminal)))), end_idx=i)
            acc, prev_ll = d, ll(pts[i])
    return None


def encode(src, out_path):
    blob, hl, body, pts, pos = load(src)
    all_runs = detect_runs(pts)
    print(f"记录 {len(pts)}  跑次 {len(all_runs)}")

    # 与 session.rs 一致：只保留至少命中一个目标点的跑
    scored = []
    for a, b in all_runs:
        seg = pts[a:b + 1]
        top = max(filt(p[4]) for p in seg) / 1000 * 3.6
        mg = max(math.hypot(p[5] / 1000.0, p[6] / 1000.0) for p in seg)
        results = [track(pts, (a, b), sp) for sp in SETPOINTS]
        if any(r is not None for r in results):
            scored.append(((a, b), top, mg, results))
    runs = [x[0] for x in scored]

    suffix = bytearray()
    best, best_run, events = [0] * N, [-1] * N, []
    for ri, ((a, b), top, mg, results) in enumerate(scored):
        suffix += struct.pack("<IIhhhHHH", a, b - a + 1, int(top * 100), int(mg * 1000),
                              -32768, 0, 65535, 0)
        for si, r in enumerate(results):
            if r:
                suffix += struct.pack("<IhHHH", r["time_ms"], r["slope"], r["start_idx"],
                                      r["n_rec"], r["tail"])
                events.append((r["end_idx"], si, r["time_ms"], r["slope"], r["start_idx"],
                               r["n_rec"], r["tail"]))
                if best_run[si] < 0 or r["time_ms"] < best[si]:
                    best[si], best_run[si] = r["time_ms"], ri
            else:
                suffix += bytes(12)
    events.sort(key=lambda e: e[0])

    starts = {r[0]: k for k, r in enumerate(runs)}
    ev_at = {}
    for e in events:
        ev_at.setdefault(e[0], []).append(e)

    new_body = bytearray()
    n_sys = 0
    for i in range(len(pts)):
        if i in starts and starts[i] > 0:
            new_body += bytes([RUN_START]) + struct.pack("<H", starts[i])
        new_body += body[pos[i][0]:pos[i][1]]
        for e in ev_at.get(i, []):
            new_body += bytes([EVENT, e[1]]) + struct.pack("<IhHHH", *e[2:])
        # 源文件里没有精度/卫星数，所以这里不会写 240（和 Rust 一致：hacc>0 才写）
        if i % SYSTEM_EVERY == 0:
            pass

    # 头部按新目标点数量重建（源文件的头长可能是旧的 144）
    h = bytearray(blob[:68]) + bytes(16)
    for sp in SETPOINTS:
        h += struct.pack("<HHBB", sp["start"], sp["end"], sp["flags"], 0)
    for ms in best:
        h += struct.pack("<i", ms)
    for r in best_run:
        h += struct.pack("<h", r)
    h += bytes([3, 1, 2, 3]) + bytes(8)
    assert len(h) == HEADER_LEN, (len(h), HEADER_LEN)
    h[68] = 0      # DragSessionMode::Custom（速度 + 距离混合目标点）
    h[69] = 0      # FtRolloutEnabled
    h[70] = N
    h[71] = 0      # 圣诞树
    struct.pack_into("<i", h, 72, pts[0][1])
    struct.pack_into("<i", h, 76, pts[0][2])
    struct.pack_into("<h", h, 80, int(max(p[4] for p in pts) / 1000 * 3.6 * 100))
    struct.pack_into("<H", h, 10, len(suffix))
    struct.pack_into("<I", h, 12, len(new_body))
    struct.pack_into("<I", h, 20, len(pts))
    struct.pack_into("<I", h, 24, n_sys)
    struct.pack_into("<I", h, 28, len(events))
    struct.pack_into("<H", h, 82, len(runs))
    struct.pack_into("<I", h, HEADER_LEN - 8,
                     zlib.crc32(bytes(new_body) + bytes(suffix)) & 0xFFFFFFFF)
    struct.pack_into("<I", h, HEADER_LEN - 4,
                     zlib.crc32(bytes(h[:HEADER_LEN - 4])) & 0xFFFFFFFF)

    full = bytes(h) + bytes(new_body) + bytes(suffix)
    open(out_path, "wb").write(full)
    print(f"写出 {out_path}  {len(full)} 字节（头 {HEADER_LEN} 记录 {len(new_body)} 尾部 {len(suffix)}）")
    print(f"跑次 {len(runs)}  事件 {len(events)}  系统 {n_sys}")
    print("成绩", [b / 1000 for b in best], "所在跑次", best_run)
    return out_path


if __name__ == "__main__":
    src = sys.argv[1]
    dst = sys.argv[2]
    encode(src, dst)
    if "--upload" in sys.argv:
        sys.path.insert(0, r"D:\wangcw\Documents\racebox-re\tools")
        import json
        import rbcloud
        c = rbcloud.Client(*(lambda d: (d["email"], d["password"]))(
            json.load(open(r"C:\Users\wangcw\.rbcloud.json"))))
        c.login()
        s = c.upload_file(dst)
        print("上传成功", json.dumps({k: s.get(k) for k in
                                     ("id", "sessionType", "bestResults", "dateTimeStartedUTC")},
                                    ensure_ascii=False))
