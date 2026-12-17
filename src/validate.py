"""ตรวจคุณภาพตาราง stations, measurements และ aqi_latest

รัน:  python src/validate.py                         # ตรวจ data/pm25.duckdb
      python src/validate.py --db data/bad.duckdb    # ตรวจฐานข้อมูลอื่น (ใช้ทดสอบว่ากฎจับได้)
ผล:   exit code 0 = ผ่านกฎแบบ fail ทั้งหมด (อาจมี WARN)  ·  1 = มีกฎแบบ fail ไม่ผ่าน
"""
import argparse
import logging
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pandera.pandas as pa

from schema import (
    DB_PATH,
    STUCK_HOURS,
    allowed_regions,
    allowed_station_ids,
    measurements_schema,
    stations_schema,
    stuck_runs,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,                 # ให้ log กับตารางที่ print ออกตามลำดับ
)
log = logging.getLogger("validate")

PM25_HIGH = 500          # µg/m³ เกิดได้จริงในเหตุการณ์ฝุ่นรุนแรง แต่ควรมีคนดู
MAX_LAG = pd.Timedelta(days=2)
MAX_MISSING = 0.20       # สัดส่วน pm25 ว่างทั้งตารางที่ยอมรับได้
PM_RATIO = 1.1           # pm25 > pm10 * 1.1 ถือว่าขัดแย้ง (เผื่อความคลาดเคลื่อน 10%)
MAX_INCONSISTENT = 0.05  # สัดส่วนแถวที่ขัดแย้งที่ยอมรับได้
MAX_STALE = pd.Timedelta(hours=3)   # ค่าล่าสุดจาก API เก่ากว่าเวลาที่ดึงเกินนี้ = สถานีไม่อัปเดต


def load(db_path: Path):
    """อ่าน measurements, stations และ aqi_latest (ถ้ามี) จากไฟล์ DuckDB"""
    con = duckdb.connect(str(db_path), read_only=True)
    m = con.execute("SELECT * FROM measurements ORDER BY station_id, ts").df()
    st = con.execute("SELECT * FROM stations").df()
    tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    latest = con.execute("SELECT * FROM aqi_latest").df() if "aqi_latest" in tables else None
    con.close()
    return m, st, latest


def check(schema: pa.DataFrameSchema, df: pd.DataFrame, name: str) -> bool:
    """ตรวจ df ด้วย schema แบบ lazy คืน True ถ้าผ่าน ถ้าไม่ผ่านพิมพ์สรุปข้อผิดพลาด"""
    try:
        schema.validate(df, lazy=True)          # lazy=True: รวบรวมทุกข้อผิดพลาดก่อนรายงาน
        return True
    except pa.errors.SchemaErrors as err:
        fc = err.failure_cases
        log.error("%s ไม่ผ่านกฎแบบ fail %d รายการ", name, len(fc))
        print(fc.groupby(["column", "check"], dropna=False).size().to_string())
        print(fc[["column", "check", "failure_case", "index"]].head(20).to_string())
        return False


def warnings_for(m: pd.DataFrame, latest: pd.DataFrame | None) -> list[str]:
    """กฎแบบ warn: คืนรายการข้อความ ไม่หยุด pipeline"""
    out = []
    n_high = int((m["pm25"] > PM25_HIGH).sum())
    if n_high:
        out.append(f"pm25 > {PM25_HIGH} จำนวน {n_high} แถว")
    runs = stuck_runs(m)
    if len(runs):
        top = runs.iloc[0]
        out.append(
            f"สงสัยเซนเซอร์ค้าง (ค่าเดิม >= {STUCK_HOURS} ชม.) {len(runs)} ช่วง "
            f"{runs['hours'].sum()} ชั่วโมง ใน {runs['station_id'].nunique()} สถานี "
            f"ยาวสุด {top['station_id']} ค่า {top['value']} นาน {top['hours']} ชม."
        )
    now_bkk = pd.Timestamp.now(tz="Asia/Bangkok").tz_localize(None)
    lag = now_bkk - m["ts"].max()
    if lag > MAX_LAG:
        out.append(f"ข้อมูลล่าสุด ({m['ts'].max()}) เก่ากว่าเวลาปัจจุบัน {lag.days} วัน")
    missing = m["pm25"].isna().mean()
    if missing > MAX_MISSING:
        out.append(f"pm25 ว่าง {missing:.1%} ของทุกแถว (เกณฑ์ {MAX_MISSING:.0%})")
    both = m.dropna(subset=["pm25", "pm10"])
    bad = (both["pm25"] > both["pm10"] * PM_RATIO).mean() if len(both) else 0
    if bad > MAX_INCONSISTENT:
        out.append(f"pm25 > pm10 x {PM_RATIO} ใน {bad:.1%} ของแถวที่มีทั้งสองค่า")
    if latest is not None and len(latest):
        # ค่าล่าสุดของแต่ละสถานี ณ การดึงครั้งล่าสุด (ข้อมูลที่ดึงเองจากสัปดาห์ที่ 3)
        last = latest.sort_values("ts").groupby("station_id").tail(1)
        stale = last[last["fetched_at"] - last["ts"] > MAX_STALE].sort_values("ts")
        if len(stale):
            s0 = stale.iloc[0]
            out.append(
                f"aqi_latest: {len(stale)} จาก {len(last)} สถานีส่งค่าเก่ากว่าเวลาที่ดึงเกิน "
                f"{MAX_STALE.components.hours} ชม. เก่าสุด {s0['station_id']} ts {s0['ts']}"
            )
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", type=Path, default=DB_PATH, help="ไฟล์ DuckDB ที่จะตรวจ")
    args = ap.parse_args()

    m, st, latest = load(args.db)
    ok_st = check(stations_schema(allowed_regions()), st, "stations")
    ok_m = check(measurements_schema(allowed_station_ids(args.db)), m, "measurements")
    if not (ok_st and ok_m):
        return 1
    for msg in warnings_for(m, latest):
        log.warning(msg)
    log.info(
        "ผ่านกฎแบบ fail ทั้งหมด %s แถว %d สถานี ช่วง %s ถึง %s",
        f"{len(m):,}",
        m["station_id"].nunique(),
        m["ts"].min(),
        m["ts"].max(),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
