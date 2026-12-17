"""โหลดข้อมูลเข้า data/pm25.duckdb (สัปดาห์ที่ 4 ปรับในสัปดาห์ที่ 5)

รัน:  python src/load_duckdb.py            # โหลดเฉพาะ data/raw/
      python src/load_duckdb.py --sample   # โหลดข้อมูลย้อนหลังจาก data/sample/ ด้วย

ตาราง
  stations      1 แถว = 1 สถานี
  measurements  1 แถว = 1 สถานี x 1 ชั่วโมง  ค่ารายชั่วโมง (จากไฟล์ตัวอย่างของรายวิชา)
  aqi_latest    1 แถว = 1 สถานี x 1 ts       ค่าล่าสุดจาก getNewAQI_JSON.php ที่ดึงเอง (สัปดาห์ที่ 3)
                PM2.5/PM10 เป็นค่าเฉลี่ยเคลื่อนที่ 24 ชม. ไม่ใช่ค่ารายชั่วโมง จึงแยกตาราง (สัปดาห์ที่ 5)
  daily_pm25    view รายวันจาก measurements (สัปดาห์ที่ 5)
"""
import argparse
import json
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR, SAMPLE_DIR = ROOT / "data" / "raw", ROOT / "data" / "sample"
DB_PATH = ROOT / "data" / "pm25.duckdb"
REGION_CSV = ROOT / "src" / "province_region.csv"

# จับคู่ key จากตารางในสัปดาห์ที่ 3 -- แก้ให้ตรงกับ response จริง อย่าเชื่อค่าในเอกสาร
STATION_KEYS = {"station_id": "stationID", "name_th": "nameTH", "name_en": "nameEN",
                "area_th": "areaTH", "lat": "lat", "lon": "long", "station_type": "stationType"}
LAST_KEY, VALUE_KEY = "AQILast", "value"          # VALUE_KEY = ความเข้มข้น ไม่ใช่ค่า AQI
POLLUTANT_KEYS = {"pm25": "PM25", "pm10": "PM10", "o3": "O3",
                  "co": "CO", "no2": "NO2", "so2": "SO2"}
M_COLS = "station_id, ts, pm25, pm10, o3, co, no2, so2"

# สัปดาห์ที่ 5: ทำให้ชื่อจังหวัดจาก areaTH สะกดตรงกับ province_region.csv
BKK_PROVINCE = "กรุงเทพฯ"
PROVINCE_ALIASES = {
    "ประจวบคิรีขันธ์": "ประจวบคีรีขันธ์",          # สะกดผิดในต้นทาง (ค -> คี)
    "กาฬสินธ์ุ": "กาฬสินธุ์",            # ตาเห็นเหมือนกัน แต่พิมพ์การันต์ก่อนสระอุ
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS stations (
    station_id VARCHAR PRIMARY KEY, name_th VARCHAR, name_en VARCHAR,
    province VARCHAR, region VARCHAR, lat DOUBLE, lon DOUBLE, station_type VARCHAR);
CREATE TABLE IF NOT EXISTS measurements (
    station_id VARCHAR, ts TIMESTAMP,
    pm25 DOUBLE, pm10 DOUBLE, o3 DOUBLE, co DOUBLE, no2 DOUBLE, so2 DOUBLE,
    PRIMARY KEY (station_id, ts));
CREATE TABLE IF NOT EXISTS aqi_latest (
    station_id VARCHAR, ts TIMESTAMP,
    pm25 DOUBLE, pm10 DOUBLE, o3 DOUBLE, co DOUBLE, no2 DOUBLE, so2 DOUBLE,
    fetched_at TIMESTAMP,
    PRIMARY KEY (station_id, ts));
"""

# view รายวัน (สัปดาห์ที่ 5) -- ts เป็นเวลาไทย CAST(ts AS DATE) จึงตัดวันตามเวลาไทย
VIEWS = """
CREATE OR REPLACE VIEW daily_pm25 AS
SELECT station_id,
       CAST(ts AS DATE) AS date,
       AVG(pm25)        AS pm25_mean,      -- AVG ข้าม NULL
       MAX(pm25)        AS pm25_max,
       COUNT(pm25)      AS n_hours         -- นับเฉพาะชั่วโมงที่มีค่า ไม่ใช่ COUNT(*)
FROM measurements
GROUP BY station_id, CAST(ts AS DATE);
"""


def to_num(x):
    """แปลงเป็น float; ค่าว่าง แปลงไม่ได้ หรือติดลบ (รหัสค่าหาย) → None"""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v >= 0 else None


def to_province(area, station_type):
    """ชื่อจังหวัดจากข้อความพื้นที่ ให้สะกดตรงกับ province_region.csv (สัปดาห์ที่ 5)"""
    if station_type == "BKK":                  # เครือข่าย กทม. บางแห่งไม่มีจุลภาคใน areaTH
        return BKK_PROVINCE
    p = str(area).split(",")[-1].strip()       # จังหวัดอยู่หลังจุลภาคตัวสุดท้าย
    p = p.removeprefix("จ.").strip()           # "จ.บึงกาฬ" -> "บึงกาฬ"
    return PROVINCE_ALIASES.get(p, p)


def parse_file(path: Path):
    """แปลง raw JSON หนึ่งไฟล์ → (แถวสถานี, แถวค่าวัด)"""
    data = json.loads(path.read_bytes())
    fetched_at = path.stem.split("_")[-1]              # เช่น 20261023T140500
    st_rows, m_rows = [], []
    for s in data["stations"]:
        st = {col: s.get(key) for col, key in STATION_KEYS.items()}
        last = s.get(LAST_KEY) or {}
        row = {"station_id": st["station_id"], "fetched_at": fetched_at,
               "ts_text": f"{last.get('date', '')} {last.get('time', '')}"}
        for col, key in POLLUTANT_KEYS.items():
            p = last.get(key)
            row[col] = to_num(p.get(VALUE_KEY)) if isinstance(p, dict) else None
        st_rows.append(st)
        m_rows.append(row)
    return st_rows, m_rows


def read_raw():
    files = sorted(RAW_DIR.glob("air4thai_*.json"))    # เรียงตามเวลาที่ดึง
    st_all, m_all = [], []
    for f in files:
        try:
            st, m = parse_file(f)
        except (KeyError, ValueError) as e:
            print(f"ข้าม {f.name}: {e}")
            continue
        st_all += st
        m_all += m
    st = pd.DataFrame(st_all).drop_duplicates("station_id", keep="last")
    for col in ["name_th", "name_en"]:                  # สัปดาห์ที่ 5: ชื่อใน API มีช่องว่างท้าย
        st[col] = st[col].str.strip()
    st["province"] = [to_province(a, t) for a, t in zip(st["area_th"], st["station_type"])]
    m = pd.DataFrame(m_all)
    m["ts"] = pd.to_datetime(m["ts_text"], errors="coerce")
    m["fetched_at"] = pd.to_datetime(m["fetched_at"], format="%Y%m%dT%H%M%S")
    bad = m["ts"].isna().sum()
    if bad:
        print(f"เตือน: แปลงเวลาไม่ได้ {bad} แถว (ตัดทิ้ง)")
    m = m.dropna(subset=["station_id", "ts"])
    print(f"raw: {len(files)} ไฟล์, {len(st)} สถานี, {len(m)} แถวค่าล่าสุด")
    return st, m


def upsert(con, st: pd.DataFrame, m: pd.DataFrame, table: str = "measurements"):
    """upsert stations และค่าวัดเข้า table ("measurements" หรือ "aqi_latest")"""
    con.register("new_st", st)
    con.execute("""
        INSERT OR REPLACE INTO stations
        SELECT station_id, name_th, name_en, province, CAST(NULL AS VARCHAR),
               TRY_CAST(lat AS DOUBLE), TRY_CAST(lon AS DOUBLE), station_type
        FROM new_st""")
    cols = M_COLS + (", fetched_at" if table == "aqi_latest" else "")
    con.register("new_m", m)
    con.execute(f"""
        INSERT OR REPLACE INTO {table} ({cols})
        SELECT {cols} FROM new_m
        QUALIFY ROW_NUMBER() OVER (PARTITION BY station_id, ts ORDER BY fetched_at DESC) = 1""")
    con.unregister("new_st")
    con.unregister("new_m")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", action="store_true", help="โหลดไฟล์ตัวอย่างของรายวิชาด้วย")
    args = ap.parse_args()

    con = duckdb.connect(str(DB_PATH))
    con.execute(SCHEMA)

    if args.sample:                                     # ข้อมูลย้อนหลังรายชั่วโมง (โหลดก่อน raw)
        st = pd.read_csv(SAMPLE_DIR / "stations_sample.csv", dtype={"station_id": str})
        m = pd.read_csv(SAMPLE_DIR / "pm25_hourly_sample.csv",
                        dtype={"station_id": str}, parse_dates=["ts"])
        upsert(con, st, m.assign(fetched_at="00000000T000000"))
        print(f"sample: {len(st)} สถานี, {len(m)} แถว")

    if any(RAW_DIR.glob("air4thai_*.json")):            # ค่าล่าสุดที่ดึงเอง → aqi_latest
        upsert(con, *read_raw(), table="aqi_latest")

    # เติมภาคจาก mapping
    con.register("region_map", pd.read_csv(REGION_CSV))
    con.execute("""UPDATE stations SET region = r.region FROM region_map r
                   WHERE stations.province = r.province""")

    con.execute(VIEWS)                                  # สร้าง/แทน view ทุกครั้ง (idempotent)

    # สรุปและตรวจสอบ
    print(con.sql("""SELECT COUNT(*) AS n_rows, COUNT(DISTINCT station_id) AS n_stations,
                            MIN(ts) AS ts_min, MAX(ts) AS ts_max FROM measurements""").df())
    print(con.sql("""SELECT COUNT(*) AS n_station_days, ROUND(AVG(n_hours), 2) AS avg_hours,
                            COUNT(*) FILTER (WHERE n_hours >= 18) AS n_complete
                     FROM daily_pm25""").df())
    n_latest = con.sql("SELECT COUNT(*) FROM aqi_latest").fetchall()[0][0]
    dup = con.sql("""SELECT COUNT(*) FROM (SELECT 1 FROM measurements
                     GROUP BY station_id, ts HAVING COUNT(*) > 1)""").fetchall()[0][0]
    no_region = con.sql("SELECT COUNT(*) FROM stations WHERE region IS NULL").fetchall()[0][0]
    print(f"aqi_latest: {n_latest} แถว | แถวซ้ำ: {dup} | สถานีที่ยังไม่มีภาค: {no_region}")
    con.close()


if __name__ == "__main__":
    main()