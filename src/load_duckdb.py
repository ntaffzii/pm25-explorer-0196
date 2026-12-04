"""โหลด raw JSON จาก Air4Thai (และไฟล์ตัวอย่างของรายวิชา) เข้า data/pm25.duckdb

รัน:  python src/load_duckdb.py            # โหลดเฉพาะ data/raw/
      python src/load_duckdb.py --sample   # โหลดข้อมูลย้อนหลังจาก data/sample/ ด้วย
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

SCHEMA = """
CREATE TABLE IF NOT EXISTS stations (
    station_id VARCHAR PRIMARY KEY, name_th VARCHAR, name_en VARCHAR,
    province VARCHAR, region VARCHAR, lat DOUBLE, lon DOUBLE, station_type VARCHAR);
CREATE TABLE IF NOT EXISTS measurements (
    station_id VARCHAR, ts TIMESTAMP,
    pm25 DOUBLE, pm10 DOUBLE, o3 DOUBLE, co DOUBLE, no2 DOUBLE, so2 DOUBLE,
    PRIMARY KEY (station_id, ts));
"""


def to_num(x):
    """แปลงเป็น float; ค่าว่าง แปลงไม่ได้ หรือติดลบ (รหัสค่าหาย) → None"""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v >= 0 else None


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
    st["province"] = st["area_th"].str.split(",").str[-1].str.strip()   # ตรวจรูปแบบข้อความพื้นที่จริง
    # บางสถานี (เช่น stationType "BKK") ไม่มีจุลภาคใน areaTH จะได้ province ผิด -- ตรวจในขั้นที่ 5

    st["province"] = st["area_th"].str.split(",").str[-1].str.strip()
    # ตัดคำนำหน้า "จ." และแก้ตัวสะกดใน raw ให้ตรงกับ province_region.csv
    st["province"] = st["province"].str.replace(r"^จ\.\s*", "", regex=True).replace({
        "ประจวบคิรีขันธ์": "ประจวบคีรีขันธ์",
        "กาฬสินธ์ุ": "กาฬสินธุ์",
    })
    # สถานี BKK บางแห่งไม่มีจุลภาคใน areaTH (เช่น "สวนจตุจักร เขตจตุจักร") จึงกำหนดเป็น กรุงเทพฯ ทั้งหมด
    st.loc[st["station_type"] == "BKK", "province"] = "กรุงเทพฯ"

    m = pd.DataFrame(m_all)
    m["ts"] = pd.to_datetime(m["ts_text"], errors="coerce")
    bad = m["ts"].isna().sum()
    if bad:
        print(f"เตือน: แปลงเวลาไม่ได้ {bad} แถว (ตัดทิ้ง)")
    m = m.dropna(subset=["station_id", "ts"])
    print(f"raw: {len(files)} ไฟล์, {len(st)} สถานี, {len(m)} แถวค่าวัด")
    return st, m


def upsert(con, st: pd.DataFrame, m: pd.DataFrame):
    con.register("new_st", st)
    con.execute("""
        INSERT OR REPLACE INTO stations
        SELECT station_id, name_th, name_en, province, CAST(NULL AS VARCHAR),
               TRY_CAST(lat AS DOUBLE), TRY_CAST(lon AS DOUBLE), station_type
        FROM new_st""")
    con.register("new_m", m)
    con.execute(f"""
        INSERT OR REPLACE INTO measurements ({M_COLS})
        SELECT {M_COLS} FROM new_m
        QUALIFY ROW_NUMBER() OVER (PARTITION BY station_id, ts ORDER BY fetched_at DESC) = 1""")
    con.unregister("new_st")
    con.unregister("new_m")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", action="store_true", help="โหลดไฟล์ตัวอย่างของรายวิชาด้วย")
    args = ap.parse_args()

    con = duckdb.connect(str(DB_PATH))
    con.execute(SCHEMA)

    if args.sample:                                     # ข้อมูลย้อนหลัง (โหลดก่อน raw)
        st = pd.read_csv(SAMPLE_DIR / "stations_sample.csv", dtype={"station_id": str})
        m = pd.read_csv(SAMPLE_DIR / "pm25_hourly_sample.csv",
                        dtype={"station_id": str}, parse_dates=["ts"])
        upsert(con, st, m.assign(fetched_at="00000000T000000"))
        print(f"sample: {len(st)} สถานี, {len(m)} แถว")

    if any(RAW_DIR.glob("air4thai_*.json")):
        upsert(con, *read_raw())

    # เติมภาคจาก mapping
    con.register("region_map", pd.read_csv(REGION_CSV))
    con.execute("""UPDATE stations SET region = r.region FROM region_map r
                   WHERE stations.province = r.province""")

    # สรุปและตรวจสอบ
    print(con.sql("""SELECT COUNT(*) AS n_rows, COUNT(DISTINCT station_id) AS n_stations,
                            MIN(ts) AS ts_min, MAX(ts) AS ts_max FROM measurements""").df())
    dup = con.sql("""SELECT COUNT(*) FROM (SELECT 1 FROM measurements
                     GROUP BY station_id, ts HAVING COUNT(*) > 1)""").fetchall()[0][0]
    no_region = con.sql("SELECT COUNT(*) FROM stations WHERE region IS NULL").fetchall()[0][0]
    print(f"แถวซ้ำ: {dup} | สถานีที่ยังไม่มีภาค: {no_region}")
    con.close()


if __name__ == "__main__":
    main()