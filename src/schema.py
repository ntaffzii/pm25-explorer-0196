"""กฎตรวจคุณภาพของตาราง stations และ measurements (สัปดาห์ที่ 6)

ทุกค่าคงที่ในไฟล์นี้เป็น "การตัดสินใจของโครงการ" ต้องมีเหตุผลใน reports/profiling_notes.md
"""
from pathlib import Path

import duckdb
import pandas as pd
import pandera.pandas as pa      # pandera รุ่น 0.24+

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "pm25.duckdb"
REGION_CSV = ROOT / "src" / "province_region.csv"

PM25_MAX = 1000                  # µg/m³ ขอบบนที่เป็นไปไม่ได้ทางกายภาพ
SENTINELS = [-1, -99, -999, 999, 9999]   # รหัสค่าหายที่อาจหลุดผ่านขั้นโหลด (Air4Thai ใช้ "-1")
STUCK_HOURS = 6                  # ค่าเดิมซ้ำติดกัน >= 6 ชั่วโมง ถือว่าสงสัยเซนเซอร์ค้าง
# ขอบบนของสารอื่นตรวจหน่วยจากข้อมูลจริงแล้ว (pm10 µg/m³ max 321, o3 ppb max 162, co ppm max 26.83, no2 ppb max 159, so2 ppb max 317)
POLLUTANT_MAX = {"pm10": 2000, "o3": 1000, "co": 100, "no2": 1000, "so2": 1000}
STATION_TYPES = ["BKK", "GROUND", "MOBILE"]       # ค่าที่พบใน stationType
LAT_RANGE, LON_RANGE = (5.0, 21.0), (97.0, 106.0)  # กรอบพิกัดประเทศไทยโดยประมาณ


def allowed_station_ids(db_path=DB_PATH) -> list[str]:
    """รหัสสถานีทั้งหมดในตาราง stations"""
    con = duckdb.connect(str(db_path), read_only=True)
    ids = [row[0] for row in con.execute("SELECT station_id FROM stations").fetchall()]
    con.close()
    return ids


def allowed_regions(csv_path=REGION_CSV) -> list[str]:
    """ชื่อภาคที่โครงการใช้ (จาก mapping จังหวัด → ภาค ของสัปดาห์ที่ 4)"""
    return sorted(pd.read_csv(csv_path)["region"].dropna().unique())


def measurements_schema(station_ids: list[str]) -> pa.DataFrameSchema:
    """schema ของ measurements: ทุกกฎในนี้เป็นกฎแบบ fail"""
    now_bkk = pd.Timestamp.now(tz="Asia/Bangkok").tz_localize(None)
    others = {
        c: pa.Column(float, [pa.Check.ge(0), pa.Check.le(hi)], nullable=True)
        for c, hi in POLLUTANT_MAX.items()
    }
    return pa.DataFrameSchema(
        columns={
            "station_id": pa.Column(str, pa.Check.isin(station_ids, error="station_id ไม่อยู่ในตาราง stations")),
            "ts": pa.Column("datetime64[ns]", [
                pa.Check(lambda s: s.dt.minute == 0, error="ts ต้องเป็นต้นชั่วโมง"),
                pa.Check.le(now_bkk + pd.Timedelta(hours=1), error="ts อยู่ในอนาคต"),
            ]),
            "pm25": pa.Column(
                float,
                [pa.Check.ge(0), pa.Check.le(PM25_MAX), pa.Check.notin(SENTINELS)],
                nullable=True,
            ),
            **others,
        },
        unique=["station_id", "ts"],     # หนึ่งสถานี หนึ่งชั่วโมง หนึ่งแถว
        coerce=True,                     # แปลงชนิดก่อนตรวจ (DuckDB คืน datetime64[us])
        strict=False,                    # ยอมให้มีคอลัมน์อื่น
    )


def stations_schema(regions: list[str]) -> pa.DataFrameSchema:
    """schema ของ stations: ทุกกฎเป็นกฎแบบ fail (ภาคว่าง = Q1 นับสถานีนั้นไม่ได้)"""
    return pa.DataFrameSchema(
        columns={
            "station_id": pa.Column(str, unique=True),
            "province": pa.Column(str, nullable=False),
            "region": pa.Column(
                str,
                pa.Check.isin(regions, error="region ไม่อยู่ใน province_region.csv"),
                nullable=False,
            ),
            "lat": pa.Column(float, pa.Check.in_range(*LAT_RANGE), nullable=False),
            "lon": pa.Column(float, pa.Check.in_range(*LON_RANGE), nullable=False),
            "station_type": pa.Column(str, pa.Check.isin(STATION_TYPES)),
        },
        coerce=True,
        strict=False,
    )


def stuck_runs(m: pd.DataFrame, col: str = "pm25", min_len: int = STUCK_HOURS) -> pd.DataFrame:
    """ช่วงที่ค่าเดิมซ้ำติดกัน >= min_len แถว ของแต่ละสถานี (m ต้องเรียงตาม station_id, ts)"""
    v = m[col]
    new_run = (v != m.groupby("station_id")[col].shift()) | v.isna()
    run_id = new_run.cumsum()
    runs = (
        m.assign(run_id=run_id)
        .dropna(subset=[col])
        .groupby("run_id")
        .agg(
            station_id=("station_id", "first"),
            value=(col, "first"),
            start=("ts", "min"),
            end=("ts", "max"),
            hours=("ts", "size"),
        )
    )
    return runs[runs["hours"] >= min_len].sort_values("hours", ascending=False).reset_index(drop=True)
