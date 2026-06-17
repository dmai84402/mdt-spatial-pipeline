import sys
import pandas as pd
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from prophet import Prophet

def main():
    spark = (
        SparkSession.builder.appName("Cell_Level_Traffic_Forecasting")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    gold_fact_path = "s3a://gold/fact_mdt_hourly/"
    forecast_output_path = "s3a://gold/fact_forecast_hourly/"

    print(" Đang nạp dữ liệu lịch sử từ Fact MDT Hourly...")
    try:
        df = spark.read.format("delta").load(gold_fact_path)
    except Exception as e:
        print(f" Lỗi đọc bảng Delta: {e}")
        sys.exit(1)

    if df.isEmpty():
        print(" Bảng dữ liệu trống, dừng luồng dự báo.")
        sys.exit(0)

    # 1. Tiền xử lý: Tạo cột Timestamp chuẩn cho Prophet
    df_prep = df.withColumn(
        "record_time", 
        F.to_timestamp(F.concat_ws(" ", F.col("date"), F.concat(F.col("hour"), F.lit(":00:00"))))
    ).select("h3_index", "cell_id", "record_time", "user_density_count").dropna()

    # 2. Định nghĩa Schema đầu ra cho Pandas UDF
    forecast_schema = StructType([
        StructField("h3_index", StringType(), True),
        StructField("cell_id", StringType(), True),
        StructField("forecast_time", TimestampType(), True),
        StructField("forecast_density", DoubleType(), True),
        StructField("forecast_lower", DoubleType(), True),
        StructField("forecast_upper", DoubleType(), True)
    ])

    # 3. Hàm train & predict cho TỪNG CELL (Pandas UDF)
    def forecast_cell(history_pd: pd.DataFrame) -> pd.DataFrame:
        # Nếu trạm quá mới, ít hơn 24 điểm dữ liệu (1 ngày) -> Bỏ qua không dự báo
        if len(history_pd) < 24:
            return pd.DataFrame(columns=['h3_index', 'cell_id', 'forecast_time', 'forecast_density', 'forecast_lower', 'forecast_upper'])

        # Cấu trúc lại DataFrame cho Prophet yêu cầu (ds: thời gian, y: target)
        df_train = history_pd[['record_time', 'user_density_count']].rename(columns={'record_time': 'ds', 'user_density_count': 'y'})
        
        # Cấu hình Prophet: Bắt chu kỳ ngày (daily) cực mạnh như bài báo IEEE đề cập
        m = Prophet(daily_seasonality=True, weekly_seasonality=True, yearly_seasonality=False)
        m.fit(df_train)

        # Dự báo 24 giờ tiếp theo
        future = m.make_future_dataframe(periods=24, freq='H')
        forecast = m.predict(future)

        # Chỉ lấy phần dữ liệu TƯƠNG LAI (loại bỏ phần fit quá khứ)
        last_dt = df_train['ds'].max()
        future_forecast = forecast[forecast['ds'] > last_dt].copy()

        # Làm sạch kết quả (không có user âm)
        future_forecast['yhat'] = future_forecast['yhat'].clip(lower=0)
        future_forecast['yhat_lower'] = future_forecast['yhat_lower'].clip(lower=0)

        # Trả lại các cột định danh
        future_forecast['h3_index'] = history_pd['h3_index'].iloc[0]
        future_forecast['cell_id'] = history_pd['cell_id'].iloc[0]

        return future_forecast[['h3_index', 'cell_id', 'ds', 'yhat', 'yhat_lower', 'yhat_upper']].rename(
            columns={'ds': 'forecast_time', 'yhat': 'forecast_density', 'yhat_lower': 'forecast_lower', 'yhat_upper': 'forecast_upper'}
        )

    # 4. Thực thi phân tán (Distributed Training)
    print(" Bắt đầu chạy Cluster ML Train cho hàng ngàn Cell cùng lúc...")
    
    forecast_df = (
        df_prep.groupBy("h3_index", "cell_id")
        .applyInPandas(forecast_cell, schema=forecast_schema)
    )

    # Ép kiểu User Density về số nguyên (vì số lượng người không thể lẻ)
    final_forecast_df = forecast_df.withColumn("forecast_density", F.round("forecast_density").cast("int")) \
                                   .withColumn("forecast_date", F.to_date("forecast_time")) \
                                   .withColumn("forecast_hour", F.date_format("forecast_time", "HH"))

    # 5. Ghi kết quả xuống Lakehouse (Tầng Gold)
    print(" Đang ghi kết quả dự báo xuống Lakehouse...")
    final_forecast_df.write.format("delta").mode("overwrite") \
        .partitionBy("forecast_date", "forecast_hour") \
        .save(forecast_output_path)

    print(" Job 6: Dự báo Cell-Level Traffic hoàn tất xuất sắc!")

if __name__ == "__main__":
    main()