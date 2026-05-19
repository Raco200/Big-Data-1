DROP TABLE IF EXISTS flights_full;
DROP TABLE IF EXISTS flights_half;
DROP TABLE IF EXISTS flights_quarter;

CREATE EXTERNAL TABLE flights_full (
  year INT,
  month INT,
  day_of_month INT,
  day_of_week INT,
  fl_date STRING,
  op_unique_carrier STRING,
  op_carrier_fl_num INT,
  origin STRING,
  origin_city_name STRING,
  origin_state_nm STRING,
  dest STRING,
  dest_city_name STRING,
  dest_state_nm STRING,
  crs_dep_time STRING,
  dep_time STRING,
  dep_delay DOUBLE,
  taxi_out DOUBLE,
  wheels_off STRING,
  wheels_on STRING,
  taxi_in DOUBLE,
  crs_arr_time STRING,
  arr_time STRING,
  arr_delay DOUBLE,
  cancelled INT,
  cancellation_code STRING,
  diverted INT,
  crs_elapsed_time DOUBLE,
  actual_elapsed_time DOUBLE,
  air_time DOUBLE,
  distance DOUBLE,
  carrier_delay DOUBLE,
  weather_delay DOUBLE,
  nas_delay DOUBLE,
  security_delay DOUBLE,
  late_aircraft_delay DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive-data/full'
TBLPROPERTIES ("skip.header.line.count"="1");

CREATE EXTERNAL TABLE flights_half (
  year INT,
  month INT,
  day_of_month INT,
  day_of_week INT,
  fl_date STRING,
  op_unique_carrier STRING,
  op_carrier_fl_num INT,
  origin STRING,
  origin_city_name STRING,
  origin_state_nm STRING,
  dest STRING,
  dest_city_name STRING,
  dest_state_nm STRING,
  crs_dep_time STRING,
  dep_time STRING,
  dep_delay DOUBLE,
  taxi_out DOUBLE,
  wheels_off STRING,
  wheels_on STRING,
  taxi_in DOUBLE,
  crs_arr_time STRING,
  arr_time STRING,
  arr_delay DOUBLE,
  cancelled INT,
  cancellation_code STRING,
  diverted INT,
  crs_elapsed_time DOUBLE,
  actual_elapsed_time DOUBLE,
  air_time DOUBLE,
  distance DOUBLE,
  carrier_delay DOUBLE,
  weather_delay DOUBLE,
  nas_delay DOUBLE,
  security_delay DOUBLE,
  late_aircraft_delay DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive-data/half'
TBLPROPERTIES ("skip.header.line.count"="1");

CREATE EXTERNAL TABLE flights_quarter (
  year INT,
  month INT,
  day_of_month INT,
  day_of_week INT,
  fl_date STRING,
  op_unique_carrier STRING,
  op_carrier_fl_num INT,
  origin STRING,
  origin_city_name STRING,
  origin_state_nm STRING,
  dest STRING,
  dest_city_name STRING,
  dest_state_nm STRING,
  crs_dep_time STRING,
  dep_time STRING,
  dep_delay DOUBLE,
  taxi_out DOUBLE,
  wheels_off STRING,
  wheels_on STRING,
  taxi_in DOUBLE,
  crs_arr_time STRING,
  arr_time STRING,
  arr_delay DOUBLE,
  cancelled INT,
  cancellation_code STRING,
  diverted INT,
  crs_elapsed_time DOUBLE,
  actual_elapsed_time DOUBLE,
  air_time DOUBLE,
  distance DOUBLE,
  carrier_delay DOUBLE,
  weather_delay DOUBLE,
  nas_delay DOUBLE,
  security_delay DOUBLE,
  late_aircraft_delay DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive-data/quarter'
TBLPROPERTIES ("skip.header.line.count"="1");