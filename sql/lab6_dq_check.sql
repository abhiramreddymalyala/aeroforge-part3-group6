-- Lab 6 your-turn 7a: impossible-value check on curated telemetry (Athena)
SELECT count(*) total,
  sum(CASE WHEN vibration_mm_s<0 OR pressure_bar<0 OR power_kw<0 OR spindle_speed_rpm<0 OR temperature_c>1500 OR temperature_c<-50 THEN 1 ELSE 0 END) impossible
FROM aeroforge_curated.telemetry;
SELECT sum(CASE WHEN dq_temp_converted THEN 1 ELSE 0 END) f_conv, sum(CASE WHEN dq_temp_missing THEN 1 ELSE 0 END) t_missing,
  sum(CASE WHEN dq_late_arrival THEN 1 ELSE 0 END) late FROM aeroforge_curated.telemetry;
