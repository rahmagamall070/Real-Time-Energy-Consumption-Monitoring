
CREATE TABLE IF NOT EXISTS device_consumption (
    id SERIAL PRIMARY KEY,
    window_time TIMESTAMP,
    device_name VARCHAR(100),
    total_kwh DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS power_alerts (
    id SERIAL PRIMARY KEY,
    alert_time TIMESTAMP,
    device_name VARCHAR(100),
    power_kw DOUBLE PRECISION,
    message TEXT
);
