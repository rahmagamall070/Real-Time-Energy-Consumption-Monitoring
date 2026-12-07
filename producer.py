import csv
import json
import time
from kafka import KafkaProducer

# الاتصال بسيرفر كافكا
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# فتح الملفات الثلاثة
f_hems = open("HEMS_dataset.csv", "r", encoding="utf-8")
f_smart = open("smart_home_energy_usage_dataset.csv", "r", encoding="utf-8")
f_house = open("household_power_consumption.txt", "r", encoding="utf-8")

reader_hems = csv.DictReader(f_hems)
reader_smart = csv.DictReader(f_smart)
reader_house = csv.DictReader(f_house, delimiter=";")

print("Streaming data from the 3 datasets to Kafka topics... (Press Ctrl+C to stop)")

try:
    for row_hems, row_smart, row_house in zip(reader_hems, reader_smart, reader_house):
        # 1. إرسال بيانات الطاقة المتجددة إلى renewable-topic
        msg_renewable = {
            "source": "HEMS",
            "timestamp": row_hems["timestamp"],
            "device_id": "Solar_PV",
            "energy_usage": row_hems["total_demand_kW"],
            "voltage": None,
            "renewable_output": row_hems["pv_generation_kW"]
        }
        producer.send("renewable-topic", msg_renewable)

        # 2. إرسال بيانات الأجهزة إلى devices-topic
        msg_devices = {
            "source": "SmartHome",
            "timestamp": row_smart["timestamp"],
            "device_id": row_smart["appliance"],
            "energy_usage": row_smart["energy_consumption_kWh"],
            "voltage": None,
            "renewable_output": None
        }
        producer.send("devices-topic", msg_devices)

        # 3. إرسال بيانات الجهد الكهربائي إلى voltage-topic
        msg_voltage = {
            "source": "Household",
            "timestamp": f"{row_house['Date']} {row_house['Time']}",
            "device_id": "Main_Meter",
            "energy_usage": row_house["Global_active_power"],
            "voltage": row_house["Voltage"],
            "renewable_output": None
        }
        producer.send("voltage-topic", msg_voltage)

        producer.flush()
        print("Sent batch ->", msg_devices["device_id"], "| Voltage:", msg_voltage["voltage"], "| Solar:", msg_renewable["renewable_output"])
        time.sleep(1)  # إرسال قراءة كل ثانية لمحاكاة الوقت الفعلي

except KeyboardInterrupt:
    print("Stopped streaming.")
finally:
    f_hems.close()
    f_smart.close()
    f_house.close()
    producer.close()
