import cassandra
from cassandra.cluster import Cluster

# Connect to Cassandra
cluster = Cluster(['127.0.0.1'])
session = cluster.connect()
session.set_keyspace('uruguay_weather')


ANOMALY_THRESHOLD = 20  # can be changed
def fetch_sensor_averages():
    sensors = ['temperature', 'humidity', 'pressure', 'gas', 'wind_direction', 'uv_index']
    averages = {}
    
    for sensor in sensors:
        query = f"SELECT avg({sensor}) AS average FROM uruguay_weather_data;"
        result = session.execute(query).one()
       
        averages[sensor] = result.average if result and result.average is not None else 0

    return averages

def detect_anomalies(sensor_data, averages):
    anomalies = []
    
    for sensor, value in sensor_data.items():
        avg_value = averages.get(sensor, 0)
        # Handle None values for sensor data
        if value is not None and abs(value - avg_value) > ANOMALY_THRESHOLD:
            anomalies.append((sensor, value, avg_value))
    
    return anomalies

def main():
    averages = fetch_sensor_averages()
    print("Sensor Averages:", averages)

    query = "SELECT * FROM uruguay_weather_data LIMIT 100;"  
    rows = session.execute(query)
    
    for row in rows:
        sensor_data = {
            'temperature': row.temperature,
            'humidity': row.humidity,
            'pressure': row.pressure,
            'gas': row.gas,
            'wind_direction': row.wind_direction,
            'uv_index': row.uv_index
        }
        anomalies = detect_anomalies(sensor_data, averages)
        if anomalies:
            print(f"Anomalies detected: {anomalies}")

if __name__ == "__main__":
    main()
