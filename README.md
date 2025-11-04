# IoT Analyzer

IoT‑Analyzer is a distributed analytics platform built on a multi‑node Apache Cassandra database to reliably collect, store, and query massive streams of sensor data from devices worldwide. By integrating Apache Kafka for real‑time message streaming, it seamlessly ingests high‑velocity API feeds, while its decentralized architecture ensures fault tolerance and easy horizontal scaling. Together, these components deliver continuous data availability and swift analytic insights, making IoT‑Analyzer a perfect fit for large‑scale, globally distributed IoT monitoring.


## Project Overview

The platform is designed to be a scalable and extensible system for handling IoT data. It consists of the following key parts:

1.  **Data Ingestion:** Producer services are implemented in Python using kafka-python. They poll external sensor APIs (ThingSpeak, OpenMeteo) for JSON‑encoded readings, apply retry logic, and publish every record to a Kafka topic for downstream processing.
2.  **Data Processing:**Consumer services subscribe to the same Kafka topic, deserialize incoming messages, and insert them into Cassandra’s uruguay_weather_data table via the  cassandra-driver. Containers are wired to wait for both Kafka and Cassandra readiness, and writes use a QUORUM consistency level to balance availability and durability .
3.  **Anomaly Detection:** A standalone Python script continuously queries the database to identify anomalies in the collected data. More Scripts can be added depending on the need.
4.  **Monitoring:** Prometheus is used to scrape metrics from the various components, and JMX Exporter is used to get metrics from Cassandra.

## Technologies Used

*   **Python:** All core logic—data producers, Kafka consumers, and anomaly‑detection scripts—are implemented in Python.
*   **Docker & Docker Compose:** Each service (producers, consumers, Cassandra, Kafka, Prometheus) is containerized via Dockerfiles and orchestrated with a unified docker-compose.yml. .
*   **Apache Kafka:** Serves as the central message bus—producer scripts push JSON readings into Kafka topics, and consumer scripts pull those messages for downstream processing.
*   **Apache Cassandra:** A multi‑node Cassandra cluster stores time‑series IoT data; Python consumers use the official driver to write into the casandra tables at QUORUM consistency.
*   **Prometheus:** Scrapes metrics from all components—especially Cassandra—via exposed endpoints to provide cluster health and performance dashboards. 
*   **JMX Exporter:** Runs alongside each Cassandra node to expose JMX metrics on port 50000, enabling Prometheus to collect detailed database statistics..


## Getting Started

To get the application running, you will need to have Docker and Docker Compose installed.

1.  **Clone the repository:**
    ```bash
    git clone <repository-url>
    cd iot-analyzer
    ```

2.  **Start the services:**
    ```bash
    docker-compose up -d
    ```
    This command will build the Docker images and start all the services defined in the `docker-compose.yml` file in detached mode.

3.  **View the logs:**
    To view the logs of a specific service, you can use the following command:
    ```bash
    docker-compose logs -f <service-name>
    ```
    (e.g., `docker-compose logs -f traffic_producer`)

4.  **Stop the services:**
    ```bash
    docker-compose down
    ```
