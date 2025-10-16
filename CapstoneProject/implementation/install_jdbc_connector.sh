#!/bin/bash
# Script to manually install JDBC connector in Kafka Connect

echo "Downloading and installing JDBC connector..."

# Stop the container
docker stop finserve-kafka-connect

# Create directory for the connector
mkdir -p ./kafka-connect-jdbc

# Download the JDBC connector zip file
echo "Downloading JDBC connector..."
curl -L -o ./kafka-connect-jdbc/kafka-connect-jdbc.zip \
  https://d1i4a15mxbxib1.cloudfront.net/api/plugins/confluentinc/kafka-connect-jdbc/versions/10.7.4/confluentinc-kafka-connect-jdbc-10.7.4.zip

# Extract the zip file
echo "Extracting connector..."
cd ./kafka-connect-jdbc
unzip -q kafka-connect-jdbc.zip
cd ..

# Download SQLite JDBC driver
echo "Downloading SQLite JDBC driver..."
curl -L -o ./kafka-connect-jdbc/confluentinc-kafka-connect-jdbc-10.7.4/lib/sqlite-jdbc-3.43.0.0.jar \
  https://repo1.maven.org/maven2/org/xerial/sqlite-jdbc/3.43.0.0/sqlite-jdbc-3.43.0.0.jar

# Copy to the container
echo "Copying connector to container..."
docker cp ./kafka-connect-jdbc/confluentinc-kafka-connect-jdbc-10.7.4 finserve-kafka-connect:/usr/share/confluent-hub-components/

# Start the container
echo "Starting Kafka Connect..."
docker start finserve-kafka-connect

# Wait for Kafka Connect to start
echo "Waiting for Kafka Connect to start..."
sleep 15

# Check if connector is loaded
echo "Checking installed connectors..."
curl -s http://localhost:8083/connector-plugins | python3 -m json.tool

echo "Done!"
