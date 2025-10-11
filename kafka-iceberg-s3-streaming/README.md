![Untitled Diagram drawio-10](https://github.com/user-attachments/assets/425f8ea8-fa0a-4bd0-a40d-7ccfca512d1a)

Build the Jar Files Kafka connect 
./scripts/init.sh

Build the Jar Files for SMT custom
 cd custom-smt/
docker run --rm -v "$(pwd)":/build -w /build maven:3.8.4-openjdk-11-slim mvn clean package

# Exec into python container 
# python3 /workspace/data_producer.py

curl -X DELETE http://localhost:8083/connectors/iceberg-sink



