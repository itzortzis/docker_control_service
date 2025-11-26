# Docker Control Service


## Steps to run the program:

1. ```sh 
   git clone 
   ```

2. ```sh 
   cd docker_control_service
   ```

3. ```sh
   conda env create -f environment.yml
   ```

4. Create a config.json file using the following structure:
    ```sh
    {
        "compose_dir": "path to project directory",
        "htpasswd_path": "path to htpasswd file",
        "fernet_key": "the secret Fernet key",
        "bootstrap_servers": "kafka server",
        "topic": "test_topic", 
        "sasl_username": "username",
        "sasl_password": "password"
    }
    ```

5. Run the main script:
    ```sh
    python kafka_subscriber
    ```


## Deploy the script as a system service:

1. Configure the locations in the registry_ctrl.service
2. Copy the file to /etc/systemd/system/:
    ```sh
    sudo cp registry_ctrl.service /etc/systemd/system/
    ```
3. Reload the systemd configuration:
    ```sh
    sudo systemctl daemon-reload
    ```
4. Enable the service to start on boot:
    ```sh
    sudo systemctl enable registry_ctrl.service
    ```
5. Start the service:
    ```sh
    sudo systemctl start my_app.service 
    ```
6. Check the status and log:
    ```sh
    sudo systemctl status my_app.service
    sudo journalctl -u my_app.service -f
    ```



## Easy to use kafka UI:

```sh
docker run -it -p 8080:8080   -e DYNAMIC_CONFIG_ENABLED=true   -e KAFKA_CLUSTERS_0_NAME=SecuredCluster   -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka_server_here -e KAFKA_CLUSTERS_0_PROPERTIES_SECURITY_PROTOCOL=SASL_PLAINTEXT   -e KAFKA_CLUSTERS_0_PROPERTIES_SASL_MECHANISM=PLAIN   -e KAFKA_CLUSTERS_0_PROPERTIES_SASL_JAAS_CONFIG='org.apache.kafka.common.security.plain.PlainLoginModule required username="username_here" password="password_here";'   provectuslabs/kafka-ui
```