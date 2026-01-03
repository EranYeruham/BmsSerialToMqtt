import serial
import time
import json
import paho.mqtt.client as mqtt
from datetime import datetime

# Configuration Settings
SERIAL_PORT = '/dev/ttyUSB0'          # Serial port for RS232 communication
SERIAL_BAUDRATE = 9600               # Serial communication baud rate
MQTT_BROKER_IP = "10.10.0.33"        # Home Assistant MQTT broker IP
MQTT_PORT = 1883                     # MQTT broker port
MQTT_USERNAME = "Mqtt_server"        # MQTT username (None for no authentication)
MQTT_PASSWORD = "4x6aw1340"          # MQTT password (None for no authentication)
LOOP_INTERVAL = 10                   # Seconds between battery readings
VERBOSE_LOGGING = True               # Set to True for detailed output per battery

NUM_BATTERIES = 10                   # <<< CHANGED: number of batteries

class BatteryRS232Communicator:
    def __init__(self, port='/dev/ttyUSB0', baudrate=9600, timeout=3):
        self.port = port
        self.baudrate = baudrate
        self.timeout = timeout
        self.ser = None

    def connect(self):
        try:
            self.ser = serial.Serial(self.port, self.baudrate, timeout=self.timeout)
            return True
        except serial.SerialException as e:
            print(f"Failed to connect: {e}")
            return False

    def send_command(self, command_str, max_retries=3):
        for attempt in range(max_retries):
            try:
                if not self.ser or not self.ser.is_open:
                    if not self.connect():
                        continue

                self.ser.reset_input_buffer()
                data = command_str.encode('utf-8') + b'\r'
                self.ser.write(data)
                self.ser.flush()

                response = b''
                expected_length = 168
                chunks_received = 0

                start_time = time.time()
                while self.ser.in_waiting == 0 and time.time() - start_time < 5:
                    time.sleep(0.1)

                if self.ser.in_waiting == 0:
                    print(f"Attempt {attempt + 1}: No response from device")
                    continue

                chunk_start_time = time.time()
                while len(response) < expected_length:
                    time.sleep(0.2)

                    waiting = self.ser.in_waiting
                    if waiting > 0:
                        chunk = self.ser.read(waiting)
                        response += chunk
                        chunks_received += 1
                        chunk_start_time = time.time()
                        print(f"Chunk {chunks_received}: +{len(chunk)} bytes, total: {len(response)}/{expected_length}")

                    if time.time() - chunk_start_time > 3:
                        print(f"No new chunks for 3 seconds, stopping at {len(response)} bytes")
                        break

                    if time.time() - start_time > 15:
                        print(f"Overall timeout reached")
                        break

                if len(response) == expected_length:
                    print(f"✓ Success: Received {chunks_received} chunks totaling {len(response)} bytes")
                    return response
                else:
                    print(f"✗ Incomplete: {len(response)}/{expected_length} bytes in {chunks_received} chunks")

            except Exception as e:
                print(f"Attempt {attempt + 1} error: {e}")
                self.ser = None

            if attempt < max_retries - 1:
                print(f"Retrying in 2 seconds...")
                time.sleep(2)

        return b''


class BatteryDataParser:

    @staticmethod
    def process_temperature_chunk(chunk):
        try:
            if not chunk:
                return 0.0
            hex_str = chunk.decode('ascii')
            if not hex_str.strip():
                return 0.0
            decimal = int(hex_str, 16)

            #dec_str = f"{decimal:04d}"
            #first = int(dec_str[:2])
            #last = int(dec_str[2:])

            #result = (last - first) / 10 + 30.0
            result = decimal / 100.0
            return result
        except (ValueError, UnicodeDecodeError):
            return 0.0

    @staticmethod
    def ascii_hex_to_decimal(ascii_bytes):
        try:
            if not ascii_bytes:
                return 0
            hex_str = ascii_bytes.decode('ascii')
            if not hex_str.strip():
                return 0
            return int(hex_str, 16)
        except (ValueError, UnicodeDecodeError):
            return 0

    @staticmethod
    def ascii_hex_to_decimal_signed(ascii_bytes):
        try:
            if not ascii_bytes:
                return 0
            hex_str = ascii_bytes.decode('ascii')
            if not hex_str.strip():
                return 0

            unsigned_value = int(hex_str, 16)
            if unsigned_value >= 32768:
                return unsigned_value - 65536
            return unsigned_value
        except (ValueError, UnicodeDecodeError):
            return 0

    @staticmethod
    def bytes_to_hex_string(byte_data):
        return ' '.join(f'{b:02X}' for b in byte_data)

    def parse_response(self, response_bytes):
        if not response_bytes:
            return {"error": "No response received"}

        if len(response_bytes) < 25:
            return {"error": f"Response too short: {len(response_bytes)} bytes (minimum 25 expected)"}

        if response_bytes[0] != 0x7E:
            return {"error": f"Invalid start byte: 0x{response_bytes[0]:02X} (expected 0x7E)"}

        try:
            address = response_bytes[1:3]
            sub_id = response_bytes[3:7]
            command0 = response_bytes[7:11]
            command1 = response_bytes[11:15]
            command2 = response_bytes[15:19]
            payload = response_bytes[19:-5]
            checksum = response_bytes[-5:]

            if len(payload) < 100:
                return {"error": f"Payload too short: {len(payload)} bytes"}

            parsed_data = {
                "address": address,
                "sub_id": sub_id,
                "commands": [command0, command1, command2],
                "checksum": checksum,
                "cell_voltages": [],
                "temperatures": [],
                "current": 0,
                "voltage": 0,
                "remaining_charge": 0,
                "full_capacity": 0,
                "cycles": 0,
                "theoretical_capacity": 0,
                "battery_percentage": 0,
                "module_capacities": [],
                "full_battery_percentage": 0,
                "ins_voltage": 0
            }

            for i in range(0, min(16 * 4, len(payload)), 4):
                if i + 4 <= len(payload):
                    chunk = payload[i:i+4]
                    voltage_raw = self.ascii_hex_to_decimal(chunk)
                    parsed_data["cell_voltages"].append(voltage_raw / 1000.0)

            if len(payload) < 16 * 4 + 10:
                return {"error": "Insufficient data for complete parsing"}

            rest = payload[16 * 4:]
            if len(rest) < 2:
                return parsed_data

            rest = rest[2:]

            for i in range(0, min(9 * 4, len(rest)), 4):
                if i + 4 <= len(rest):
                    chunk = rest[i:i+4]
                    if i < 6 * 4:
                        parsed_data["temperatures"].append(self.process_temperature_chunk(chunk))
                    else:
                        value_raw = self.ascii_hex_to_decimal(chunk)
                        if i == 6 * 4:
                            value_raw = self.ascii_hex_to_decimal_signed(chunk)
                            parsed_data["current"] = value_raw / 100.0
                        elif i == 7 * 4:
                            parsed_data["voltage"] = value_raw / 1000.0
                        elif i == 8 * 4:
                            parsed_data["remaining_charge"] = value_raw / 100.0

            if len(rest) < 9 * 4 + 10:
                return parsed_data

            rest = rest[9 * 4:]
            if len(rest) >= 2:
                rest = rest[2:]

                for i in range(0, min(3 * 4, len(rest)), 4):
                    if i + 4 <= len(rest):
                        chunk = rest[i:i+4]
                        value_raw = self.ascii_hex_to_decimal(chunk)
                        if i == 0:
                            parsed_data["full_capacity"] = value_raw / 100.0
                        elif i == 4:
                            parsed_data["cycles"] = value_raw
                        elif i == 8:
                            parsed_data["theoretical_capacity"] = value_raw / 100.0

                if len(rest) >= 3 * 4 + 2:
                    rest = rest[3 * 4:]
                    if len(rest) >= 2:
                        battery_percent_chunk = rest[0:2]
                        parsed_data["battery_percentage"] = int(battery_percent_chunk.decode('ascii'), 16)

                        rest = rest[2:]
                        for i in range(0, min(4 * 4, len(rest)), 4):
                            if i + 4 <= len(rest):
                                chunk = rest[i:i+4]
                                capacity_raw = self.ascii_hex_to_decimal(chunk)
                                parsed_data["module_capacities"].append(capacity_raw / 100.0)

                        if len(rest) >= 4 * 4 + 2:
                            rest = rest[4 * 4:]
                            if len(rest) >= 2:
                                full_battery_chunk = rest[0:2]
                                parsed_data["full_battery_percentage"] = int(full_battery_chunk.decode('ascii'), 16)

                                rest = rest[2:]
                                if len(rest) >= 4:
                                    ins_voltage_chunk = rest[0:4]
                                    ins_voltage_raw = self.ascii_hex_to_decimal(ins_voltage_chunk)
                                    parsed_data["ins_voltage"] = ins_voltage_raw / 1000.0

            return parsed_data

        except Exception as e:
            return {"error": f"Parsing error: {e}"}


class MQTTPublisher:
    def __init__(self, broker_ip="10.10.0.33", broker_port=1883, username=None, password=None):
        self.broker_ip = broker_ip
        self.broker_port = broker_port
        self.username = username
        self.password = password
        self.client = mqtt.Client()
        self.connected = False

        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_publish = self._on_publish

        if username and password:
            self.client.username_pw_set(username, password)

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            print(f"Connected to MQTT broker at {self.broker_ip}:{self.broker_port}")
            self.connected = True
        else:
            print(f"Failed to connect to MQTT broker. Return code: {rc}")
            self.connected = False

    def _on_disconnect(self, client, userdata, rc):
        print("Disconnected from MQTT broker")
        self.connected = False

    def _on_publish(self, client, userdata, mid):
        pass

    def connect(self):
        try:
            self.client.connect(self.broker_ip, self.broker_port, 60)
            self.client.loop_start()

            timeout = 10
            start_time = time.time()
            while not self.connected and (time.time() - start_time) < timeout:
                time.sleep(0.1)

            return self.connected
        except Exception as e:
            print(f"Error connecting to MQTT broker: {e}")
            return False

    def disconnect(self):
        self.client.loop_stop()
        self.client.disconnect()

    def publish_battery_discovery(self, battery_number):
        if not self.connected:
            print("MQTT client not connected")
            return False

        base_topic = f"homeassistant/sensor/battery_{battery_number}"
        device_info = {
            "identifiers": [f"battery_system_{battery_number}"],
            "name": f"Battery {battery_number}",
            "model": "Battery Management System",
            "manufacturer": "Custom"
        }

        sensors = [
            ("battery_percentage", "Battery Level", "%", "battery", "measurement"),
            ("current", "Current", "A", "current", "measurement"),
            ("voltage", "Voltage", "V", "voltage", "measurement"),
            ("remaining_charge", "Remaining Charge", "Ah", "none", "measurement"),
            ("full_capacity", "Full Capacity", "Ah", "none", "measurement"),
            ("theoretical_capacity", "Theoretical Capacity", "Ah", "none", "measurement"),
            ("cycles", "Cycles", "", "none", "total"),
            ("ins_voltage", "Insulation Voltage", "V", "voltage", "measurement"),
            ("full_battery_percentage", "Full Battery Percentage", "%", "battery", "measurement"),
            ("status", "Status", "", "none", "measurement"),
        ]

        for sensor_id, name, unit, device_class, state_class in sensors:
            config = {
                "name": f"Battery {battery_number} {name}",
                "unique_id": f"battery_{battery_number}_{sensor_id}",
                "state_topic": f"battery_system/battery_{battery_number}/{sensor_id}",
                "device": device_info,
                "availability_topic": f"battery_system/battery_{battery_number}/availability"
            }

            if unit:
                config["unit_of_measurement"] = unit
            if device_class != "none":
                config["device_class"] = device_class
            if state_class != "none":
                config["state_class"] = state_class

            discovery_topic = f"{base_topic}_{sensor_id}/config"
            self.client.publish(discovery_topic, json.dumps(config), retain=True)

        for i in range(6):
            config = {
                "name": f"Battery {battery_number} Temperature {i+1}",
                "unique_id": f"battery_{battery_number}_temp_{i+1}",
                "state_topic": f"battery_system/battery_{battery_number}/temperature_{i+1}",
                "unit_of_measurement": "°C",
                "device_class": "temperature",
                "state_class": "measurement",
                "device": device_info,
                "availability_topic": f"battery_system/battery_{battery_number}/availability"
            }
            discovery_topic = f"{base_topic}_temp_{i+1}/config"
            self.client.publish(discovery_topic, json.dumps(config), retain=True)

        for i in range(16):
            config = {
                "name": f"Battery {battery_number} Cell {i+1} Voltage",
                "unique_id": f"battery_{battery_number}_cell_{i+1}",
                "state_topic": f"battery_system/battery_{battery_number}/cell_{i+1}_voltage",
                "unit_of_measurement": "V",
                "device_class": "voltage",
                "state_class": "measurement",
                "device": device_info,
                "availability_topic": f"battery_system/battery_{battery_number}/availability"
            }
            discovery_topic = f"{base_topic}_cell_{i+1}/config"
            self.client.publish(discovery_topic, json.dumps(config), retain=True)

        for i in range(4):
            config = {
                "name": f"Battery {battery_number} Module {i+1} Capacity",
                "unique_id": f"battery_{battery_number}_module_{i+1}",
                "state_topic": f"battery_system/battery_{battery_number}/module_{i+1}_capacity",
                "unit_of_measurement": "Ah",
                "device_class": "none",
                "state_class": "measurement",
                "device": device_info,
                "availability_topic": f"battery_system/battery_{battery_number}/availability"
            }
            discovery_topic = f"{base_topic}_module_{i+1}/config"
            self.client.publish(discovery_topic, json.dumps(config), retain=True)

        return True

    def publish_battery_data(self, battery_number, battery_data, status="online"):
        if not self.connected:
            print("MQTT client not connected")
            return False

        base_topic = f"battery_system/battery_{battery_number}"
        availability = "online" if status == "online" and "error" not in battery_data else "offline"
        self.client.publish(f"{base_topic}/availability", availability, retain=True)
        self.client.publish(f"{base_topic}/status", status)

        if status == "online" and "error" not in battery_data:
            main_sensors = [
                "battery_percentage", "current", "voltage", "remaining_charge",
                "full_capacity", "theoretical_capacity", "cycles",
                "ins_voltage", "full_battery_percentage"
            ]

            for sensor in main_sensors:
                if sensor in battery_data:
                    self.client.publish(
                        f"{base_topic}/{sensor}",
                        round(battery_data[sensor], 3) if isinstance(battery_data[sensor], float) else battery_data[sensor]
                    )

            for i, temp in enumerate(battery_data.get("temperatures", []), 1):
                self.client.publish(f"{base_topic}/temperature_{i}", round(temp, 2), retain=False)

            for i, voltage in enumerate(battery_data.get("cell_voltages", []), 1):
                self.client.publish(f"{base_topic}/cell_{i}_voltage", round(voltage, 3))

            for i, capacity in enumerate(battery_data.get("module_capacities", []), 1):
                self.client.publish(f"{base_topic}/module_{i}_capacity", round(capacity, 2))

            clean_data = {k: v for k, v in battery_data.items()
                          if k not in ['address', 'sub_id', 'commands', 'checksum']}
            clean_data['timestamp'] = datetime.now().isoformat()
            self.client.publish(f"{base_topic}/data", json.dumps(clean_data))

        return True

    def publish_system_summary(self, all_battery_data, battery_status):
        if not self.connected:
            print("MQTT client not connected")
            return False

        if all_battery_data:
            total_charge = sum(data['remaining_charge'] for data in all_battery_data)
            total_capacity = sum(data['full_capacity'] for data in all_battery_data)
            avg_battery_percent = sum(data['battery_percentage'] for data in all_battery_data) / len(all_battery_data)
            total_current = sum(data['current'] for data in all_battery_data)
            active_batteries = len(all_battery_data)

            system_data = {
                "total_charge": round(total_charge, 2),
                "total_capacity": round(total_capacity, 2),
                "average_battery_level": round(avg_battery_percent, 1),
                "total_current": round(total_current, 2),
                "active_batteries": active_batteries,
                "total_batteries": NUM_BATTERIES,  # <<< CHANGED
                "system_efficiency": round((total_charge / total_capacity * 100), 1) if total_capacity > 0 else 0,
                "timestamp": datetime.now().isoformat()
            }

            for key, value in system_data.items():
                if key != "timestamp":
                    self.client.publish(f"battery_system/summary/{key}", value)

            self.client.publish("battery_system/summary/data", json.dumps(system_data))

            status_summary = {f"battery_{i}": battery_status.get(i, "unknown") for i in range(1, NUM_BATTERIES + 1)}
            self.client.publish("battery_system/summary/battery_status", json.dumps(status_summary))

        return True


def build_battery_commands(num_batteries: int) -> list[str]:
    """
    Generates commands like:
    ~25014642E00201FD30 ... ~25014642E0020AFD27 for num_batteries=10
    Pattern observed in your working list:
      ID increments 01..07
      Last byte decrements 0x30..0x2A (i.e., 0x31 - battery_number)
    """
    commands = []

    for n in range(1, num_batteries + 1):
        batt_id = f"{n:02X}"                 # 01..09, 0A, 0B...
        body = f"25014642E002{batt_id}"      # no ~, no checksum
        checksum = (-sum(body.encode("ascii"))) & 0xFFFF
        commands.append(f"~{body}{checksum:04X}")

    return commands


def main():
    communicator = BatteryRS232Communicator(port=SERIAL_PORT, baudrate=SERIAL_BAUDRATE)
    parser = BatteryDataParser()

    if MQTT_USERNAME and MQTT_PASSWORD:
        mqtt_publisher = MQTTPublisher(broker_ip=MQTT_BROKER_IP, broker_port=MQTT_PORT,
                                       username=MQTT_USERNAME, password=MQTT_PASSWORD)
    else:
        mqtt_publisher = MQTTPublisher(broker_ip=MQTT_BROKER_IP, broker_port=MQTT_PORT)

    mqtt_connected = mqtt_publisher.connect()
    if not mqtt_connected:
        print("Failed to connect to MQTT broker. Continuing without MQTT...")
        mqtt_publisher = None

    discovery_published = False
    if mqtt_publisher and mqtt_connected:
        print("Publishing Home Assistant discovery messages...")
        for i in range(1, NUM_BATTERIES + 1):   # <<< CHANGED
            mqtt_publisher.publish_battery_discovery(i)
        discovery_published = True
        time.sleep(1)
        print("Discovery messages published successfully\n")

    print("Starting continuous battery monitoring...")
    print(f"Reading interval: {LOOP_INTERVAL} seconds")
    print(f"Serial port: {SERIAL_PORT} @ {SERIAL_BAUDRATE} baud")
    print(f"MQTT broker: {MQTT_BROKER_IP}:{MQTT_PORT}")
    print(f"Monitoring {NUM_BATTERIES} batteries")  # <<< CHANGED
    print("Detailed output: Always enabled for every battery")
    print("Press Ctrl+C to stop\n")

    loop_count = 0

    try:
        while True:
            loop_count += 1
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            print(f"\n{'='*60}")
            print(f"MONITORING CYCLE #{loop_count} - {current_time}")
            print(f"{'='*60}")

            if mqtt_publisher and not mqtt_publisher.connected:
                print("MQTT connection lost. Attempting to reconnect...")
                mqtt_connected = mqtt_publisher.connect()
                if mqtt_connected and not discovery_published:
                    print("Republishing discovery messages...")
                    for i in range(1, NUM_BATTERIES + 1):  # <<< CHANGED
                        mqtt_publisher.publish_battery_discovery(i)
                    discovery_published = True
                    time.sleep(1)
                elif not mqtt_connected:
                    print("MQTT reconnection failed. Continuing without MQTT for this cycle...")

            successful_readings = 0
            failed_readings = 0

            commands = build_battery_commands(NUM_BATTERIES)  # <<< CHANGED (generated)
            print(f"Reading data from {NUM_BATTERIES} batteries...")

            all_battery_data = []
            battery_status = {}

            start_time = time.time()
            for i, command in enumerate(commands, 1):
                print(f"Battery {i}: ", end="")
                try:
                    response = communicator.send_command(command)
                    print("RAW:", response)

                    if response:
                        if len(response) != 168:
                            print(f"SHORT RESPONSE ({len(response)} bytes) - OFFLINE")
                            battery_status[i] = "offline"
                            failed_readings += 1
                            continue

                        parsed_data = parser.parse_response(response)

                        if "error" not in parsed_data:
                            parsed_data['battery_number'] = i
                            all_battery_data.append(parsed_data)
                            battery_status[i] = "online"
                            successful_readings += 1

                            print(f"ONLINE - {parsed_data['battery_percentage']}% | {parsed_data['voltage']:.3f}V | {parsed_data['current']:.2f}A")
                            print(f"    Remaining Charge: {parsed_data['remaining_charge']:.2f}kWh")
                            print(f"    Full Capacity: {parsed_data['full_capacity']:.2f}kWh")
                            print(f"    Cycles: {parsed_data['cycles']}")
                            print(f"    Temperatures: {[f'{t:.1f}°C' for t in parsed_data['temperatures'][:3]]}")

                            if mqtt_publisher and mqtt_publisher.connected:
                                mqtt_publisher.publish_battery_data(i, parsed_data, "online")

                        else:
                            print(f"PARSE ERROR - {parsed_data['error']}")
                            battery_status[i] = "error"
                            failed_readings += 1
                    else:
                        print("NO RESPONSE - OFFLINE")
                        battery_status[i] = "no_response"
                        failed_readings += 1

                except Exception as e:
                    print(f"COMMUNICATION ERROR - {e}")
                    battery_status[i] = "error"
                    failed_readings += 1
                    if mqtt_publisher and mqtt_publisher.connected:
                        mqtt_publisher.publish_battery_data(i, {}, "error")

            reading_time = time.time() - start_time

            print(f"\n{'-'*30} CYCLE SUMMARY {'-'*30}")
            print(f"Reading Status: {successful_readings} successful, {failed_readings} failed")
            print(f"Reading Time: {reading_time:.2f} seconds (sequential)")

            if all_battery_data:
                total_charge = sum(data['remaining_charge'] for data in all_battery_data)
                total_capacity = sum(data['full_capacity'] for data in all_battery_data)
                avg_battery_percent = sum(data['battery_percentage'] for data in all_battery_data) / len(all_battery_data)
                total_current = sum(data['current'] for data in all_battery_data)

                print(f"System Status: {len(all_battery_data)}/{NUM_BATTERIES} batteries online")
                print(f"Total Charge: {total_charge:.2f}kWh | Total Capacity: {total_capacity:.2f}kWh")
                print(f"Average Level: {avg_battery_percent:.1f}% | Total Current: {total_current:.2f}A")

                offline_batteries = [i for i in range(1, NUM_BATTERIES + 1) if battery_status.get(i) != "online"]
                if offline_batteries:
                    print(f"Offline Batteries: {offline_batteries}")

                if mqtt_publisher and mqtt_publisher.connected:
                    mqtt_publisher.publish_system_summary(all_battery_data, battery_status)

            else:
                print("System Status: All batteries offline or not responding")
                for i in range(1, NUM_BATTERIES + 1):
                    status = battery_status.get(i, "unknown")
                    print(f"  Battery {i}: {status}")

                if mqtt_publisher and mqtt_publisher.connected:
                    mqtt_publisher.publish_system_summary([], battery_status)

            mqtt_status = "Connected" if mqtt_publisher and mqtt_publisher.connected else "Disconnected"
            print(f"MQTT Status: {mqtt_status}")
            print(f"{'-'*75}")
            print(f"Cycle #{loop_count} completed. Next reading in {LOOP_INTERVAL} seconds...")

            time.sleep(LOOP_INTERVAL)

    except KeyboardInterrupt:
        print("\n\nShutdown requested by user (Ctrl+C)")

    except Exception as e:
        print(f"\nUnexpected error in main loop: {e}")

    finally:
        print("Cleaning up...")
        if mqtt_publisher:
            try:
                for i in range(1, NUM_BATTERIES + 1):  # <<< CHANGED
                    mqtt_publisher.client.publish(f"battery_system/battery_{i}/availability", "offline", retain=True)
                time.sleep(1)
                mqtt_publisher.disconnect()
                print("Disconnected from MQTT broker")
            except Exception as e:
                print(f"Error during MQTT cleanup: {e}")

        print("Battery monitoring stopped")


if __name__ == "__main__":
    print("="*80)
    print("     RELIABLE BATTERY MONITORING - YOUR WORKING v7 + DETAILED OUTPUT")
    print("="*80)
    print(f"Configuration:")
    print(f"  Serial Port: {SERIAL_PORT} @ {SERIAL_BAUDRATE} baud")
    print(f"  MQTT Broker: {MQTT_BROKER_IP}:{MQTT_PORT}")
    print(f"  Authentication: {'Enabled' if MQTT_USERNAME else 'Disabled'}")
    print(f"  Loop Interval: {LOOP_INTERVAL} seconds")
    print(f"  Batteries: {NUM_BATTERIES}")  # <<< CHANGED
    print(f"  Detailed Output: Always Enabled")
    print(f"  Reading Mode: Sequential (Reliable)")
    print("="*80)
    print()

    main()
