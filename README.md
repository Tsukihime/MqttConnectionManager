# MqttConnectionManager

[![Library version 0.1.0](https://img.shields.io/badge/version-0.1.0-blue)](library.json)
![Arduino framework](https://img.shields.io/badge/framework-Arduino-00979D?logo=arduino&logoColor=white)
![ESP8266 and ESP32](https://img.shields.io/badge/platforms-ESP8266%20%2B%20ESP32-E7352C?logo=espressif&logoColor=white)

MqttConnectionManager is an Arduino MQTT client for ESP8266 and Wi-Fi-capable ESP32 boards. It wraps PubSubClient with automatic reconnection, subscription recovery, and connection callbacks.

Declare `MqttConnectionManager mqtt;` to use the built-in `WiFiClient`. MqttConnectionManager waits for Wi-Fi before attempting to connect to the broker. For an external transport such as `WiFiClientSecure`, use `MqttConnectionManager mqtt(network);`. The application checks that the external transport is ready and keeps it alive for the lifetime of `MqttConnectionManager`.

## Install with PlatformIO

Add MqttConnectionManager to `lib_deps` in your PlatformIO environment.

```ini
lib_deps =
    https://github.com/Tsukihime/MqttConnectionManager.git
```

For a local clone, use an absolute path such as `file:///path/to/MqttConnectionManager` or `file://C:/Projects/MqttConnectionManager` on Windows. [PlatformIO package specifications](https://docs.platformio.org/en/stable/core/userguide/pkg/cmd_install.html#package-specifications)

PlatformIO installs `knolleary/PubSubClient` using the `^2.8` constraint declared by the library. [Library manifest](library.json)

## Publish and subscribe

Copy the sketch to `src/main.cpp` in an Arduino PlatformIO project and enter your Wi-Fi and MQTT settings. If your broker accepts anonymous connections, call `mqtt.begin(mqttHost, 1883, clientId)`. Give each board a distinct client ID and topics.

The sketch logs MQTT connection events at 115200 baud, prints messages received on `demo/board01/command`, and publishes a sample reading to `demo/board01/reading` every 10 seconds while connected.

```cpp
#include <Arduino.h>
#if defined(ESP8266)
#include <ESP8266WiFi.h>
#elif defined(ESP32)
#include <WiFi.h>
#endif
#include <MqttConnectionManager.h>

constexpr char wifiSsid[] = "YOUR_WIFI_SSID";
constexpr char wifiPassword[] = "YOUR_WIFI_PASSWORD";
constexpr char mqttHost[] = "192.168.1.10";
constexpr char mqttUser[] = "YOUR_MQTT_USER";
constexpr char mqttPassword[] = "YOUR_MQTT_PASSWORD";
constexpr char clientId[] = "mqtt_manager_demo_01";
constexpr char commandTopic[] = "demo/board01/command";
constexpr char readingTopic[] = "demo/board01/reading";

MqttConnectionManager mqtt;
unsigned long lastPublish = 0;

void setup() {
    Serial.begin(115200);
    WiFi.mode(WIFI_STA);
    WiFi.setAutoReconnect(true);
    WiFi.begin(wifiSsid, wifiPassword);

    if (!mqtt.begin(mqttHost, 1883, clientId, mqttUser, mqttPassword)) {
        Serial.println("MQTT setup failed");
        return;
    }

    mqtt.onConnect([] {
        Serial.println("MQTT connected");
    });
    mqtt.onDisconnect([] {
        Serial.println("MQTT disconnected");
    });

    const bool registered = mqtt.subscribe(commandTopic,
        [](const char* topic, const uint8_t* payload, unsigned int length) {
            Serial.print(topic);
            Serial.print(' ');
            Serial.write(payload, length);
            Serial.println();
        });
    if (!registered) {
        Serial.println("MQTT subscription setup failed");
    }
}

void loop() {
    mqtt.loop();

    const unsigned long now = millis();
    if (mqtt.connected() && now - lastPublish >= 10000) {
        lastPublish = now;
        if (!mqtt.publish(readingTopic, R"({"temperature":22.5})")) {
            Serial.println("MQTT publish failed");
        }
    }
}
```

## API

| Method | Behavior |
| --- | --- |
| `begin(host, port, clientId, username, password, packetBufferSize)` | Initializes MqttConnectionManager. Validates and stores connection settings, sets the broker address, and configures the PubSubClient buffer, which defaults to 2560 bytes. Returns `true` when configuration succeeds. Connection attempts run in `loop()`. |
| `onConnect(handler)` | Registers a callback for each successful initial connection or reconnection. `loop()` calls it once, after attempting to restore registered subscriptions. |
| `onDisconnect(handler)` | Registers a callback for the end of an active MQTT connection. `loop()` calls it once when it detects a drop. `disconnect()` or a successful `begin()` that replaces an active connection can call it synchronously. |
| `subscribe(topic, handler)` | Registers a handler for an MQTT topic filter after a successful `begin()`. Filters can use `+` for one level and a final `#` for zero or more remaining levels; either wildcard must occupy a complete level. Returns `true` when the handler is saved. `loop()` sends subscription requests to the broker. Registering the same filter again replaces its handler. |
| `publish(topic, payload, retain)` or `publish(topic, bytes, length, retain)` | Attempts to send text or bytes immediately at QoS 0. `retain` defaults to `false`. `true` means the packet was written to the network client. `false` can indicate a disconnected client, an oversized packet, or a network write error. The application can retry if needed. |
| `loop()` | Maintains the MQTT connection, sends subscription requests, and processes incoming messages. |
| `connected()` | Returns `true` when MqttConnectionManager is running and the MQTT connection is active. |
| `state()` | Returns the most recent MQTT state code recorded by `PubSubClient` for broker connection diagnostics. |
| `disconnect()` | Closes the MQTT connection and pauses MQTT processing until the next successful `begin()`. Keeps registered subscriptions and handlers. |

A `ConnectionHandler` is a `std::function<void()>`. Each event has one handler. Registering another handler replaces the previous one. Pass `{}` to clear it. Handlers report connection transitions after registration.

A successful repeated call to `begin()` closes the active MQTT connection. PubSubClient uses the same buffer to send and receive. The MQTT header, topic, and payload must fit in that buffer.

With the built-in `WiFiClient`, the first MQTT attempt runs on a call to `loop()` after the board connects to Wi-Fi. Before retrying, MqttConnectionManager waits at least five seconds after the previous attempt finishes. Connecting is synchronous and can block `loop()` until a network timeout.

After connecting, `loop()` resends registered subscription requests. If a network write fails for a subscription request, MqttConnectionManager schedules an automatic retry after at least five seconds.

Subscriptions accept MQTT topic filters, including wildcards. For example, `demo/board01/commands/#` matches `demo/board01/commands/power` and deeper command topics, while `demo/+/reading` matches one board level. `+` must occupy a complete level, and `#` must occupy the final complete level. As in MQTT, a leading wildcard does not match a topic whose first level starts with `$`; use an explicit filter such as `$SYS/#` for those topics.

An incoming message handler receives the actual topic name, a payload pointer, and the payload length in bytes. Both pointers are valid until the handler returns.

Call MqttConnectionManager methods from a single task and run `loop()` regularly. A callback can call `publish()` or `subscribe()`. Call `begin()`, `disconnect()`, and `loop()` outside callbacks.
