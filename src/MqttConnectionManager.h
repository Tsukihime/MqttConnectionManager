#pragma once

#include <Arduino.h>

#if defined(ESP8266)
    #include <ESP8266WiFi.h>
#elif defined(ESP32)
    #include <WiFi.h>
#else
    #error "Unsupported platform! Please use ESP8266 or ESP32."
#endif

#include <Client.h>
#include <PubSubClient.h>

#include <functional>
#include <memory>
#include <vector>

class MqttConnectionManager {
public:
    using ConnectionHandler = std::function<void()>;

    // The callback runs in loop(). Its arguments are valid until it returns.
    using MessageHandler = std::function<void(const char* topic, const uint8_t* payload,
                                              unsigned int length)>;

    // Uses a built-in WiFiClient and waits for Wi-Fi before connecting to the broker.
    // The caller manages the Wi-Fi connection.
    MqttConnectionManager();
    // The caller owns the supplied network client.
    explicit MqttConnectionManager(Client& network);
    MqttConnectionManager(const MqttConnectionManager&) = delete;
    MqttConnectionManager& operator=(const MqttConnectionManager&) = delete;

    // Applies connection settings and sizes the packet buffer.
    // loop() opens the connection and handles reconnects.
    bool begin(const char* host, uint16_t port, const char* clientId,
               const char* username = nullptr, const char* password = nullptr,
               uint16_t packetBufferSize = 2560);

    // Register one handler per event. An empty handler clears the registration.
    // Connect events run in loop() after a successful connection.
    // Disconnect events can also run in disconnect() or a successful repeated begin().
    void onConnect(ConnectionHandler handler);
    void onDisconnect(ConnectionHandler handler);

    // After begin(), register a callback for an exact topic. Registering the
    // same topic again replaces its callback. Subscriptions survive reconnects.
    bool subscribe(const char* topic, MessageHandler handler);

    // A true result means the QoS 0 packet was written to the network client.
    bool publish(const char* topic, const char* payload, bool retain = false);
    bool publish(const char* topic, const uint8_t* payload, unsigned int length,
                 bool retain = false);

    // Call from the same task as the other methods. A callback may publish a
    // response. Call begin(), disconnect() and loop() outside callbacks.
    void loop();
    bool connected();
    int state();
    void disconnect();  // Suspends reconnects until the next successful begin().

private:
    struct Subscription {
        String topic;
        std::shared_ptr<MessageHandler> handler;
        bool pending;
    };

    enum class SyncState { Idle, Pending, Retry };

    void configureClient();
    bool reconnect();
    void syncSubscriptions();
    void updateConnectionState(bool active);
    void dispatchMessage(const char* topic, const uint8_t* payload, unsigned int length);

    WiFiClient defaultNetwork_;
    PubSubClient client_;
    String host_;
    String clientId_;
    String username_;
    String password_;
    const bool usesDefaultNetwork_ = false;
    bool hasPassword_ = false;
    bool running_ = false;
    bool connectionActive_ = false;
    bool connectionAttempted_ = false;
    unsigned long lastConnectionAttempt_ = 0;
    std::shared_ptr<ConnectionHandler> connectHandler_;
    std::shared_ptr<ConnectionHandler> disconnectHandler_;

    std::vector<Subscription> subscriptions_;
    SyncState syncState_ = SyncState::Idle;
    unsigned long lastSyncAttempt_ = 0;
};
