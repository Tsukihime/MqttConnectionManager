#include "MqttConnectionManager.h"

#include <cstring>
#include <new>
#include <utility>

namespace {
constexpr unsigned long RetryIntervalMs = 5000;
constexpr size_t PublishOverhead = MQTT_MAX_HEADER_SIZE + 2;
constexpr size_t SubscribeOverhead = MQTT_MAX_HEADER_SIZE + 5;
constexpr size_t ConnectOverhead = MQTT_MAX_HEADER_SIZE + (MQTT_VERSION == MQTT_VERSION_3_1 ? 12 : 10) + 2;

bool isExactTopic(const char* topic) {
    return topic && *topic && std::strpbrk(topic, "+#") == nullptr;
}

bool isValidTopicFilter(const char* filter) {
    if (!filter || !*filter) {
        return false;
    }

    for (const char* level = filter; *level;) {
        const char* levelEnd = std::strchr(level, '/');
        if (!levelEnd) {
            levelEnd = level + std::strlen(level);
        }

        for (const char* ch = level; ch != levelEnd; ++ch) {
            if (*ch == '#' && (ch != level || ch + 1 != levelEnd || levelEnd[0] != '\0')) {
                return false;
            }
            if (*ch == '+' && (ch != level || ch + 1 != levelEnd)) {
                return false;
            }
        }

        if (*levelEnd == '\0') {
            break;
        }
        level = levelEnd + 1;
    }
    return true;
}

bool matchesTopicFilter(const char* filter, const char* topic) {
    if (!filter || !topic || !*topic) {
        return false;
    }

    // MQTT wildcard filters at the first level do not match system topics.
    if ((filter[0] == '+' || filter[0] == '#') && topic[0] == '$') {
        return false;
    }

    const char* filterLevel = filter;
    const char* topicLevel = topic;
    while (true) {
        const char* filterEnd = std::strchr(filterLevel, '/');
        if (!filterEnd) {
            filterEnd = filterLevel + std::strlen(filterLevel);
        }
        const char* topicEnd = std::strchr(topicLevel, '/');
        if (!topicEnd) {
            topicEnd = topicLevel + std::strlen(topicLevel);
        }

        const size_t filterLength = static_cast<size_t>(filterEnd - filterLevel);
        const size_t topicLength = static_cast<size_t>(topicEnd - topicLevel);
        if (filterLength == 1 && filterLevel[0] == '#') {
            return true;
        }
        if (!(filterLength == 1 && filterLevel[0] == '+') &&
            (filterLength != topicLength || std::memcmp(filterLevel, topicLevel, filterLength) != 0)) {
            return false;
        }

        const bool filterHasMore = *filterEnd == '/';
        const bool topicHasMore = *topicEnd == '/';
        if (!filterHasMore) {
            return !topicHasMore;
        }
        if (!topicHasMore) {
            // A trailing /# matches zero remaining topic levels (for example,
            // "sensors/#" matches both "sensors" and "sensors/room/temp").
            return std::strcmp(filterEnd + 1, "#") == 0;
        }

        filterLevel = filterEnd + 1;
        topicLevel = topicEnd + 1;
    }
}

bool fitsPacket(size_t bufferSize, size_t overhead, size_t topicLength, size_t payloadLength = 0) {
    return bufferSize >= overhead && topicLength <= bufferSize - overhead &&
           payloadLength <= bufferSize - overhead - topicLength;
}
}

MqttConnectionManager::MqttConnectionManager() : client_(defaultNetwork_), usesDefaultNetwork_(true) {
    configureClient();
}

MqttConnectionManager::MqttConnectionManager(Client& network) : client_(network) {
    configureClient();
}

void MqttConnectionManager::configureClient() {
    client_.setCallback([this](char* topic, uint8_t* payload, unsigned int length) {
        dispatchMessage(topic, payload, length);
    });
    client_.setKeepAlive(60);
}

bool MqttConnectionManager::begin(const char* host, uint16_t port, const char* clientId,
                   const char* username, const char* password, uint16_t packetBufferSize) {
    if (!host || !*host || !port || !clientId || !*clientId) {
        return false;
    }

    const bool hasUsername = username && *username;
    const bool hasPassword = hasUsername && password;
    const size_t credentialsSize = (hasUsername ? 2 + std::strlen(username) : 0) +
                                   (hasPassword ? 2 + std::strlen(password) : 0);
    if (!fitsPacket(packetBufferSize, ConnectOverhead, std::strlen(clientId), credentialsSize)) {
        return false;
    }
    for (const auto& subscription : subscriptions_) {
        if (!fitsPacket(packetBufferSize, SubscribeOverhead, subscription.topic.length())) {
            return false;
        }
    }

    String nextHost;
    String nextClientId;
    String nextUsername;
    String nextPassword;
    if (!nextHost.concat(host) || !nextClientId.concat(clientId) ||
        (hasUsername && !nextUsername.concat(username)) ||
        (hasPassword && !nextPassword.concat(password)) || !client_.setBufferSize(packetBufferSize)) {
        return false;
    }

    disconnect();
    host_ = std::move(nextHost);
    clientId_ = std::move(nextClientId);
    username_ = std::move(nextUsername);
    password_ = std::move(nextPassword);
    hasPassword_ = hasPassword;
    client_.setServer(host_.c_str(), port);
    running_ = true;
    connectionAttempted_ = false;
    return true;
}

void MqttConnectionManager::onConnect(ConnectionHandler handler) {
    connectHandler_ = handler ? std::make_shared<ConnectionHandler>(std::move(handler)) : nullptr;
}

void MqttConnectionManager::onDisconnect(ConnectionHandler handler) {
    disconnectHandler_ = handler ? std::make_shared<ConnectionHandler>(std::move(handler)) : nullptr;
}

bool MqttConnectionManager::subscribe(const char* topic, MessageHandler handler) {
    if (!running_ || !handler || !isValidTopicFilter(topic) ||
        !fitsPacket(client_.getBufferSize(), SubscribeOverhead, std::strlen(topic))) {
        return false;
    }

    auto savedHandler = std::make_shared<MessageHandler>(std::move(handler));
    for (auto& subscription : subscriptions_) {
        if (subscription.topic == topic) {
            subscription.handler = std::move(savedHandler);
            return true;
        }
    }

    String savedTopic;
    if (!savedTopic.concat(topic)) {
        return false;
    }
    subscriptions_.push_back({std::move(savedTopic), std::move(savedHandler), true});
    syncState_ = SyncState::Pending;
    return true;
}

bool MqttConnectionManager::publish(const char* topic, const char* payload, bool retain) {
    if (!payload) {
        return false;
    }
    return publish(topic, reinterpret_cast<const uint8_t*>(payload), std::strlen(payload), retain);
}

bool MqttConnectionManager::publish(const char* topic, const uint8_t* payload, unsigned int length, bool retain) {
    return running_ && isExactTopic(topic) && (payload || !length) &&
           fitsPacket(client_.getBufferSize(), PublishOverhead, std::strlen(topic), length) &&
           client_.publish(topic, payload, length, retain);
}

void MqttConnectionManager::loop() {
    if (!running_) {
        return;
    }
    if (!client_.connected()) {
        updateConnectionState(false);
        if (!reconnect()) {
            return;
        }
    }

    syncSubscriptions();
    updateConnectionState(true);
    if (!client_.loop()) {
        updateConnectionState(false);
    }
}

bool MqttConnectionManager::connected() {
    return running_ && client_.connected();
}

int MqttConnectionManager::state() {
    return client_.state();
}

void MqttConnectionManager::disconnect() {
    running_ = false;
    if (client_.connected()) {
        client_.disconnect();
    }
    updateConnectionState(false);
}

bool MqttConnectionManager::reconnect() {
    if (usesDefaultNetwork_ && WiFi.status() != WL_CONNECTED) {
        return false;
    }
    if (connectionAttempted_ && millis() - lastConnectionAttempt_ < RetryIntervalMs) {
        return false;
    }

    const char* username = username_.isEmpty() ? nullptr : username_.c_str();
    const char* password = hasPassword_ ? (password_.isEmpty() ? "" : password_.c_str()) : nullptr;
    const bool connected = client_.connect(clientId_.c_str(), username, password);
    connectionAttempted_ = true;
    lastConnectionAttempt_ = millis();
    if (!connected) {
        return false;
    }

    for (auto& subscription : subscriptions_) {
        subscription.pending = true;
    }
    syncState_ = SyncState::Pending;
    return true;
}

void MqttConnectionManager::syncSubscriptions() {
    if (syncState_ == SyncState::Idle ||
        (syncState_ == SyncState::Retry && millis() - lastSyncAttempt_ < RetryIntervalMs)) {
        return;
    }

    bool retry = false;
    for (auto& subscription : subscriptions_) {
        if (subscription.pending) {
            subscription.pending = !client_.subscribe(subscription.topic.c_str());
            retry |= subscription.pending;
        }
    }
    syncState_ = retry ? SyncState::Retry : SyncState::Idle;
    lastSyncAttempt_ = millis();
}

void MqttConnectionManager::updateConnectionState(bool active) {
    if (connectionActive_ == active) {
        return;
    }
    connectionActive_ = active;
    const auto handler = active ? connectHandler_ : disconnectHandler_;
    if (handler) {
        (*handler)();
    }
}

void MqttConnectionManager::dispatchMessage(const char* topic, const uint8_t* payload, unsigned int length) {
    for (const auto& subscription : subscriptions_) {
        if (!matchesTopicFilter(subscription.topic.c_str(), topic)) {
            continue;
        }

        // A reply may overwrite PubSubClient's receive buffer during the callback.
        const size_t topicSize = std::strlen(topic) + 1;
        std::unique_ptr<uint8_t[]> message(new (std::nothrow) uint8_t[topicSize + length]);
        if (message) {
            std::memcpy(message.get(), topic, topicSize);
            std::memcpy(message.get() + topicSize, payload, length);
            const auto handler = subscription.handler;
            (*handler)(reinterpret_cast<const char*>(message.get()), message.get() + topicSize, length);
        }
        return;
    }
}
