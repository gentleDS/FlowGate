#include "gateway/config.h"

#include <charconv>
#include <cstdlib>
#include <iostream>

namespace flowgate::gateway {
std::string setting(const char *name, std::string fallback) {
    const char *raw = std::getenv(name);
    return raw ? raw : fallback;
}

template <class T> bool positiveSetting(const char *name, T &value) {
    if (std::getenv(name) == nullptr) {
        return true;
    }
    const auto input = setting(name);
    auto end = input.data() + input.size();
    const auto parsed = std::from_chars(input.data(), end, value);
    return parsed.ec == std::errc{} && parsed.ptr == end && value > 0;
}

bool Configuration::load() {
    interactive = setting("FG_CHAT_KEY");
    batch = setting("FG_BATCH_KEY");
    metrics = setting("FG_METRICS_KEY");
    node = setting("FG_NODE", "local");
    upstreams = {{setting("FG_UPSTREAM", "http://127.0.0.1:9001/v1/chat/completions"),
                  setting("FG_UPSTREAM_KEY")}};
    if (!positiveSetting("FG_QUEUE_TIMEOUT_MS", queueTimeoutMs) ||
        !positiveSetting("FG_REQUEST_TIMEOUT_MS", requestTimeoutMs) ||
        !positiveSetting("FG_QUEUE_CAPACITY", limits.waitingPerLane) ||
        limits.waitingPerLane > 1024 || queueTimeoutMs > 3600000 || requestTimeoutMs > 3600000) {
        return false;
    }
    limits.fifoBaseline = setting("FG_BENCH_FIFO") == "1";
    if (!positiveSetting("FG_REDIS_PORT", policy.port) || !positiveSetting("FG_RPM", policy.rpm) ||
        !positiveSetting("FG_TPM", policy.tpm)) {
        return false;
    }
#ifndef FLOWGATE_REDIS
    if (policy.port) {
        std::cerr << "rebuild with FLOWGATE_REDIS enabled\n";
        return false;
    }
#endif
    if (!positiveSetting("FG_PORT", listenPort)) {
        return false;
    }
    if (auto backup = setting("FG_BACKUP"); !backup.empty()) {
        upstreams.push_back({backup, setting("FG_BACKUP_KEY")});
    }
    auto port = setting("FG_CONTROL_PORT", "0");
    const char *end = port.data() + port.size();
    auto parsed = std::from_chars(port.data(), end, controller);
    if (parsed.ec != std::errc{} || parsed.ptr != end || node.empty() || node.size() > 64 ||
        node.find_first_of("\r\n") != std::string::npos) {
        return false;
    }
    for (const auto &upstream : upstreams) {
        if (upstream.bearer.find_first_of("\r\n") != std::string::npos) {
            return false;
        }
    }
    return !interactive.empty() && !batch.empty() && interactive != batch &&
           metrics != interactive && metrics != batch;
}

std::optional<flowgate::Lane>
Configuration::identify(const boost::beast::http::fields &fields) const {
    if (fields.count(boost::beast::http::field::authorization) != 1) {
        return std::nullopt;
    }
    auto auth = fields[boost::beast::http::field::authorization];
    if (auth == "Bearer " + interactive) {
        return flowgate::Lane::Interactive;
    }
    if (auth == "Bearer " + batch) {
        return flowgate::Lane::Batch;
    }
    return std::nullopt;
}

} // namespace flowgate::gateway
