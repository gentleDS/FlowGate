#include "gateway/config.h"

#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <curl/curl.h>
#include <fstream>
#include <iostream>
#include <memory>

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

namespace {
// 文件优先由运维挂载，只在启动时读取一次。两种来源并存会造成轮换时使用旧密钥。
bool readSecret(const std::string &name, std::string &destination) {
    const auto path = setting((name + "_FILE").c_str());
    destination = setting(name.c_str());
    if (!path.empty()) {
        if (!destination.empty()) {
            return false;
        }
        std::ifstream stream(path, std::ios::binary);
        if (!stream) {
            return false;
        }
        char buffer[4099];
        stream.read(buffer, sizeof(buffer));
        if (stream.bad()) {
            return false;
        }
        destination.assign(buffer, stream.gcount());
        if (destination.ends_with('\n'))
            destination.pop_back();
        if (destination.ends_with('\r'))
            destination.pop_back();
        if (destination.empty()) {
            return false;
        }
    }
    return destination.size() <= 4096 &&
           std::all_of(destination.begin(), destination.end(),
                       [](unsigned char c) { return c >= 33 && c < 127; });
}

bool validEndpoint(const std::string &endpoint) {
    std::unique_ptr<CURLU, decltype(&curl_url_cleanup)> url(curl_url(), curl_url_cleanup);
    return (endpoint.starts_with("http://") || endpoint.starts_with("https://")) && url &&
           curl_url_set(url.get(), CURLUPART_URL, endpoint.c_str(), CURLU_DISALLOW_USER) ==
               CURLUE_OK;
}
} // namespace

bool Configuration::load() {
    if (!readSecret("FG_CHAT_KEY", interactive) || !readSecret("FG_BATCH_KEY", batch) ||
        !readSecret("FG_METRICS_KEY", metrics)) {
        return false;
    }
    node = setting("FG_NODE", "local");
    upstreams = {{setting("FG_UPSTREAM", "http://127.0.0.1:9001/v1/chat/completions"), {}}};
    if (!readSecret("FG_UPSTREAM_KEY", upstreams.front().bearer)) {
        return false;
    }
    const auto bind = setting("FG_BIND", "127.0.0.1");
    if (bind != "127.0.0.1" && bind != "0.0.0.0") {
        return false;
    }
    listenAll = bind == "0.0.0.0";
    if (!positiveSetting("FG_IO_THREADS", ioThreads) || ioThreads > 32 ||
        !positiveSetting("FG_WORKERS", limits.workers) || limits.workers > 256 ||
        !positiveSetting("FG_MAX_CONNECTIONS", maxConnections) || maxConnections > 65536) {
        return false;
    }
    limits.batchConcurrency = std::max<std::size_t>(1, limits.workers - 1);
    if (!positiveSetting("FG_BATCH_CONCURRENCY", limits.batchConcurrency) ||
        limits.batchConcurrency > limits.workers ||
        !positiveSetting("FG_CHAT_WEIGHT", limits.interactiveWeight) ||
        limits.interactiveWeight > 100) {
        return false;
    }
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
        upstreams.push_back({backup, {}});
        if (!readSecret("FG_BACKUP_KEY", upstreams.back().bearer)) {
            return false;
        }
    }
    auto port = setting("FG_CONTROL_PORT", "0");
    const char *end = port.data() + port.size();
    auto parsed = std::from_chars(port.data(), end, controller);
    if (parsed.ec != std::errc{} || parsed.ptr != end || node.empty() || node.size() > 64 ||
        node.find_first_of("\r\n") != std::string::npos) {
        return false;
    }
    for (const auto &upstream : upstreams) {
        if (!validEndpoint(upstream.endpoint)) {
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
