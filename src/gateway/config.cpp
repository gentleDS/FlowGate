#include "gateway/config.h"

#include <algorithm>
#include <arpa/inet.h>
#include <charconv>
#include <cstdlib>
#include <curl/curl.h>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <unordered_set>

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
    quota::Policy policy;
    if (!readSecret("FG_METRICS_KEY", metrics)) {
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
    if (!positiveSetting("FG_DRAIN_SECONDS", drainSeconds) || drainSeconds > 3600 ||
        !positiveSetting("FG_IO_THREADS", ioThreads) || ioThreads > 32 ||
        !positiveSetting("FG_WORKERS", limits.workers) || limits.workers > 256 ||
        !positiveSetting("FG_MAX_CONNECTIONS", maxConnections) || maxConnections > 65536) {
        return false;
    }
    if (!positiveSetting("FG_MAX_INFLIGHT", limits.maxActive) || limits.maxActive > 4096 ||
        !positiveSetting("FG_CONNECT_TIMEOUT_MS", timeouts.connectMs) ||
        !positiveSetting("FG_FIRST_BYTE_TIMEOUT_MS", timeouts.firstMs) ||
        !positiveSetting("FG_IDLE_TIMEOUT_MS", timeouts.idleMs) || timeouts.connectMs > 3600000 ||
        timeouts.firstMs > 3600000 || timeouts.idleMs > 3600000) {
        return false;
    }
    limits.batchConcurrency = std::max<std::size_t>(1, limits.capacity() - 1);
    if (!positiveSetting("FG_BATCH_CONCURRENCY", limits.batchConcurrency) ||
        limits.batchConcurrency > limits.capacity() ||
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
    const auto streamUsage = setting("FG_STREAM_USAGE", "0");
    if ((streamUsage != "0" && streamUsage != "1") ||
        !positiveSetting("FG_DEFAULT_MAX_TOKENS", redis.defaultMaxTokens) ||
        redis.defaultMaxTokens > 1000000)
        return false;
    redis.requestStreamUsage = streamUsage == "1";
    redis.host = setting("FG_REDIS_HOST", "127.0.0.1");
    in_addr address{};
    if (!positiveSetting("FG_REDIS_PORT", redis.port) || !positiveSetting("FG_RPM", policy.rpm) ||
        !positiveSetting("FG_TPM", policy.tpm) ||
        !positiveSetting("FG_CLUSTER_CONCURRENCY", policy.maxInFlight) ||
        policy.maxInFlight > 65536 || !readSecret("FG_REDIS_PASSWORD", redis.password) ||
        inet_pton(AF_INET, redis.host.c_str(), &address) != 1 ||
        (ntohl(address.s_addr) >> 24 != 127 && redis.password.empty()) ||
        (!redis.port && (policy.maxInFlight || redis.defaultMaxTokens || redis.requestStreamUsage ||
                         !redis.password.empty() || std::getenv("FG_REDIS_HOST")))) {
        return false;
    }
#ifndef FLOWGATE_REDIS
    if (redis.port) {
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
    uint16_t controller = 0;
    auto port = setting("FG_CONTROL_PORT", "0");
    const char *end = port.data() + port.size();
    auto parsed = std::from_chars(port.data(), end, controller);
    if (parsed.ec != std::errc{} || parsed.ptr != end || node.empty() || node.size() > 64 ||
        node.find_first_of("\r\n") != std::string::npos) {
        return false;
    }
    if (auto *raw = std::getenv("FG_CONTROL_PEERS")) {
        auto peers = control::parsePeers(raw);
        if (controller || !peers) {
            return false;
        }
        controllers = std::move(*peers);
    } else if (controller && setting("FG_ZOOKEEPER").empty()) {
        controllers.push_back({"127.0.0.1", controller});
    }
    routingGroup = setting("FG_ROUTING_GROUP");
    if (!positiveSetting("FG_ROUTE_QUORUM", routeQuorum) ||
        (routeQuorum > 1 &&
         (routeQuorum > controllers.size() || 2 * routeQuorum <= controllers.size())) ||
        (!routingGroup.empty() &&
         (routingGroup.size() > 64 || !std::getenv("FG_NODE") ||
          routingGroup.find_first_not_of(
              "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") !=
              std::string::npos ||
          (controllers.empty() && setting("FG_ZOOKEEPER").empty()))))
        return false;
    if (const auto *file = std::getenv("FG_MODELS_FILE")) {
        if (!redis.port || std::getenv("FG_UPSTREAM") || std::getenv("FG_BACKUP") ||
            std::getenv("FG_UPSTREAM_KEY") || std::getenv("FG_UPSTREAM_KEY_FILE") ||
            std::getenv("FG_BACKUP_KEY") || std::getenv("FG_BACKUP_KEY_FILE") ||
            !loadCatalog(file)) {
            return false;
        }
    }
    if (!positiveSetting("FG_PROVIDER_ATTEMPTS", providerAttempts) || providerAttempts > 3 ||
        (providerAttempts > 1 && models.empty()))
        return false;
    for (const auto &upstream : upstreams) {
        if (!validEndpoint(upstream.endpoint)) {
            return false;
        }
    }
    return loadApplications(policy);
}

bool Configuration::loadCatalog(const std::string &file) {
    std::ifstream input(file);
    std::unordered_map<std::string, quota::Scope> budgets;
    std::unordered_map<std::string, std::string> keys;
    std::unordered_set<std::string> uniqueKeys;
    std::string line;
    upstreams.clear();
    initialRoutes.clear();
    while (std::getline(input, line)) {
        std::istringstream row(line);
        std::string kind, id, extra;
        if (!(row >> kind) || kind.starts_with('#'))
            continue;
        if (!(row >> id) || id.size() > 128)
            return false;
        if (kind == "model" || kind == "provider") {
            quota::Policy policy;
            if (!(row >> policy.rpm >> policy.tpm >> policy.maxInFlight) || row >> extra ||
                policy.rpm <= 0 || policy.tpm <= 0 || policy.maxInFlight < 0 ||
                policy.maxInFlight > 65536)
                return false;
            quota::Scope scope{kind + ":" + id, policy};
            if (kind == "model") {
                if (id.find_first_not_of(
                        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_/:") !=
                        std::string::npos ||
                    !models.emplace(id, Model{scope}).second)
                    return false;
            } else {
                std::string key;
                if (id.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") !=
                        std::string::npos ||
                    !readSecret("FG_PROVIDER_" + id + "_KEY", key) || key.empty() ||
                    !uniqueKeys.insert(key).second || !budgets.emplace(id, scope).second)
                    return false;
                keys.emplace(id, std::move(key));
            }
            continue;
        }

        // endpoint 的声明顺序是 RPC 下标。一次声明可绑定多个模型，共用健康度与供应商预算。
        unsigned weight = 0;
        std::string url, name;
        if (kind != "endpoint" || !budgets.contains(id) || !(row >> weight >> url) || weight == 0 ||
            weight > 64 || initialRoutes.size() + weight > 64)
            return false;
        const auto index = static_cast<uint32_t>(upstreams.size());
        bool any = false;
        while (row >> name) {
            auto found = models.find(name);
            if (found == models.end())
                return false;
            found->second.endpoints |= uint64_t{1} << index;
            any = true;
        }
        if (!any)
            return false;
        upstreams.push_back({url, keys.at(id)});
        providers.push_back(budgets.at(id));
        initialRoutes.insert(initialRoutes.end(), weight, index);
    }
    return input.eof() && !input.bad() && !models.empty() &&
           std::all_of(models.begin(), models.end(),
                       [](const auto &entry) { return entry.second.endpoints != 0; });
}

bool Configuration::loadApplications(quota::Policy policy) {
    // 凭据只用于本地鉴权，队列使用下标，Redis 使用稳定应用 ID。轮换密钥不会重置预算。
    auto add = [&](Application app, const std::string &variable) {
        std::string key;
        if (!readSecret(variable, key) || key.empty() || key == metrics ||
            !credentials_.emplace("Bearer " + key, applications.size()).second) {
            return false;
        }
        app.slot = applications.size();
        app.limits.id = app.id;
        applications.push_back(std::move(app));
        return true;
    };
    auto file = setting("FG_APPS_FILE");
    if (file.empty()) {
        return add({"chat", policy, {Lane::Interactive, limits.capacity(), limits.waitingPerLane}},
                   "FG_CHAT_KEY") &&
               add({"batch", policy, {Lane::Batch, limits.capacity(), limits.waitingPerLane}},
                   "FG_BATCH_KEY");
    }
    if (limits.fifoBaseline || std::getenv("FG_CHAT_KEY") || std::getenv("FG_BATCH_KEY") ||
        std::getenv("FG_CHAT_KEY_FILE") || std::getenv("FG_BATCH_KEY_FILE") ||
        std::getenv("FG_RPM") || std::getenv("FG_TPM") || std::getenv("FG_CLUSTER_CONCURRENCY")) {
        return false;
    }
    std::ifstream input(file);
    std::unordered_set<std::string> names;
    std::string line;
    while (std::getline(input, line)) {
        std::istringstream row(line);
        std::string id, lane, extra;
        if (!(row >> id) || id.starts_with('#')) {
            continue;
        }
        AppLimits cap{};
        quota::Policy budget;
        if (!(row >> lane >> cap.concurrency >> cap.waiting >> budget.rpm >> budget.tpm) ||
            id.size() > 48 ||
            id.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != std::string::npos ||
            !names.insert(id).second || names.size() > 256 || (lane != "chat" && lane != "batch") ||
            !cap.concurrency || cap.concurrency > limits.capacity() || !cap.waiting ||
            cap.waiting > limits.waitingPerLane) {
            return false;
        }
        // 可选的第七列是跨网关的应用并发上限。保留旧的六列格式。
        row >> std::ws;
        if (!row.eof() && (!(row >> budget.maxInFlight) || row >> extra || budget.maxInFlight < 0 ||
                           budget.maxInFlight > 65536)) {
            return false;
        }
        if (redis.port ? (budget.rpm <= 0 || budget.tpm <= 0)
                       : (budget.rpm || budget.tpm || budget.maxInFlight)) {
            return false;
        }
        cap.lane = lane == "chat" ? Lane::Interactive : Lane::Batch;
        if (!add({id, budget, cap}, "FG_APP_" + id + "_KEY")) {
            return false;
        }
    }
    return input.eof() && !input.bad() && !applications.empty();
}

bool Configuration::reloadApplications(Dispatcher &dispatcher) {
    // 文件读取、凭据校验都在发布锁外完成。加载线程只有一个。
    Configuration candidate;
    candidate.limits = limits;
    candidate.redis.port = redis.port;
    candidate.metrics = metrics;
    if (!candidate.loadApplications(applications.front().budget))
        return false;

    const auto updates = candidate.schedulingLimits();
    std::unique_lock lock(appMutex);
    auto slots = dispatcher.reconfigure(updates);
    for (std::size_t i = 0; i < slots.size(); ++i)
        candidate.applications[i].slot = slots[i];
    applications.swap(candidate.applications);
    credentials_.swap(candidate.credentials_);
    return true;
}

std::vector<AppLimits> Configuration::schedulingLimits() const {
    std::vector<AppLimits> result;
    for (const auto &app : applications) {
        result.push_back(app.limits);
    }
    return result;
}

std::optional<std::size_t> Configuration::identify(const boost::beast::http::fields &fields) const {
    if (fields.count(boost::beast::http::field::authorization) != 1) {
        return std::nullopt;
    }
    const auto found =
        credentials_.find(std::string(fields[boost::beast::http::field::authorization]));
    if (found == credentials_.end()) {
        return std::nullopt;
    }
    return found->second;
}
} // namespace flowgate::gateway
