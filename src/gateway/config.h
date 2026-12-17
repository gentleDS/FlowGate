#pragma once
#include "control/endpoint.h"
#include "http/relay.h"
#include "quota/budget.h"
#include "scheduling/dispatcher.h"

#include <boost/beast/http/fields.hpp>
#include <optional>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

namespace flowgate::gateway {

std::string setting(const char *name, std::string fallback = {});

struct Model {
    quota::Scope scope;
    uint64_t endpoints = 0;
};

struct Application {
    std::string id;
    quota::Policy budget;
    AppLimits limits;
    std::size_t slot = 0;
};

// 仅应用表可热更新。其余配置在工作线程启动后保持只读。
struct Configuration {
    quota::RedisSettings redis;
    std::vector<Application> applications;
    std::vector<http::Upstream> upstreams;
    std::unordered_map<std::string, Model> models;
    std::vector<quota::Scope> providers;
    unsigned providerAttempts = 1;
    std::vector<uint32_t> initialRoutes{0};
    std::string node;
    std::string routingGroup;
    unsigned routeQuorum = 1;
    control::Endpoints controllers;
    uint16_t listenPort = 8080;
    bool listenAll = false;
    int drainSeconds = 30;
    int ioThreads = 2;
    int maxConnections = 512;

    std::string metrics;
    int queueTimeoutMs = 30000;
    int requestTimeoutMs = 30000;
    Limits limits;
    http::Timeouts timeouts;

    bool load();
    bool reloadApplications(Dispatcher &dispatcher);
    mutable std::shared_mutex appMutex;
    std::vector<AppLimits> schedulingLimits() const;
    std::optional<std::size_t> identify(const boost::beast::http::fields &fields) const;

  private:
    bool loadCatalog(const std::string &file);
    bool loadApplications(quota::Policy policy);
    std::unordered_map<std::string, std::size_t> credentials_;
};
} // namespace flowgate::gateway
