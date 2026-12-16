#pragma once
#include "control/endpoint.h"
#include "http/relay.h"
#include "quota/budget.h"
#include "scheduling/dispatcher.h"

#include <boost/beast/http/fields.hpp>
#include <optional>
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
};

// 在启动线程前完成解析。所有工作线程只读同一份配置。
struct Configuration {
    quota::RedisSettings redis;
    std::vector<Application> applications;
    std::vector<http::Upstream> upstreams;
    std::unordered_map<std::string, Model> models;
    std::vector<quota::Scope> providers;
    std::vector<uint32_t> initialRoutes{0};
    std::string node;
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
    std::vector<AppLimits> schedulingLimits() const;
    std::optional<std::size_t> identify(const boost::beast::http::fields &fields) const;

  private:
    bool loadCatalog(const std::string &file);
    bool loadApplications(quota::Policy policy);
    std::unordered_map<std::string, std::size_t> credentials_;
};
} // namespace flowgate::gateway
