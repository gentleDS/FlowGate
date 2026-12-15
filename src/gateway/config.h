#pragma once
#include "http/relay.h"
#include "quota/budget.h"
#include "scheduling/dispatcher.h"

#include <boost/beast/http/fields.hpp>
#include <optional>
#include <vector>

namespace flowgate::gateway {

std::string setting(const char *name, std::string fallback = {});

// 在启动线程前完成解析。所有工作线程只读同一份配置。
struct Configuration {
    flowgate::quota::Policy policy;
    std::vector<http::Upstream> upstreams;
    std::string interactive;
    std::string batch;
    std::string node;
    uint16_t controller = 0;
    uint16_t listenPort = 8080;
    bool listenAll = false;
    int ioThreads = 2;
    int maxConnections = 512;

    std::string metrics;
    int queueTimeoutMs = 30000;
    int requestTimeoutMs = 30000;
    Limits limits;

    bool load();
    std::optional<Lane> identify(const boost::beast::http::fields &fields) const;
};
} // namespace flowgate::gateway
