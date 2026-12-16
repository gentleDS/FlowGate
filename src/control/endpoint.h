#pragma once

#include <algorithm>
#include <arpa/inet.h>
#include <charconv>
#include <compare>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace flowgate::control {

// 控制面仅接受明确的 IPv4 单播地址，不在事件循环中进行域名解析。
inline bool validAddress(const std::string &ip) {
    in_addr address{};
    if (inet_pton(AF_INET, ip.c_str(), &address) != 1) {
        return false;
    }
    const auto first = ntohl(address.s_addr) >> 24;
    return first > 0 && first < 224;
}

struct Endpoint {
    std::string ip = "127.0.0.1";
    uint16_t port = 0;
    auto operator<=>(const Endpoint &) const = default;

    // 保留旧版 ZK 的回环节点名。其他地址始终带 IP，禁止只按端口匹配。
    std::string name() const {
        return (ip == "127.0.0.1" ? "" : ip + ":") + std::to_string(port);
    }

    static std::optional<Endpoint> parse(std::string_view value) {
        Endpoint result;
        const auto colon = value.find(':');
        if (colon == std::string_view::npos) {
            return std::nullopt;
        }
        result.ip = std::string(value.substr(0, colon));
        value.remove_prefix(colon + 1);
        auto end = value.data() + value.size();
        auto parsed = std::from_chars(value.data(), end, result.port);
        if (!validAddress(result.ip) || parsed.ec != std::errc{} || parsed.ptr != end ||
            !result.port) {
            return std::nullopt;
        }
        return result;
    }
};

using Endpoints = std::vector<Endpoint>;

inline std::optional<Endpoints> parsePeers(std::string_view value) {
    Endpoints peers;
    for (;;) {
        const auto comma = value.find(',');
        auto peer = Endpoint::parse(value.substr(0, comma));
        if (!peer || peers.size() >= 8 ||
            std::find(peers.begin(), peers.end(), *peer) != peers.end()) {
            return std::nullopt;
        }
        peers.push_back(*peer);
        if (comma == std::string_view::npos) {
            return peers;
        }
        value.remove_prefix(comma + 1);
    }
}

} // namespace flowgate::control
