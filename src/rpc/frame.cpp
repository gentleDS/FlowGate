// Adapted from Krpcchannel.cc and Krpcprovider.cc. GPL-3.0, see COPYING.
// FlowGate 2026-12-15: add bounds, symmetric response framing and correlation.
#include "rpc/frame.h"
#include <arpa/inet.h>
#include <cstring>
#include <stdexcept>

namespace flowgate::rpc {
namespace {
constexpr uint32_t kMaxPayload = 65536;
constexpr uint32_t kMaxHeader = 1024;
constexpr uint32_t kLength = sizeof(uint32_t);
} // namespace

std::string encode(uint64_t id, bool response, const std::string &payload) {
    if (!id || payload.size() > kMaxPayload) {
        throw std::invalid_argument("invalid RPC id or payload size");
    }
    Krpc::RpcHeader header;
    header.set_service_name("GatewayControl");
    header.set_method_name("Sync");
    header.set_args_size(payload.size());
    header.set_request_id(id);
    header.set_version(1);
    header.set_response(response);

    // 延用 Krpc 的网络字节序。total_len 包含 header_len 本身，不含最前面的 4 字节。
    const auto bytes = header.SerializeAsString();
    const uint32_t total_len = kLength + bytes.size() + payload.size();
    const uint32_t net_total_len = htonl(total_len);
    const uint32_t net_header_len = htonl(bytes.size());
    std::string wire;
    wire.reserve(kLength + total_len);
    wire.append(reinterpret_cast<const char *>(&net_total_len), kLength);
    wire.append(reinterpret_cast<const char *>(&net_header_len), kLength);
    wire.append(bytes);
    wire.append(payload);
    return wire;
}

Result decode(muduo::net::Buffer &buffer, Frame &frame) {
    if (buffer.readableBytes() < kLength) {
        return Result::Incomplete;
    }
    uint32_t total = 0;
    std::memcpy(&total, buffer.peek(), kLength);
    total = ntohl(total);
    if (total < kLength || total > kLength + kMaxHeader + kMaxPayload) {
        return Result::Invalid;
    }
    if (buffer.readableBytes() < 2 * kLength) {
        return Result::Incomplete;
    }
    uint32_t headerLen = 0;
    std::memcpy(&headerLen, buffer.peek() + kLength, kLength);
    headerLen = ntohl(headerLen);
    if (!headerLen || headerLen > kMaxHeader || headerLen > total - kLength) {
        return Result::Invalid;
    }
    const auto size = total - kLength - headerLen;
    if (size > kMaxPayload) {
        return Result::Invalid;
    }
    // 半帧时不改变读指针，下一次回调可从同一位置继续解析。
    if (buffer.readableBytes() < kLength + total) {
        return Result::Incomplete;
    }
    const char *start = buffer.peek() + 2 * kLength;
    auto &header = frame.header;
    if (!header.ParseFromArray(start, headerLen) || !header.request_id() || header.version() != 1 ||
        header.args_size() != size || header.service_name() != "GatewayControl" ||
        header.method_name() != "Sync") {
        return Result::Invalid;
    }
    frame.payload.assign(start + headerLen, size);
    buffer.retrieve(kLength + total);
    return Result::Ready;
}
} // namespace flowgate::rpc
