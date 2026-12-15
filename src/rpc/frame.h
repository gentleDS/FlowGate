#pragma once

#include "Krpcheader.pb.h"
#include <muduo/net/Buffer.h>

namespace flowgate::rpc {

struct Frame {
    Krpc::RpcHeader header;
    std::string payload;
};

enum class Result { Ready, Incomplete, Invalid };

std::string encode(uint64_t id, bool response, const std::string &payload);
Result decode(muduo::net::Buffer &buffer, Frame &frame);

} // namespace flowgate::rpc
