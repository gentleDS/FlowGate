#include "control/routes.h"
#include "rpc/frame.h"
#include "rpc/pending.h"
#include <stdexcept>

using namespace flowgate::rpc;

void check(bool value) {
    if (!value) {
        throw std::runtime_error("RPC contract failed");
    }
}

int main() {
    const std::string payload("a\0b", 3);
    const auto request = encode(7, false, payload);
    const auto response = encode(8, true, "");
    for (std::size_t i = 0; i < request.size(); ++i) {
        muduo::net::Buffer bytes;
        Frame frame;
        bytes.append(request.data(), i);
        check(decode(bytes, frame) == Result::Incomplete && bytes.readableBytes() == i);
        bytes.append(request.data() + i, request.size() - i);
        bytes.append(response);
        check(decode(bytes, frame) == Result::Ready && frame.header.request_id() == 7 &&
              !frame.header.response() && frame.payload == payload);
        check(decode(bytes, frame) == Result::Ready && frame.header.response() &&
              frame.header.request_id() == 8 && bytes.readableBytes() == 0);
    }
    for (int length : {-1, 0, 3, 8, 1000000}) {
        muduo::net::Buffer bytes;
        bytes.appendInt32(length);
        bytes.appendInt32(100);
        Frame frame;
        check(decode(bytes, frame) == Result::Invalid);
    }

    Pending calls;
    std::string order;
    auto record = [&](Pending::Reply response) { order += response.value_or("-"); };
    auto a = calls.add(record);
    auto b = calls.add(record);
    check(calls.finish(b, "B") && calls.finish(a, "A"));
    check(!calls.finish(b, "late"));
    auto expired = calls.add(record);
    check(calls.finish(expired, std::nullopt) && !calls.finish(expired, "late"));
    calls.add(record);
    calls.disconnect();
    check(order == "BA--");

    flowgate::control::RouteTable table(2);
    Routes snapshot;
    snapshot.set_revision(5);
    snapshot.add_indices(1);
    snapshot.add_indices(0);
    check(table.apply(snapshot) && table.pick() == 1 && table.pick() == 0);
    snapshot.set_revision(3);
    check(!table.apply(snapshot));
    snapshot.set_revision(6);
    snapshot.add_indices(2);
    check(!table.apply(snapshot));
    table.isolate(1);
    check(table.pick() == 0);
    table.isolate(0);
    check(!table.pick());
}
