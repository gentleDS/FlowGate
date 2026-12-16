#include "control/endpoint.h"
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

    using flowgate::control::parsePeers;
    for (auto invalid : {"", "127.0.0.1:0", "127.0.0.1:1,", "bad:1234", "127.0.0.1:65536",
                         "0.0.0.0:123", "127.0.0.1:1,127.0.0.1:1"}) {
        check(!parsePeers(invalid));
    }
    auto peers = parsePeers("127.0.0.1:1,10.0.0.7:9010");
    check(peers && peers->size() == 2 && peers->front().name() == "1" &&
          peers->back().name() == "10.0.0.7:9010");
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
    check(table.apply(snapshot) && table.acquire()->index() == 1 && table.acquire()->index() == 0);
    snapshot.set_revision(3);
    check(!table.apply(snapshot));
    snapshot.set_revision(6);
    snapshot.add_indices(2);
    check(!table.apply(snapshot));
    using Outcome = flowgate::control::RouteTable::Outcome;
    check(table.revision() == 5);
    auto held = table.acquire();
    const auto other = 1 - held->index();
    for (int i = 0; i < 5; ++i) {
        check(table.acquire()->index() == other);
    }
    table.acquire()->finish(Outcome::Failed);
    auto stale = table.acquire();
    check(stale->index() == held->index());
    held->finish(Outcome::Failed);
    stale->finish(Outcome::Healthy);
    check(!table.acquire());
    const auto later = std::chrono::steady_clock::now() + std::chrono::seconds(6);
    auto first = table.acquire(later);
    auto second = table.acquire(later);
    check(first && second && first->index() != second->index() && !table.acquire(later));
    first->finish(Outcome::Healthy);
    check(table.acquire()->index() == first->index());
}
