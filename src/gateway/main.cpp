#include "control/link.h"
#include "control/registry.h"
#include "http/downstream.h"
#include "http/relay.h"
#include "quota/budget.h"
#include "scheduling/dispatcher.h"

#include <boost/beast/http.hpp>
#include <curl/curl.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>

#include <charconv>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <optional>

namespace {
namespace http = boost::beast::http;
using namespace std::chrono_literals;
using flowgate::http::Downstream;
using muduo::net::TcpConnectionPtr;
using Clock = std::chrono::steady_clock;

std::string setting(const char *name, std::string fallback = {}) {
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

struct Configuration {
    flowgate::quota::Policy policy;
    std::vector<flowgate::http::Upstream> upstreams{
        {setting("FG_UPSTREAM", "http://127.0.0.1:9001/v1/chat/completions"),
         setting("FG_UPSTREAM_KEY")}};
    std::string interactive = setting("FG_CHAT_KEY");
    std::string batch = setting("FG_BATCH_KEY");
    std::string node = setting("FG_NODE", "local");
    uint16_t controller = 0;
    uint16_t listenPort = 8080;

    bool load() {
        if (!positiveSetting("FG_REDIS_PORT", policy.port) ||
            !positiveSetting("FG_RPM", policy.rpm) || !positiveSetting("FG_TPM", policy.tpm)) {
            return false;
        }
#ifndef FLOWGATE_REDIS
        if (policy.port) {
            std::cerr << "rebuild with FLOWGATE_REDIS enabled\n";
            return false;
        }
#endif
        auto listen = setting("FG_PORT", "8080");
        auto last = listen.data() + listen.size();
        auto result = std::from_chars(listen.data(), last, listenPort);
        if (result.ec != std::errc{} || result.ptr != last || listenPort == 0) {
            return false;
        }
        if (auto backup = setting("FG_BACKUP"); !backup.empty()) {
            upstreams.push_back({backup, setting("FG_BACKUP_KEY")});
        }
        auto port = setting("FG_CONTROL_PORT", "0");
        const char *end = port.data() + port.size();
        auto parsed = std::from_chars(port.data(), end, controller);
        if (parsed.ec != std::errc{} || parsed.ptr != end || node.empty() || node.size() > 64 ||
            node.find_first_of("\r\n") != std::string::npos) {
            return false;
        }
        for (const auto &upstream : upstreams) {
            if (upstream.bearer.find_first_of("\r\n") != std::string::npos) {
                return false;
            }
        }
        return !interactive.empty() && !batch.empty() && interactive != batch;
    }

    std::optional<flowgate::Lane> identify(const http::fields &fields) const {
        if (fields.count(http::field::authorization) != 1) {
            return std::nullopt;
        }
        auto auth = fields[http::field::authorization];
        if (auth == "Bearer " + interactive) {
            return flowgate::Lane::Interactive;
        }
        if (auth == "Bearer " + batch) {
            return flowgate::Lane::Batch;
        }
        return std::nullopt;
    }
};

void reject(const TcpConnectionPtr &conn, int status, std::string_view reason) {
    conn->send(flowgate::http::errorResponse(status, reason));
    conn->shutdown();
    conn->forceCloseWithDelay(2);
}

// 一个下游连接仅处理一条请求。Session 只归所属 EventLoop 访问；
// 跨线程传递独立的 body 与 Downstream，避免线程池持有解析器或 Muduo 输入缓冲区。
struct Session {
    explicit Session(const TcpConnectionPtr &conn) : output(std::make_shared<Downstream>(conn)) {
        parser.header_limit(16 * 1024);
        parser.body_limit(1024 * 1024);
        parser.eager(true);
    }

    http::request_parser<http::string_body> parser;
    std::shared_ptr<Downstream> output;
    bool dispatched = false;
};

using SessionPtr = std::shared_ptr<Session>;

void connectionChanged(const TcpConnectionPtr &conn) {
    if (!conn->connected()) {
        if (auto session = boost::any_cast<SessionPtr>(conn->getMutableContext())) {
            (*session)->output->cancel();
        }
        return;
    }
    auto session = std::make_shared<Session>(conn);
    conn->setContext(session);
    conn->setWriteCompleteCallback(
        [output = session->output](const TcpConnectionPtr &) { output->onDrained(); });
    conn->getLoop()->runAfter(10, [weak = std::weak_ptr(conn)] {
        if (auto client = weak.lock(); client && client->connected()) {
            auto state = boost::any_cast<SessionPtr>(client->getContext());
            if (!state->dispatched) {
                state->dispatched = true;
                reject(client, 408, "request timeout");
            }
        }
    });
}

void execute(const Configuration &config, flowgate::control::RouteTable &routes,
             const std::shared_ptr<Downstream> &output, const std::string &body,
             flowgate::Lane lane, Clock::time_point deadline) {
    if (output->cancelled()) {
        return;
    }
    auto fail = [&](int status, const char *message) {
        output->finish(output->write(flowgate::http::errorResponse(status, message)));
    };
    if (Clock::now() >= deadline) {
        return fail(504, "queue timeout");
    }
    auto index = routes.pick();
    if (!index) {
        return fail(503, "no healthy upstream");
    }
    flowgate::http::Output sink{[output](std::string_view chunk) { return output->write(chunk); },
                                [output] { return output->cancelled(); },
                                {}};
#ifdef FLOWGATE_REDIS
    flowgate::quota::Budget budget(config.policy, lane == flowgate::Lane::Batch);
    const auto status = budget.reserve(body);
    if (status != 200) {
        return fail(status, status == 400   ? "invalid max_tokens"
                            : status == 429 ? "application quota exceeded"
                                            : "quota service unavailable");
    }
    sink.observe = [&](std::string_view bytes, bool streaming) {
        budget.observe(bytes, streaming);
    };
#else
    (void)lane;
#endif
    auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
    auto result = flowgate::http::relay(config.upstreams[*index], body, sink, remaining);
    if (result.upstreamFailed) {
        routes.isolate(*index);
    }
    output->finish(result.complete);
#ifdef FLOWGATE_REDIS
    if (result.complete && !result.upstreamFailed) {
        budget.settle();
    }
#endif
}

void onRequest(const TcpConnectionPtr &conn, muduo::net::Buffer *input, const Configuration &config,
               flowgate::Dispatcher &dispatcher, flowgate::control::RouteTable &routes) {
    auto session = boost::any_cast<SessionPtr>(conn->getContext());
    if (session->dispatched) {
        input->retrieveAll();
        return;
    }
    auto &parser = session->parser;
    boost::system::error_code error;
    const auto consumed =
        parser.put(boost::asio::buffer(input->peek(), input->readableBytes()), error);
    input->retrieve(consumed);
    if (error == http::error::need_more || (!error && !parser.is_done())) {
        return;
    }
    session->dispatched = true;
    if (error) {
        return reject(conn, error == http::error::body_limit ? 413 : 400, "invalid request");
    }
    auto request = parser.release();
    if (request.method() != http::verb::post || request.target() != "/v1/chat/completions") {
        return reject(conn, 404, "unknown route");
    }
    auto lane = config.identify(request);
    if (!lane) {
        return reject(conn, 401, "invalid application key");
    }

    const auto deadline = Clock::now() + 30s;
    bool accepted =
        dispatcher.submit(*lane, [output = session->output, body = std::move(request.body()),
                                  &config, &routes, deadline, lane = *lane] {
            try {
                execute(config, routes, output, body, lane, deadline);
            } catch (const std::exception &) {
                output->finish(false);
            }
        });
    if (!accepted) {
        reject(conn, 429, "queue full");
    }
}
} // namespace

int main() {
    Configuration config;
    if (!config.load()) {
        std::cerr << "Invalid keys, node name or control port\n";
        return 2;
    }
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
        return 1;
    }
    {
        muduo::net::EventLoop loop;
        muduo::net::TcpServer server(&loop, muduo::net::InetAddress(config.listenPort, true),
                                     "FlowGate");
        flowgate::control::RouteTable routes(config.upstreams.size());
        flowgate::Limits limits;
        limits.fifoBaseline = setting("FG_BENCH_FIFO") == "1";
        flowgate::Dispatcher dispatcher(limits);
        std::shared_ptr<flowgate::control::Link> control;
        auto changeEndpoint = [&](uint16_t port) {
            control.reset();
            if (port) {
                control = std::make_shared<flowgate::control::Link>(&loop, port, config.node,
                                                                    dispatcher, routes);
                control->start();
            }
        };
        auto zk = setting("FG_ZOOKEEPER");
#ifdef FLOWGATE_ZK
        std::optional<flowgate::control::Registry> discovery;
        if (!zk.empty()) {
            discovery.emplace(zk, 0, [&](uint16_t port) {
                loop.queueInLoop([&, port] { changeEndpoint(port); });
            });
        }
#else
        if (!zk.empty()) {
            std::cerr << "rebuild with FLOWGATE_ZK enabled\n";
            return 2;
        }
#endif
        if (zk.empty()) {
            changeEndpoint(config.controller);
        }
        server.setThreadNum(2);
        server.setConnectionCallback(connectionChanged);
        server.setMessageCallback(
            [&](const TcpConnectionPtr &conn, muduo::net::Buffer *input, muduo::Timestamp) {
                onRequest(conn, input, config, dispatcher, routes);
            });
        server.start();
        loop.loop();
    }
    curl_global_cleanup();
}
