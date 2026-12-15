#include "control/link.h"
#include "control/registry.h"
#include "gateway/config.h"
#include "gateway/metrics.h"
#include "http/downstream.h"
#include "http/relay.h"
#include "scheduling/dispatcher.h"

#include <boost/beast/http.hpp>
#include <curl/curl.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <muduo/net/TimerId.h>
#include <optional>

namespace {
namespace http = boost::beast::http;
using namespace std::chrono_literals;
using flowgate::http::Downstream;
using muduo::net::TcpConnectionPtr;
using Clock = std::chrono::steady_clock;

using flowgate::Dispatcher;
using flowgate::gateway::Configuration;
using flowgate::gateway::setting;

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
    std::optional<muduo::net::TimerId> timer;
    Dispatcher::Ticket ticket = Dispatcher::rejected;
    bool dispatched = false;

    void cancelTimer(muduo::net::EventLoop *loop) {
        if (timer) {
            loop->cancel(*timer);
            timer.reset();
        }
    }
};

using SessionPtr = std::shared_ptr<Session>;

void connectionChanged(const TcpConnectionPtr &conn, Dispatcher &dispatcher) {
    if (!conn->connected()) {
        if (auto session = boost::any_cast<SessionPtr>(conn->getMutableContext())) {
            (*session)->output->cancel();
            (*session)->cancelTimer(conn->getLoop());
            if ((*session)->ticket != Dispatcher::rejected) {
                dispatcher.withdraw((*session)->ticket, Dispatcher::Reason::Disconnected);
            }
        }
        return;
    }
    auto session = std::make_shared<Session>(conn);
    conn->setContext(session);
    conn->setWriteCompleteCallback(
        [output = session->output](const TcpConnectionPtr &) { output->onDrained(); });
    session->timer = conn->getLoop()->runAfter(10, [weak = std::weak_ptr(conn)] {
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
             flowgate::Lane lane, Clock::time_point deadline, Clock::time_point queueDeadline) {
    if (output->cancelled()) {
        return;
    }
    auto fail = [&](int status, const char *message) {
        output->finish(output->write(flowgate::http::errorResponse(status, message)));
    };
    if (Clock::now() >= queueDeadline) {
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
    session->cancelTimer(conn->getLoop());
    if (error) {
        return reject(conn, error == http::error::body_limit ? 413 : 400, "invalid request");
    }
    auto request = parser.release();
    if (request.method() == http::verb::get && request.target() == "/metrics" &&
        !config.metrics.empty()) {
        if (request.count(http::field::authorization) != 1 ||
            request[http::field::authorization] != "Bearer " + config.metrics) {
            return reject(conn, 401, "invalid metrics key");
        }
        // 监控查询不占用业务工作线程，队列饱和时仍能取到同一时刻的计数。
        conn->send(flowgate::gateway::metricsResponse(dispatcher.stats()));
        conn->shutdown();
        conn->forceCloseWithDelay(2);
        return;
    }
    if (request.method() != http::verb::post || request.target() != "/v1/chat/completions") {
        return reject(conn, 404, "unknown route");
    }
    auto lane = config.identify(request);
    if (!lane) {
        return reject(conn, 401, "invalid application key");
    }

    const auto now = Clock::now();
    const auto deadline = now + std::chrono::milliseconds(config.requestTimeoutMs);
    const auto delay = std::min(config.queueTimeoutMs, config.requestTimeoutMs);
    const auto queueDeadline = now + std::chrono::milliseconds(delay);
    session->ticket =
        dispatcher.submit(*lane, [output = session->output, body = std::move(request.body()),
                                  &config, &routes, deadline, queueDeadline, lane = *lane] {
            try {
                execute(config, routes, output, body, lane, deadline, queueDeadline);
            } catch (const std::exception &) {
                output->finish(false);
            }
        });
    if (session->ticket == Dispatcher::rejected) {
        return reject(conn, 429, "queue full");
    }
    // 回调和断连都在连接所属的 I/O 线程执行。与工作线程的竞争由 withdraw 串行化。
    // 一旦工作线程抢先取走任务，只有它可以返回错误，防止流中途混入第二个 HTTP 响应。
    session->timer = conn->getLoop()->runAfter(
        delay / 1000.0, [weak = std::weak_ptr(conn), ticket = session->ticket, &dispatcher] {
            if (auto client = weak.lock();
                client && client->connected() &&
                dispatcher.withdraw(ticket, Dispatcher::Reason::Expired)) {
                reject(client, 504, "queue timeout");
            }
        });
}
} // namespace

int main() {
    Configuration config;
    if (!config.load()) {
        std::cerr << "Invalid credentials, timeouts, queue capacity, quota or port settings\n";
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
        flowgate::Dispatcher dispatcher(config.limits);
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
        server.setConnectionCallback(
            [&dispatcher](const auto &conn) { connectionChanged(conn, dispatcher); });
        server.setMessageCallback(
            [&](const TcpConnectionPtr &conn, muduo::net::Buffer *input, muduo::Timestamp) {
                onRequest(conn, input, config, dispatcher, routes);
            });
        server.start();
        loop.loop();
    }
    curl_global_cleanup();
}
