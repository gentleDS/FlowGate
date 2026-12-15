#include "http/downstream.h"
#include "http/relay.h"
#include "scheduling/dispatcher.h"

#include <boost/beast/http.hpp>
#include <curl/curl.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>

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

struct Configuration {
    flowgate::http::Upstream upstream{
        setting("FG_UPSTREAM", "http://127.0.0.1:9001/v1/chat/completions"),
        setting("FG_UPSTREAM_KEY")};
    std::string interactive = setting("FG_CHAT_KEY");
    std::string batch = setting("FG_BATCH_KEY");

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

void onRequest(const TcpConnectionPtr &conn, muduo::net::Buffer *input, const Configuration &config,
               flowgate::Dispatcher &dispatcher) {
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
                                  upstream = config.upstream, deadline] {
            flowgate::http::Output sink{
                [output](std::string_view chunk) { return output->write(chunk); },
                [output] { return output->cancelled(); }};
            const auto remaining =
                std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
            try {
                output->finish(flowgate::http::relay(upstream, body, sink, remaining));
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
    const Configuration config;
    if (config.interactive.empty() || config.batch.empty() || config.interactive == config.batch ||
        config.upstream.bearer.find_first_of("\r\n") != std::string::npos) {
        std::cerr << "Set distinct FG_CHAT_KEY and FG_BATCH_KEY and a valid upstream key\n";
        return 2;
    }
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
        return 1;
    }
    {
        muduo::net::EventLoop loop;
        muduo::net::TcpServer server(&loop, muduo::net::InetAddress(8080, true), "FlowGate");
        flowgate::Dispatcher dispatcher({});
        server.setThreadNum(2);
        server.setConnectionCallback(connectionChanged);
        server.setMessageCallback(
            [&](const TcpConnectionPtr &conn, muduo::net::Buffer *input, muduo::Timestamp) {
                onRequest(conn, input, config, dispatcher);
            });
        server.start();
        loop.loop();
    }
    curl_global_cleanup();
}
