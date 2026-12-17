#include "control/maintenance.h"
#include "control/plane.h"
#include "gateway/admission.h"
#include "gateway/config.h"
#include "gateway/metrics.h"
#include "gateway/tasks.h"
#include "http/downstream.h"
#include "http/relay.h"
#include "scheduling/dispatcher.h"

#include <boost/beast/http.hpp>
#include <curl/curl.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <muduo/net/TimerId.h>
#include <optional>
#include <unordered_set>

namespace {
namespace http = boost::beast::http;
using namespace std::chrono_literals;
using flowgate::http::Downstream;
using flowgate::http::PressureStats;
using muduo::net::TcpConnectionPtr;
using Clock = std::chrono::steady_clock;

using flowgate::Dispatcher;
using flowgate::gateway::Configuration;
using flowgate::gateway::setting;
using flowgate::gateway::Tasks;

static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> reloadRequested{false};
void reload(int) {
    reloadRequested.store(true);
}

std::atomic_flag draining = ATOMIC_FLAG_INIT;
void stop(int) {
    draining.test_and_set();
}

// 每轮请求独立创建 Session，连接可复用。Session 只归所属 EventLoop 访问；
// 跨线程传递独立的 body 与 Downstream，避免线程池持有解析器或 Muduo 输入缓冲区。
struct Session {
    Session(const TcpConnectionPtr &conn, Downstream::Resume resume, PressureStats &stats,
            flowgate::http::AccessLog &log, flowgate::http::Relay &relay)
        : output(std::make_shared<Downstream>(conn, std::move(resume), stats, log,
                                              [&relay] { relay.wake(); })) {
        parser.header_limit(16 * 1024);
        parser.body_limit(1024 * 1024);
        parser.eager(true);
    }

    http::request_parser<http::string_body> parser;
    std::shared_ptr<Downstream> output;
    std::optional<muduo::net::TimerId> timer;
    Dispatcher::Ticket ticket = Dispatcher::rejected;
    std::optional<Tasks::Key> task;
    bool dispatched = false;
    bool continued = false;

    void cancelTimer(muduo::net::EventLoop *loop) {
        if (timer) {
            loop->cancel(*timer);
            timer.reset();
        }
    }
};

using SessionPtr = std::shared_ptr<Session>;

void reject(const TcpConnectionPtr &conn, int status, std::string_view reason) {
    auto session = boost::any_cast<SessionPtr>(conn->getContext());
    auto &trace = session->output->trace;
    conn->send(trace.decorate(flowgate::http::errorResponse(status, reason)));
    trace.finish(true);
    conn->shutdown();
    conn->forceCloseWithDelay(2);
}

struct Service {
    const Configuration &config;
    Dispatcher &dispatcher;
    flowgate::control::RouteTable &routes;
    flowgate::http::Relay &relay;
    flowgate::http::AccessLog &log;
    std::mutex mutex{};
    std::unordered_set<TcpConnectionPtr> clients{};
    void shutdownTick(muduo::net::EventLoop &loop);
    Clock::time_point cutoff{};
    PressureStats pressure{};
    Tasks tasks{};
    flowgate::gateway::Traffic traffic{};
    void forget(const SessionPtr &session) {
        if (session->task) {
            tasks.erase(*session->task);
            session->task.reset();
        }
    }
    void requestCancel(const TcpConnectionPtr &conn,
                       const http::request<http::string_body> &request);

    void connectionChanged(const TcpConnectionPtr &conn);
    void begin(const TcpConnectionPtr &conn, bool reused);
    void onRequest(const TcpConnectionPtr &conn, muduo::net::Buffer *input);
};

// 信号处理器只设置标志。主循环停止接收新业务，连接所属 I/O 线程负责关闭空闲连接。
void Service::shutdownTick(muduo::net::EventLoop &loop) {
    if (!draining.test())
        return;
    const auto now = Clock::now();
    if (cutoff == Clock::time_point{})
        cutoff = now + std::chrono::seconds(config.drainSeconds);
    std::lock_guard lock(mutex);
    auto stats = dispatcher.stats();
    if (clients.empty() && !stats.active && !stats.waiting) {
        loop.quit();
        return;
    }
    for (const auto &conn : clients) {
        conn->getLoop()->queueInLoop([conn, expired = now >= cutoff] {
            auto state = boost::any_cast<SessionPtr>(conn->getMutableContext());
            if (expired || (state && !(*state)->dispatched))
                conn->forceClose();
        });
    }
    // 为断连回调、Redis 归还和异步日志留出最后两秒。
    if (now > cutoff + 2s)
        std::_Exit(1);
}

void Service::connectionChanged(const TcpConnectionPtr &conn) {
    if (conn->connected()) {
        {
            std::lock_guard lock(mutex);
            if (clients.size() >= static_cast<std::size_t>(config.maxConnections)) {
                conn->forceClose();
                return;
            }
            clients.insert(conn);
        }
        begin(conn, false);
        return;
    }
    {
        std::lock_guard lock(mutex);
        clients.erase(conn);
    }
    if (auto session = boost::any_cast<SessionPtr>(conn->getMutableContext())) {
        forget(*session);
        (*session)->output->cancel();
        (*session)->cancelTimer(conn->getLoop());
        if ((*session)->ticket != Dispatcher::rejected) {
            dispatcher.withdraw((*session)->ticket, Dispatcher::Reason::Disconnected);
        }
    }
}

void Service::begin(const TcpConnectionPtr &conn, bool reused) {
    if (reused && draining.test()) {
        conn->shutdown();
        conn->forceCloseWithDelay(1);
        return;
    }
    if (reused) {
        auto previous = boost::any_cast<SessionPtr>(conn->getContext());
        forget(previous);
        previous->cancelTimer(conn->getLoop());
    }
    auto session = std::make_shared<Session>(
        conn, [this](const auto &client) { begin(client, true); }, pressure, log, relay);
    conn->setContext(session);
    conn->setWriteCompleteCallback(
        [output = session->output](const TcpConnectionPtr &) { output->onProgress(); });
    session->timer = conn->getLoop()->runAfter(
        reused ? 30 : 10, [weak = std::weak_ptr(conn), request = std::weak_ptr(session), reused] {
            if (auto client = weak.lock(); client && client->connected()) {
                auto state = request.lock();
                if (state && !state->dispatched) {
                    if (reused && !state->parser.got_some() &&
                        !client->inputBuffer()->readableBytes()) {
                        client->forceClose();
                        return;
                    }
                    state->dispatched = true;
                    reject(client, 408, "request timeout");
                }
            }
        });
    if (conn->inputBuffer()->readableBytes()) {
        onRequest(conn, conn->inputBuffer());
    }
}

void execute(const Configuration &config, flowgate::control::RouteTable &routes,
             const std::shared_ptr<Downstream> &output, std::string body,
             const flowgate::gateway::Application &app, Clock::time_point deadline,
             Clock::time_point queueDeadline, bool keepAlive, Dispatcher &dispatcher,
             Dispatcher::Permit permit, flowgate::http::Relay &relay,
             flowgate::gateway::Traffic &traffic) {
    if (output->cancelled()) {
        return;
    }
    auto fail = [&](int status, const char *message) {
        output->finish(output->write(flowgate::http::errorResponse(status, message)));
    };
    if (Clock::now() >= queueDeadline) {
        return fail(504, "queue timeout");
    }
    auto decision = flowgate::gateway::admit(config, routes, app, body, deadline, *output);
    if (auto *rejected = std::get_if<flowgate::gateway::Rejected>(&decision)) {
        if (!output->cancelled())
            fail(rejected->status, rejected->reason.c_str());
        return;
    }
    auto &admitted = std::get<flowgate::gateway::Admitted>(decision);
    auto route = std::move(admitted.route);
    flowgate::http::Transfer transfer{
        config.upstreams[route->index()], std::move(body), output, keepAlive, deadline, {}, {}};
    std::function<void(bool)> settle;
#ifdef FLOWGATE_REDIS
    auto budget = std::move(admitted.budget);
    transfer.observe = [budget](std::string_view bytes, bool streaming) {
        budget->observe(bytes, streaming);
    };
    settle = [budget](bool completed) { budget->settle(completed); };
#endif
    transfer.done = [route, output, &traffic, settle = std::move(settle), &dispatcher,
                     permit = std::move(permit)](flowgate::http::Result result) mutable {
        traffic.completed(route->index(), result);
        using Outcome = flowgate::control::RouteTable::Outcome;
        route->finish(result.upstreamFailed     ? Outcome::Failed
                      : result.receivedResponse ? Outcome::Healthy
                                                : Outcome::Neutral,
                      result.retryAfter, result.firstBodyMs, result.limited);
        // Redis 结算交回工作线程，避免一次慢查询阻塞整个 curl 事件循环。
        dispatcher.complete(std::move(permit), [output, settle = std::move(settle), result] {
            output->finish(result.complete, result.reusable);
            if (settle)
                settle(result.receivedResponse && !result.upstreamFailed);
        });
    };
    relay.submit(std::move(transfer));
}

constexpr std::string_view kCancelPrefix = "/v1/requests/";

void Service::requestCancel(const TcpConnectionPtr &conn,
                            const http::request<http::string_body> &request) {
    const auto path = request.target();
    std::string id(path.data() + kCancelPrefix.size(), path.size() - kCancelPrefix.size());
    if (!Tasks::valid(id) || !request.body().empty())
        return reject(conn, 400, "invalid cancellation");
    std::shared_lock guard(config.appMutex);
    auto index = config.identify(request);
    if (!index)
        return reject(conn, 401, "invalid application key");
    if (!tasks.cancel({config.applications[*index].id, id}))
        return reject(conn, 404, "task not found");
    conn->send("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    conn->shutdown();
    conn->forceCloseWithDelay(2);
}

void Service::onRequest(const TcpConnectionPtr &conn, muduo::net::Buffer *input) {
    auto current = boost::any_cast<SessionPtr>(conn->getMutableContext());
    if (!current) {
        conn->forceClose();
        return;
    }
    auto session = *current;
    if (session->dispatched) {
        // 允许客户端提前发送后续请求，但不允许在慢流期间无限预读。
        if (input->readableBytes() > 1024 * 1024 + 16 * 1024) {
            conn->forceClose();
        }
        return;
    }
    auto &parser = session->parser;
    boost::system::error_code error;
    const auto consumed =
        parser.put(boost::asio::buffer(input->peek(), input->readableBytes()), error);
    input->retrieve(consumed);
    if (error == http::error::need_more || (!error && !parser.is_done())) {
        if (parser.is_header_done() && !session->continued &&
            parser.get().count(http::field::expect)) {
            if (!boost::beast::iequals(parser.get()[http::field::expect], "100-continue")) {
                session->dispatched = true;
                session->cancelTimer(conn->getLoop());
                return reject(conn, 417, "unsupported expectation");
            }
            session->continued = true;
            conn->send("HTTP/1.1 100 Continue\r\n\r\n");
        }
        return;
    }
    session->dispatched = true;
    session->cancelTimer(conn->getLoop());
    if (error) {
        return reject(conn, error == http::error::body_limit ? 413 : 400, "invalid request");
    }
    auto request = parser.release();
    if (request.method() == http::verb::get &&
        (request.target() == "/healthz" || request.target() == "/readyz")) {
        const bool ok =
            request.target() == "/healthz" ||
            (!draining.test() && routes.available() && !config.redis.availability.stats().blocked);
        const std::string body = ok ? "ok\n" : "unavailable\n";
        conn->send(std::string("HTTP/1.1 ") + (ok ? "200 OK" : "503 Unavailable") +
                   "\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: " +
                   std::to_string(body.size()) + "\r\n\r\n" + body);
        conn->shutdown();
        conn->forceCloseWithDelay(2);
        return;
    }
    if (request.method() == http::verb::get && request.target() == "/metrics" &&
        !config.metrics.empty()) {
        if (request.count(http::field::authorization) != 1 ||
            request[http::field::authorization] != "Bearer " + config.metrics) {
            return reject(conn, 401, "invalid metrics key");
        }
        // 监控查询不占用业务工作线程，队列饱和时仍能取到同一时刻的计数。
        conn->send(flowgate::gateway::metricsResponse(dispatcher.stats(), pressure, routes.stats(),
                                                      config.redis, traffic));
        conn->shutdown();
        conn->forceCloseWithDelay(2);
        return;
    }
    if (request.method() == http::verb::delete_ &&
        std::string_view(request.target().data(), request.target().size())
            .starts_with(kCancelPrefix))
        return requestCancel(conn, request);
    if (request.method() != http::verb::post || request.target() != "/v1/chat/completions") {
        return reject(conn, 404, "unknown route");
    }
    session->output->trace.begin();
    if (draining.test())
        return reject(conn, 503, "gateway draining");
    // 身份解析与调度入队使用同一代应用表。工作线程只捕获该请求的应用策略。
    std::shared_lock admission(config.appMutex);
    auto appIndex = config.identify(request);
    if (!appIndex) {
        return reject(conn, 401, "invalid application key");
    }

    const auto now = Clock::now();
    const auto deadline = now + std::chrono::milliseconds(config.requestTimeoutMs);
    const auto delay = std::min(config.queueTimeoutMs, config.requestTimeoutMs);
    const auto queueDeadline = now + std::chrono::milliseconds(delay);
    const bool keepAlive = request.version() == 11 && request.keep_alive();
    const auto &app = config.applications[*appIndex];
    // 自定义任务名让排队阶段也能被取消。追踪 ID 始终由服务端生成并单独透传。
    constexpr auto header = "X-FlowGate-Task-ID";
    auto name = request.count(header) ? std::string(request[header]) : session->output->trace.id();
    if (request.count(header) > 1 || !Tasks::valid(name))
        return reject(conn, 400, "invalid task id");
    Tasks::Key key{app.id, std::move(name)};
    auto notify = [this, weak = std::weak_ptr(conn), target = std::weak_ptr(session)] {
        if (auto client = weak.lock())
            client->getLoop()->queueInLoop([this, client, target] {
                auto expected = target.lock();
                auto current = boost::any_cast<SessionPtr>(client->getMutableContext());
                // 连接可能已经复用，迟到的取消绝不能影响下一条请求。
                if (!client->connected() || !expected || !current || *current != expected ||
                    !expected->task)
                    return;
                traffic.cancelling();
                expected->cancelTimer(client->getLoop());
                if (dispatcher.withdraw(expected->ticket, Dispatcher::Reason::Disconnected)) {
                    forget(expected);
                    return reject(client, 409, "request cancelled");
                }
                // 已开始的 SSE 无法再发送另一份 HTTP 状态行，沿用断连回收路径。
                expected->output->cancel();
                relay.wake();
                client->forceClose();
            });
    };
    if (!tasks.insert(key, std::move(notify)))
        return reject(conn, 409, "task already active");
    session->task = std::move(key);
    session->ticket = dispatcher.submitAsync(
        app.slot, [output = session->output, body = std::move(request.body()), this, keepAlive,
                   deadline, queueDeadline, app, now](Dispatcher::Permit permit) mutable {
            try {
                traffic.dequeued(app.limits.lane == flowgate::Lane::Batch, Clock::now() - now);
                execute(config, routes, output, std::move(body), app, deadline, queueDeadline,
                        keepAlive, dispatcher, std::move(permit), relay, traffic);
            } catch (const std::exception &) {
                output->finish(false);
            }
        });
    admission.unlock();
    if (session->ticket == Dispatcher::rejected) {
        forget(session);
        return reject(conn, 429, "queue full");
    }
    // 回调和断连都在连接所属的 I/O 线程执行。与工作线程的竞争由 withdraw 串行化。
    // 一旦工作线程抢先取走任务，只有它可以返回错误，防止流中途混入第二个 HTTP 响应。
    session->timer = conn->getLoop()->runAfter(delay / 1000.0, [weak = std::weak_ptr(conn),
                                                                ticket = session->ticket, this] {
        if (auto client = weak.lock(); client && client->connected() &&
                                       dispatcher.withdraw(ticket, Dispatcher::Reason::Expired)) {
            forget(boost::any_cast<SessionPtr>(client->getContext()));
            reject(client, 504, "queue timeout");
        }
    });
}
} // namespace

int main() {
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
        return 1;
    }
    Configuration config;
    if (!config.load()) {
        std::cerr << "Invalid credentials, timeouts, queue capacity, quota or port settings\n";
        return 2;
    }
    {
        muduo::net::EventLoop loop;
        flowgate::control::RouteTable routes(config.upstreams.size(), config.initialRoutes,
                                             config.routingGroup, config.routeQuorum);
        flowgate::control::Maintenance maintenance;
        if (!maintenance.start(routes, config.upstreams, setting("FG_ROUTE_CACHE"),
                               setting("FG_HEALTH_PATH"))) {
            std::cerr << "invalid health path\n";
            return 2;
        }
        flowgate::http::Relay relay(config.timeouts, config.limits.capacity());
        flowgate::Dispatcher dispatcher(config.limits, config.schedulingLimits());
        flowgate::http::AccessLog log(setting("FG_ACCESS_LOG") == "1");
        Service service{config, dispatcher, routes, relay, log};
        std::signal(SIGHUP, reload);
        std::jthread reloader([&](std::stop_token stopToken) {
            while (!stopToken.stop_requested()) {
                if (!draining.test() && reloadRequested.exchange(false)) {
                    bool applied = false;
                    try {
                        applied = config.reloadApplications(dispatcher);
                    } catch (const std::exception &) {
                        // 常见原因是待执行队列非空时尝试迁移优先级。
                    }
                    std::cerr << (applied ? "application update applied"
                                          : "application update rejected")
                              << std::endl;
                }
                std::this_thread::sleep_for(100ms);
            }
        });
        std::signal(SIGTERM, stop);
        std::signal(SIGINT, stop);
        loop.runEvery(0.1, [&] { service.shutdownTick(loop); });
        muduo::net::TcpServer server(
            &loop, muduo::net::InetAddress(config.listenPort, !config.listenAll), "FlowGate");
        flowgate::control::Plane plane(loop, config.node, dispatcher, routes);
        if (!plane.start(setting("FG_ZOOKEEPER"), config.controllers)) {
            std::cerr
                << "cannot initialize control plane, check RPC TLS files and FLOWGATE_ZK support\n";
            return 2;
        }
        server.setThreadNum(config.ioThreads);
        server.setConnectionCallback(
            [&service](const auto &conn) { service.connectionChanged(conn); });
        server.setMessageCallback([&](const TcpConnectionPtr &conn, muduo::net::Buffer *input,
                                      muduo::Timestamp) { service.onRequest(conn, input); });
        server.start();
        loop.loop();
    }
    curl_global_cleanup();
}
