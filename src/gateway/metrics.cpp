#include "gateway/metrics.h"

#include <sstream>

namespace flowgate::gateway {

std::string metricsResponse(const Dispatcher::Stats &stats, const http::PressureStats &pressure,
                            const control::RouteTable::Stats &routing,
                            const quota::RedisSettings &redis, const Traffic &traffic) {
    std::ostringstream body;
    auto emit = [&](const char *name, const char *type, const char *help, std::uint64_t value) {
        body << "# HELP flowgate_" << name << ' ' << help << '\n'
             << "# TYPE flowgate_" << name << ' ' << type << '\n'
             << "flowgate_" << name << ' ' << value << '\n';
    };
    emit("waiting", "gauge", "Jobs waiting for a worker.", stats.waiting);
    emit("active", "gauge", "Admitted jobs, including asynchronous transfers and settlement.",
         stats.active);
    emit("accepted_total", "counter", "Jobs admitted to a queue.", stats.accepted);
    emit("rejected_total", "counter", "Jobs rejected before admission.", stats.rejected);
    emit("queue_expired_total", "counter", "Jobs removed by the queue timer.", stats.expired);
    emit("queue_cancelled_total", "counter", "Queued jobs withdrawn on disconnect or cancellation.",
         stats.disconnected);
    emit("finished_total", "counter", "Worker jobs finished, including errors.", stats.finished);
    emit("downstream_blocked", "gauge", "Transfers paused by downstream backpressure.",
         pressure.blocked.load());
    emit("downstream_pauses_total", "counter", "High-water pauses.", pressure.pauses.load());
    emit("downstream_resumes_total", "counter", "Writes resumed below low water.",
         pressure.resumes.load());
    emit("downstream_timeouts_total", "counter", "Backpressure waits that expired.",
         pressure.timeouts.load());
    emit("route_revision", "gauge", "Locally installed route revision.", routing.revision);
    emit("route_conflicts_total", "counter", "Inconsistent snapshots at the same revision.",
         routing.conflicts);
    emit("route_confirmations", "gauge", "Recent peers confirming the installed routes.",
         routing.votes);
    emit("routing_peers", "gauge", "Other gateways in the current load snapshot.", routing.peers);
    emit("cluster_active", "gauge", "Active requests in the controller sample.", routing.active);
    emit("cluster_waiting", "gauge", "Queued requests in the controller sample.", routing.waiting);
    const auto availability = redis.availability.stats();
    emit("redis_blocked", "gauge", "Quota admission circuit unavailable.", availability.blocked);
    emit("redis_failures_total", "counter", "Unconfirmed quota admission calls.",
         availability.failures);
    emit("redis_skipped_total", "counter", "Admissions rejected during cooldown.",
         availability.skipped);
    emit("usage_observed_total", "counter", "Requests with reported token usage.",
         redis.observed.load());
    emit("usage_estimated_total", "counter", "Requests retaining the token estimate.",
         redis.estimated.load());
    emit("settlement_unconfirmed_total", "counter", "Quota settlements without a reply.",
         redis.unconfirmed.load());
    traffic.render(body);
    const auto text = body.str();
    return "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
           "Cache-Control: no-store\r\nConnection: close\r\nContent-Length: " +
           std::to_string(text.size()) + "\r\n\r\n" + text;
}

} // namespace flowgate::gateway
