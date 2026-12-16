#include "gateway/metrics.h"

#include <sstream>

namespace flowgate::gateway {

std::string metricsResponse(const Dispatcher::Stats &stats, const http::PressureStats &pressure) {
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
    emit("queue_cancelled_total", "counter", "Queued jobs removed on disconnect.",
         stats.disconnected);
    emit("finished_total", "counter", "Worker jobs finished, including errors.", stats.finished);
    emit("downstream_blocked", "gauge", "Transfers paused by downstream backpressure.",
         pressure.blocked.load());
    emit("downstream_pauses_total", "counter", "High-water pauses.", pressure.pauses.load());
    emit("downstream_resumes_total", "counter", "Writes resumed below low water.",
         pressure.resumes.load());
    emit("downstream_timeouts_total", "counter", "Backpressure waits that expired.",
         pressure.timeouts.load());
    const auto text = body.str();
    return "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
           "Cache-Control: no-store\r\nConnection: close\r\nContent-Length: " +
           std::to_string(text.size()) + "\r\n\r\n" + text;
}

} // namespace flowgate::gateway
