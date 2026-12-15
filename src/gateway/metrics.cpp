#include "gateway/metrics.h"

#include <sstream>

namespace flowgate::gateway {

std::string metricsResponse(const Dispatcher::Stats &stats) {
    std::ostringstream body;
    auto emit = [&](const char *name, const char *type, const char *help, std::uint64_t value) {
        body << "# HELP flowgate_" << name << ' ' << help << '\n'
             << "# TYPE flowgate_" << name << ' ' << type << '\n'
             << "flowgate_" << name << ' ' << value << '\n';
    };
    emit("waiting", "gauge", "Jobs waiting for a worker.", stats.waiting);
    emit("active", "gauge", "Jobs currently held by workers.", stats.active);
    emit("accepted_total", "counter", "Jobs admitted to a queue.", stats.accepted);
    emit("rejected_total", "counter", "Jobs rejected before admission.", stats.rejected);
    emit("queue_expired_total", "counter", "Jobs removed by the queue timer.", stats.expired);
    emit("queue_cancelled_total", "counter", "Queued jobs removed on disconnect.",
         stats.disconnected);
    emit("finished_total", "counter", "Worker jobs finished, including errors.", stats.finished);
    const auto text = body.str();
    return "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
           "Cache-Control: no-store\r\nConnection: close\r\nContent-Length: " +
           std::to_string(text.size()) + "\r\n\r\n" + text;
}

} // namespace flowgate::gateway
