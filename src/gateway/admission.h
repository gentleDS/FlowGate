#pragma once

#include "control/routes.h"
#include "gateway/config.h"

#include <chrono>
#include <memory>
#include <variant>

namespace flowgate::gateway {

// 只有成功取得租约和预算后才能开始一次上游传输。两者都由请求持有直至结算。
struct Admitted {
    std::shared_ptr<control::RouteTable::Lease> route;
#ifdef FLOWGATE_REDIS
    std::shared_ptr<quota::Budget> budget;
#endif
};

struct Rejected {
    int status;
    std::string reason;
};

using Admission = std::variant<Admitted, Rejected>;
Admission admit(const Configuration &config, control::RouteTable &routes, const Application &app,
                const std::string &body, std::chrono::steady_clock::time_point deadline,
                const http::Downstream &output);

} // namespace flowgate::gateway
