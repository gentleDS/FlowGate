#pragma once

#include "control/routes.h"
#include "gateway/traffic.h"
#include "http/downstream.h"
#include "quota/budget.h"
#include "scheduling/dispatcher.h"
#include <string>

namespace flowgate::gateway {
// 只暴露进程级聚合数据，不按 API Key、任务 ID 或 URL 建立标签。
std::string metricsResponse(const Dispatcher::Stats &stats, const http::PressureStats &pressure,
                            const control::RouteTable::Stats &routing,
                            const quota::RedisSettings &redis, const Traffic &traffic);
} // namespace flowgate::gateway
