#pragma once
#include <optional>
#include <string>
#include <string_view>

namespace flowgate::quota {

// 被动观察 JSON / SSE，用量缺失或不可信时继续保留预扣，不修改对外响应。
class Usage {
  public:
    void observe(std::string_view bytes, bool streaming);
    std::optional<int> finish();

  private:
    void parse(std::string_view bytes);
    void line();
    void event();
    std::string buffer_;
    std::string data_;
    bool streaming_ = false;
    bool overflow_ = false;
    bool skipLf_ = false;
    bool done_ = false;
    std::optional<int> actual_;
};
} // namespace flowgate::quota
