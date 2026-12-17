#pragma once
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>

namespace flowgate::gateway {

// 进程内任务目录。一个应用内的任务名唯一，避免跨租户读取或取消。
// 回调只向目标连接所属的 EventLoop 投递通知，不在目录锁下操作连接。
class Tasks {
  public:
    using Key = std::pair<std::string, std::string>;
    using Notify = std::function<void()>;

    static bool valid(std::string_view name) {
        return !name.empty() && name.size() <= 96 &&
               name.find_first_not_of(
                   "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") ==
                   std::string_view::npos;
    }
    bool insert(const Key &key, Notify notify) {
        std::lock_guard lock(mutex_);
        return entries_.emplace(key, std::move(notify)).second;
    }
    void erase(const Key &key) {
        std::lock_guard lock(mutex_);
        entries_.erase(key);
    }
    bool cancel(const Key &key) {
        Notify notify;
        {
            std::lock_guard lock(mutex_);
            auto it = entries_.find(key);
            if (it == entries_.end())
                return false;
            // 保留占位到原会话退出。重复 DELETE 不会再次投递。
            notify = std::exchange(it->second, Notify{});
        }
        if (notify)
            notify();
        return true;
    }

  private:
    std::mutex mutex_;
    std::map<Key, Notify> entries_;
};
} // namespace flowgate::gateway
