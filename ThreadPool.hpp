#pragma once

#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <vector>

class ThreadPool {
   public:
    ThreadPool(size_t thread_num = std::thread::hardware_concurrency(),
               size_t max_task_num = 1024);
    ~ThreadPool();
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    template <class F, class... Args>
    auto submit(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>;

    auto task_count() noexcept -> size_t;
    auto thread_count() const noexcept -> size_t;

   private:
    size_t thread_num_;
    size_t max_task_num_;
    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> tasks_;
    std::mutex queue_mutex_;
    std::condition_variable condition_;
    bool stop_;
};

inline ThreadPool::ThreadPool(size_t thread_num, size_t max_task_num)
    : stop_(false), thread_num_(thread_num), max_task_num_(max_task_num) {
    if (thread_num_ == 0) throw std::runtime_error("thread_num <= 0");
    if (max_task_num_ == 0) throw std::runtime_error("max_task_num <= 0");
    workers_.reserve(thread_num_);
    for (size_t i = 0; i < thread_num_; ++i)
        workers_.emplace_back([this] {
            for (;;) {
                std::function<void()> task;

                {
                    std::unique_lock<std::mutex> lock(this->queue_mutex_);
                    this->condition_.wait(lock, [this] {
                        return this->stop_ || !this->tasks_.empty();
                    });
                    if (this->stop_ && this->tasks_.empty()) return;
                    task = std::move(this->tasks_.front());
                    this->tasks_.pop();
                }

                task();
            }
        });
}

template <class F, class... Args>
auto ThreadPool::submit(F&& f, Args&&... args)
    -> std::future<std::invoke_result_t<F, Args...>> {
    using return_type = std::invoke_result_t<F, Args...>;

#if __cplusplus >= 202002L
    auto task_ptr = std::make_shared<std::packaged_task<return_type()>>(
        [fn = std::forward<F>(f),
         tup = std::make_tuple(std::forward<Args>(args)...)]() mutable {
            return std::apply(std::move(fn), std::move(tup));
        });
#else
    auto task_ptr = std::make_shared<std::packaged_task<return_type()>>(
        std::bind(std::forward<F>(f), std::forward<Args>(args)...));
#endif

    std::future<return_type> res = task_ptr->get_future();
    {
        std::unique_lock<std::mutex> lock(queue_mutex_);
        if (stop_) throw std::runtime_error("submit on stopped ThreadPool");

        if (tasks_.size() >= max_task_num_) {
            lock.unlock();
            (*task_ptr)();
            return res;
        }

        tasks_.emplace([task = std::move(task_ptr)]() mutable { (*task)(); });
    }
    condition_.notify_one();
    return res;
}

inline auto ThreadPool::task_count() noexcept -> size_t {
    std::unique_lock<std::mutex> lock(queue_mutex_);
    return tasks_.size();
}

inline auto ThreadPool::thread_count() const noexcept -> size_t {
    return thread_num_;
}

inline ThreadPool::~ThreadPool() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        stop_ = true;
        std::queue<std::function<void()>> empty;
        std::swap(tasks_, empty);
    }
    condition_.notify_all();
    for (std::thread& worker : workers_) worker.join();
}
