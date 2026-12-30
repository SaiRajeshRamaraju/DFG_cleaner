#pragma once
#ifndef FILE_CACHE_READER_HPP
#define FILE_CACHE_READER_HPP

#include <atomic>
#include <climits>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <sys/inotify.h>
#include <thread>
#include <unordered_map>
#include <unordered_set>

// Buffer length macro required for inotify read events
#define EVENT_BUF_LEN (1024 * (sizeof(struct inotify_event) + NAME_MAX + 1))

// Watches target files via Linux inotify on a background polling thread.
// Invokes callback on the worker thread without holding mutex_.
class AsyncMultiFileWatcher {
public:
    // Callback signature: (event_mask, full_file_path)
    using EventCallback =
        std::function<void(uint32_t mask, const std::string& file_path)>;

    // Opens a non-blocking inotify fd so files may be added before or after
    // start(). Logs to stderr on failure, after which addFile()/start() fail.
    explicit AsyncMultiFileWatcher(EventCallback callback);
    // Stops the worker thread, removes all watches, and closes the inotify fd.
    ~AsyncMultiFileWatcher();

    // Watches file_path's parent directory for modify/create/delete/move
    // events and filters to its filename. Safe to call while running.
    // Returns false if inotify is unavailable or adding the watch fails.
    bool addFile(const std::string& file_path);

    // Spawns the background monitor thread.
    // Returns false if inotify init failed or the watcher is already running.
    bool start();
    // Signals the worker loop to exit and joins the thread if joinable.
    // No-op if not currently marked running.
    void stop();

private:
    // Reads events from inotify_fd_, sleeping 50 ms on EAGAIN/EWOULDBLOCK, and
    // invokes callback_ for watched files outside mutex_.
    void monitorLoop();

    EventCallback callback_;
    std::atomic<bool> running_;
    int inotify_fd_;
    std::thread worker_thread_;

    std::mutex mutex_;
    // Maps Watch Descriptor (wd) -> Directory path (e.g., 1 -> "/home/me/test")
    std::unordered_map<int, std::string> watch_dirs_;
    // Maps Watch Descriptor (wd) -> Set of target filenames in that directory
    std::unordered_map<int, std::unordered_set<std::string>> watched_files_;
};

#endif
