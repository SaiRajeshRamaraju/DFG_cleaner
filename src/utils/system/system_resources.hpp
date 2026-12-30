#pragma once
#ifndef SYSTEM_MONITOR_HPP
#define SYSTEM_MONITOR_HPP

#include <string>

// Reads Linux RAM, CPU, and filesystem usage percentages from /proc and
// statvfs().
class LinuxSystemMonitor {
private:
    // Cumulative CPU jiffies from the aggregate "cpu " line of /proc/stat.
    struct CpuTimes {
        unsigned long long user;
        unsigned long long nice;
        unsigned long long system;
        unsigned long long idle;
        unsigned long long iowait;
        unsigned long long irq;
        unsigned long long softirq;
        unsigned long long steal;

        // Returns cumulative idle jiffies (idle + iowait).
        unsigned long long idleAll() const;
        // Returns cumulative non-idle jiffies (user, nice, system, irq,
        // softirq, steal).
        unsigned long long nonIdle() const;
        // Returns idleAll() + nonIdle().
        unsigned long long total() const;
    };

    // Reads aggregate CPU counters from /proc/stat; returns zeros if missing
    // or malformed.
    CpuTimes readCpuTimes();

public:
    // Returns RAM usage percentage (0.0 to 100.0) from /proc/meminfo
    // (MemTotal and MemAvailable), or 0.0 if MemTotal is missing or zero.
    double getRamUsagePercent();

    // Sleeps intervalMs milliseconds between two /proc/stat samples and
    // returns CPU usage percentage (0.0 to 100.0), or 0.0 if counters do not
    // advance.
    double getCpuUsagePercent(int intervalMs = 100);

    // Returns disk usage percentage (0.0 to 100.0) for path via statvfs(),
    // using f_bavail for non-privileged free space. Returns 0.0 on error or
    // if total blocks is zero.
    double getDiskUsagePercent(const std::string& path = "/");
};

#endif
