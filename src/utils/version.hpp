#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace dfg::version {

// Independent component versions (SemVer).
// Bump each component separately when its behavior or interface changes.
constexpr int CLIENT_MAJOR = 0;
constexpr int CLIENT_MINOR = 1;
constexpr int CLIENT_PATCH = 0;
constexpr std::string_view CLIENT_VERSION = "0.1.0";

constexpr int HEAD_SERVER_MAJOR = 0;
constexpr int HEAD_SERVER_MINOR = 1;
constexpr int HEAD_SERVER_PATCH = 0;
constexpr std::string_view HEAD_SERVER_VERSION = "0.1.0";

constexpr int CHUNK_SERVER_MAJOR = 0;
constexpr int CHUNK_SERVER_MINOR = 1;
constexpr int CHUNK_SERVER_PATCH = 0;
constexpr std::string_view CHUNK_SERVER_VERSION = "0.1.0";

// Formats a component label as "<component> <version> (protocol v<n>)".
inline std::string format_component_version(std::string_view component,
                                            std::string_view version,
                                            uint8_t protocol_version) {
    std::string out;
    out.reserve(component.size() + version.size() + 32);
    out.append(component);
    out.push_back(' ');
    out.append(version);
    out.append(" (protocol v");
    out.append(std::to_string(protocol_version));
    out.push_back(')');
    return out;
}

} // namespace dfg::version
