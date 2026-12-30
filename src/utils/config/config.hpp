#pragma once

#include "utils/config/json.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace dfg::config {

// Uses argv[1] when supplied (rejecting extra positional args); otherwise
// returns default_path.
[[nodiscard]] std::string resolve_config_path(int argc, char** argv,
                                              std::string_view default_path);

// Reads and parses a JSON file, requiring the root value to be an object.
[[nodiscard]] JsonValue load_json_config(const std::string& path);

[[nodiscard]] std::string cfg_string(const JsonValue& obj, std::string_view key,
                                     const std::string& fallback);
[[nodiscard]] std::string cfg_required_string(const JsonValue& obj,
                                              std::string_view key);
[[nodiscard]] uint64_t cfg_u64(const JsonValue& obj, std::string_view key,
                               uint64_t fallback);
[[nodiscard]] uint32_t cfg_u32(const JsonValue& obj, std::string_view key,
                               uint32_t fallback);
[[nodiscard]] int cfg_int(const JsonValue& obj, std::string_view key,
                          int fallback);
[[nodiscard]] int cfg_required_int(const JsonValue& obj, std::string_view key);
[[nodiscard]] uint16_t cfg_port(const JsonValue& obj, std::string_view key,
                                bool allow_zero = false);
[[nodiscard]] bool cfg_bool(const JsonValue& obj, std::string_view key,
                            bool fallback);
[[nodiscard]] const JsonValue* cfg_array(const JsonValue& obj,
                                         std::string_view key);
[[nodiscard]] const JsonValue* cfg_object(const JsonValue& obj,
                                          std::string_view key);

} // namespace dfg::config
