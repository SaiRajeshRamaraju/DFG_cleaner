#pragma once

#include "utils/config/json.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace dfg::config {

// Uses argv[1] when supplied or returns default_path; throws
// std::invalid_argument if argc > 2.
[[nodiscard]] std::string resolve_config_path(int argc, char** argv,
                                              std::string_view default_path);

// Reads and parses a JSON file, requiring the root value to be an object.
// Throws std::runtime_error on open/parse failure, or std::invalid_argument
// if the root is not an object.
[[nodiscard]] JsonValue load_json_config(const std::string& path);

// Returns the string value at key, or fallback if missing or null.
// Throws std::invalid_argument if present and not a string.
[[nodiscard]] std::string cfg_string(const JsonValue& obj, std::string_view key,
                                     const std::string& fallback);
// Returns the non-empty string value at key.
// Throws std::invalid_argument if missing, null, empty, or not a string.
[[nodiscard]] std::string cfg_required_string(const JsonValue& obj,
                                              std::string_view key);
// Returns the non-negative integer value at key, or fallback if missing or
// null. Throws std::invalid_argument if not a non-negative integer.
[[nodiscard]] uint64_t cfg_u64(const JsonValue& obj, std::string_view key,
                               uint64_t fallback);
// Returns the uint32_t value at key, or fallback if missing or null.
// Throws std::invalid_argument if not a non-negative integer or out of range.
[[nodiscard]] uint32_t cfg_u32(const JsonValue& obj, std::string_view key,
                               uint32_t fallback);
// Returns the int value at key, or fallback if missing or null.
// Throws std::invalid_argument if not an integer fitting in int.
[[nodiscard]] int cfg_int(const JsonValue& obj, std::string_view key,
                          int fallback);
// Returns the int value at key.
// Throws std::invalid_argument if missing, null, or not fitting in int.
[[nodiscard]] int cfg_required_int(const JsonValue& obj, std::string_view key);
// Returns the required port at key (1..65535, or 0..65535 when allow_zero is
// true). Throws std::invalid_argument if missing or out of range.
[[nodiscard]] uint16_t cfg_port(const JsonValue& obj, std::string_view key,
                                bool allow_zero = false);
// Returns the boolean value at key, or fallback if missing or null.
// Throws std::invalid_argument if present and not a boolean.
[[nodiscard]] bool cfg_bool(const JsonValue& obj, std::string_view key,
                            bool fallback);
// Returns a borrowed pointer to the array in obj at key, or nullptr if
// missing or null. Throws std::invalid_argument if not an array.
[[nodiscard]] const JsonValue* cfg_array(const JsonValue& obj,
                                         std::string_view key);
// Returns a borrowed pointer to the object in obj at key, or nullptr if
// missing or null. Throws std::invalid_argument if not an object.
[[nodiscard]] const JsonValue* cfg_object(const JsonValue& obj,
                                          std::string_view key);

} // namespace dfg::config
