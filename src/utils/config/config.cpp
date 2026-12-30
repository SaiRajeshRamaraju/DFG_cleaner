#include "utils/config/config.hpp"

#include <fstream>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace dfg::config {
namespace {

// Extracts a non-negative integer (uint64_t or int64_t >= 0) from val.
// Throws std::invalid_argument otherwise.
uint64_t extract_u64(const JsonValue& val, std::string_view key) {
    if (val.is_uint())
        return val.as_uint();
    if (val.is_int() && val.as_int() >= 0)
        return static_cast<uint64_t>(val.as_int());
    throw std::invalid_argument("config key '" + std::string(key) +
                                "' must be a non-negative integer");
}

} // namespace

std::string resolve_config_path(int argc, char** argv,
                                std::string_view default_path) {
    if (argc > 2) {
        throw std::invalid_argument(
            "expected at most one argument: [config.json]");
    }
    if (argc == 2) {
        return std::string(argv[1]);
    }
    return std::string(default_path);
}

JsonValue load_json_config(const std::string& path) {
    std::ifstream ifs(path, std::ios::binary);
    if (!ifs.is_open()) {
        throw std::runtime_error("failed to open config file: " + path);
    }
    std::ostringstream ss;
    ss << ifs.rdbuf();
    JsonValue root = parse_json(ss.str());
    if (!root.is_object()) {
        throw std::invalid_argument("config root must be a JSON object: " +
                                    path);
    }
    return root;
}

std::string cfg_string(const JsonValue& obj, std::string_view key,
                       const std::string& fallback) {
    const JsonValue* v = obj.find(key);
    if (!v || v->is_null())
        return fallback;
    if (!v->is_string())
        throw std::invalid_argument("config key '" + std::string(key) +
                                    "' must be a string");
    return v->as_string();
}

std::string cfg_required_string(const JsonValue& obj, std::string_view key) {
    const JsonValue* v = obj.find(key);
    if (!v || !v->is_string() || v->as_string().empty()) {
        throw std::invalid_argument(
            "config key '" + std::string(key) +
            "' is required and must be a non-empty string");
    }
    return v->as_string();
}

uint64_t cfg_u64(const JsonValue& obj, std::string_view key,
                 uint64_t fallback) {
    const JsonValue* v = obj.find(key);
    if (!v || v->is_null())
        return fallback;
    return extract_u64(*v, key);
}

uint32_t cfg_u32(const JsonValue& obj, std::string_view key,
                 uint32_t fallback) {
    const uint64_t val = cfg_u64(obj, key, fallback);
    if (val > std::numeric_limits<uint32_t>::max()) {
        throw std::invalid_argument("config key '" + std::string(key) +
                                    "' exceeds uint32 range");
    }
    return static_cast<uint32_t>(val);
}

int cfg_int(const JsonValue& obj, std::string_view key, int fallback) {
    const JsonValue* v = obj.find(key);
    if (!v || v->is_null())
        return fallback;
    if (v->is_uint() && v->as_uint() <= static_cast<uint64_t>(
                                            std::numeric_limits<int>::max())) {
        return static_cast<int>(v->as_uint());
    }
    if (v->is_int() && v->as_int() >= std::numeric_limits<int>::min() &&
        v->as_int() <= std::numeric_limits<int>::max()) {
        return static_cast<int>(v->as_int());
    }
    throw std::invalid_argument("config key '" + std::string(key) +
                                "' must fit in int");
}

int cfg_required_int(const JsonValue& obj, std::string_view key) {
    const JsonValue* v = obj.find(key);
    if (!v || v->is_null()) {
        throw std::invalid_argument("config key '" + std::string(key) +
                                    "' is required");
    }
    return cfg_int(obj, key, 0);
}

uint16_t cfg_port(const JsonValue& obj, std::string_view key, bool allow_zero) {
    const int port_int = cfg_required_int(obj, key);
    const int min_port = allow_zero ? 0 : 1;
    if (port_int < min_port || port_int > 65535) {
        throw std::invalid_argument("invalid port: " +
                                    std::to_string(port_int));
    }
    return static_cast<uint16_t>(port_int);
}

bool cfg_bool(const JsonValue& obj, std::string_view key, bool fallback) {
    const JsonValue* v = obj.find(key);
    if (!v || v->is_null())
        return fallback;
    if (!v->is_bool())
        throw std::invalid_argument("config key '" + std::string(key) +
                                    "' must be a boolean");
    return v->as_bool();
}

const JsonValue* cfg_array(const JsonValue& obj, std::string_view key) {
    const JsonValue* v = obj.find(key);
    if (!v || v->is_null())
        return nullptr;
    if (!v->is_array())
        throw std::invalid_argument("config key '" + std::string(key) +
                                    "' must be an array");
    return v;
}

const JsonValue* cfg_object(const JsonValue& obj, std::string_view key) {
    const JsonValue* v = obj.find(key);
    if (!v || v->is_null())
        return nullptr;
    if (!v->is_object())
        throw std::invalid_argument("config key '" + std::string(key) +
                                    "' must be an object");
    return v;
}

} // namespace dfg::config
