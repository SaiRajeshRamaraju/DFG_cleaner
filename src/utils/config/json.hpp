#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace dfg::config {

// Minimal immutable JSON value representation (RFC 8259 subset).
class JsonValue {
public:
    using Array = std::vector<JsonValue>;
    using Object = std::map<std::string, JsonValue, std::less<>>;
    using Storage = std::variant<std::nullptr_t, bool, int64_t, uint64_t,
                                 double, std::string, Array, Object>;

    // Constructs a JSON null value.
    JsonValue() noexcept : value_(nullptr) {}
    // Typed value constructors; string, Array, and Object are moved in.
    explicit JsonValue(bool v) noexcept : value_(v) {}
    explicit JsonValue(int64_t v) noexcept : value_(v) {}
    explicit JsonValue(uint64_t v) noexcept : value_(v) {}
    explicit JsonValue(double v) noexcept : value_(v) {}
    explicit JsonValue(std::string v) noexcept : value_(std::move(v)) {}
    explicit JsonValue(Array v) noexcept : value_(std::move(v)) {}
    explicit JsonValue(Object v) noexcept : value_(std::move(v)) {}

    // Type predicates matching the stored variant alternative.
    [[nodiscard]] bool is_null() const noexcept {
        return std::holds_alternative<std::nullptr_t>(value_);
    }
    [[nodiscard]] bool is_bool() const noexcept {
        return std::holds_alternative<bool>(value_);
    }
    [[nodiscard]] bool is_int() const noexcept {
        return std::holds_alternative<int64_t>(value_);
    }
    [[nodiscard]] bool is_uint() const noexcept {
        return std::holds_alternative<uint64_t>(value_);
    }
    [[nodiscard]] bool is_double() const noexcept {
        return std::holds_alternative<double>(value_);
    }
    [[nodiscard]] bool is_string() const noexcept {
        return std::holds_alternative<std::string>(value_);
    }
    [[nodiscard]] bool is_array() const noexcept {
        return std::holds_alternative<Array>(value_);
    }
    [[nodiscard]] bool is_object() const noexcept {
        return std::holds_alternative<Object>(value_);
    }

    // Typed accessors; throw std::bad_variant_access on type mismatch.
    // Reference accessors remain valid while this JsonValue is alive.
    [[nodiscard]] bool as_bool() const { return std::get<bool>(value_); }
    [[nodiscard]] int64_t as_int() const { return std::get<int64_t>(value_); }
    [[nodiscard]] uint64_t as_uint() const {
        return std::get<uint64_t>(value_);
    }
    [[nodiscard]] double as_double() const { return std::get<double>(value_); }
    [[nodiscard]] const std::string& as_string() const {
        return std::get<std::string>(value_);
    }
    [[nodiscard]] const Array& as_array() const {
        return std::get<Array>(value_);
    }
    [[nodiscard]] const Object& as_object() const {
        return std::get<Object>(value_);
    }

    // Looks up key in an object value using heterogeneous lookup.
    // Returns a borrowed pointer to the member, or nullptr if not an object
    // or if key is absent.
    [[nodiscard]] const JsonValue* find(std::string_view key) const noexcept {
        if (!is_object())
            return nullptr;
        const auto& obj = std::get<Object>(value_);
        const auto it = obj.find(key);
        return (it == obj.end()) ? nullptr : &it->second;
    }

private:
    Storage value_;
};

// Parses an RFC 8259 JSON subset document into a JsonValue.
// Throws std::runtime_error with line/column on syntax, range, or depth
// errors (nesting depth is bounded).
[[nodiscard]] JsonValue parse_json(std::string_view input);

} // namespace dfg::config
