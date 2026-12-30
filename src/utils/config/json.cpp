#include "utils/config/json.hpp"

#include <cctype>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <stdexcept>

namespace dfg::config {
namespace {

constexpr int kMaxJsonDepth = 64;

class JsonParser {
public:
    explicit JsonParser(std::string_view input) noexcept : input_(input) {}

    JsonValue parse() {
        skip_ws();
        JsonValue root = parse_value(0);
        skip_ws();
        if (pos_ != input_.size()) {
            fail("unexpected trailing characters");
        }
        return root;
    }

private:
    [[noreturn]] void fail(const std::string& msg) const {
        throw std::runtime_error("JSON parse error at line " +
                                 std::to_string(line_) + ", col " +
                                 std::to_string(col_) + ": " + msg);
    }

    char peek() const noexcept {
        return (pos_ < input_.size()) ? input_[pos_] : '\0';
    }

    char advance() noexcept {
        const char c = input_[pos_++];
        if (c == '\n') {
            ++line_;
            col_ = 1;
        } else {
            ++col_;
        }
        return c;
    }

    void skip_ws() noexcept {
        while (pos_ < input_.size()) {
            const unsigned char c = static_cast<unsigned char>(input_[pos_]);
            if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                (void)advance();
            } else {
                break;
            }
        }
    }

    bool consume_literal(std::string_view lit) {
        if (input_.substr(pos_, lit.size()) != lit)
            return false;
        for (std::size_t i = 0; i < lit.size(); ++i)
            (void)advance();
        return true;
    }

    void append_utf8(std::string& out, uint32_t cp) {
        if (cp <= 0x7F) {
            out.push_back(static_cast<char>(cp));
        } else if (cp <= 0x7FF) {
            out.push_back(static_cast<char>(0xC0 | (cp >> 6)));
            out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
        } else if (cp <= 0xFFFF) {
            out.push_back(static_cast<char>(0xE0 | (cp >> 12)));
            out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
            out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
        } else {
            out.push_back(static_cast<char>(0xF0 | (cp >> 18)));
            out.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
            out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
            out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
        }
    }

    uint32_t parse_hex4() {
        if (pos_ + 4 > input_.size())
            fail("incomplete \\u escape");
        uint32_t v = 0;
        for (int i = 0; i < 4; ++i) {
            const char c = advance();
            v <<= 4;
            if (c >= '0' && c <= '9')
                v |= static_cast<uint32_t>(c - '0');
            else if (c >= 'a' && c <= 'f')
                v |= static_cast<uint32_t>(10 + (c - 'a'));
            else if (c >= 'A' && c <= 'F')
                v |= static_cast<uint32_t>(10 + (c - 'A'));
            else
                fail("invalid hex digit in \\u escape");
        }
        return v;
    }

    std::string parse_string() {
        if (peek() != '"')
            fail("expected '\"'");
        (void)advance();
        std::string out;
        while (pos_ < input_.size()) {
            const char c = advance();
            if (c == '"')
                return out;
            if (static_cast<unsigned char>(c) < 0x20)
                fail("unescaped control character in string");
            if (c != '\\') {
                out.push_back(c);
                continue;
            }
            if (pos_ >= input_.size())
                fail("unterminated escape sequence");
            const char esc = advance();
            switch (esc) {
            case '"':
                out.push_back('"');
                break;
            case '\\':
                out.push_back('\\');
                break;
            case '/':
                out.push_back('/');
                break;
            case 'b':
                out.push_back('\b');
                break;
            case 'f':
                out.push_back('\f');
                break;
            case 'n':
                out.push_back('\n');
                break;
            case 'r':
                out.push_back('\r');
                break;
            case 't':
                out.push_back('\t');
                break;
            case 'u': {
                uint32_t cp = parse_hex4();
                if (cp >= 0xDC00 && cp <= 0xDFFF) {
                    fail("unexpected lone low surrogate");
                }
                if (cp >= 0xD800 && cp <= 0xDBFF) {
                    if (peek() != '\\')
                        fail("expected low surrogate");
                    (void)advance();
                    if (peek() != 'u')
                        fail("expected \\u for low surrogate");
                    (void)advance();
                    const uint32_t low = parse_hex4();
                    if (low < 0xDC00 || low > 0xDFFF)
                        fail("invalid low surrogate");
                    cp = 0x10000 + (((cp - 0xD800) << 10) | (low - 0xDC00));
                }
                append_utf8(out, cp);
                break;
            }
            default:
                fail("invalid escape character");
            }
        }
        fail("unterminated string");
    }

    JsonValue parse_number() {
        const std::size_t start = pos_;
        bool is_neg = false;
        bool is_float = false;

        if (peek() == '-') {
            is_neg = true;
            (void)advance();
        }
        if (peek() == '0') {
            (void)advance();
        } else if (std::isdigit(static_cast<unsigned char>(peek()))) {
            while (std::isdigit(static_cast<unsigned char>(peek())))
                (void)advance();
        } else {
            fail("invalid number");
        }
        if (peek() == '.') {
            is_float = true;
            (void)advance();
            if (!std::isdigit(static_cast<unsigned char>(peek())))
                fail("invalid fraction in number");
            while (std::isdigit(static_cast<unsigned char>(peek())))
                (void)advance();
        }
        if (peek() == 'e' || peek() == 'E') {
            is_float = true;
            (void)advance();
            if (peek() == '+' || peek() == '-')
                (void)advance();
            if (!std::isdigit(static_cast<unsigned char>(peek())))
                fail("invalid exponent in number");
            while (std::isdigit(static_cast<unsigned char>(peek())))
                (void)advance();
        }

        const std::string_view token = input_.substr(start, pos_ - start);
        if (!is_float) {
            if (is_neg) {
                int64_t val = 0;
                const auto [ptr, ec] = std::from_chars(
                    token.data(), token.data() + token.size(), val);
                if (ec == std::errc{} && ptr == token.data() + token.size())
                    return JsonValue(val);
            } else {
                uint64_t val = 0;
                const auto [ptr, ec] = std::from_chars(
                    token.data(), token.data() + token.size(), val);
                if (ec == std::errc{} && ptr == token.data() + token.size())
                    return JsonValue(val);
            }
        }
        const std::string buf(token);
        char* end = nullptr;
        errno = 0;
        const double d = std::strtod(buf.c_str(), &end);
        if (end != buf.c_str() + buf.size() || errno == ERANGE ||
            !std::isfinite(d))
            fail("number out of range");
        return JsonValue(d);
    }

    JsonValue parse_array(int depth) {
        (void)advance(); // '['
        JsonValue::Array arr;
        skip_ws();
        if (peek() == ']') {
            (void)advance();
            return JsonValue(std::move(arr));
        }
        while (true) {
            skip_ws();
            arr.push_back(parse_value(depth + 1));
            skip_ws();
            if (peek() == ',') {
                (void)advance();
                continue;
            }
            if (peek() == ']') {
                (void)advance();
                return JsonValue(std::move(arr));
            }
            fail("expected ',' or ']' in array");
        }
    }

    JsonValue parse_object(int depth) {
        (void)advance(); // '{'
        JsonValue::Object obj;
        skip_ws();
        if (peek() == '}') {
            (void)advance();
            return JsonValue(std::move(obj));
        }
        while (true) {
            skip_ws();
            std::string key = parse_string();
            skip_ws();
            if (peek() != ':')
                fail("expected ':' after object key");
            (void)advance();
            skip_ws();
            obj.insert_or_assign(std::move(key), parse_value(depth + 1));
            skip_ws();
            if (peek() == ',') {
                (void)advance();
                continue;
            }
            if (peek() == '}') {
                (void)advance();
                return JsonValue(std::move(obj));
            }
            fail("expected ',' or '}' in object");
        }
    }

    JsonValue parse_value(int depth) {
        if (depth > kMaxJsonDepth)
            fail("maximum nesting depth exceeded");
        const char c = peek();
        if (c == '{')
            return parse_object(depth);
        if (c == '[')
            return parse_array(depth);
        if (c == '"')
            return JsonValue(parse_string());
        if (c == '-' || std::isdigit(static_cast<unsigned char>(c)))
            return parse_number();
        if (consume_literal("true"))
            return JsonValue(true);
        if (consume_literal("false"))
            return JsonValue(false);
        if (consume_literal("null"))
            return JsonValue();
        fail("unexpected token");
    }

    std::string_view input_;
    std::size_t pos_ = 0;
    std::size_t line_ = 1;
    std::size_t col_ = 1;
};

} // namespace

JsonValue parse_json(std::string_view input) {
    return JsonParser(input).parse();
}

} // namespace dfg::config
