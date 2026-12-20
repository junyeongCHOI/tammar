#define NAPI_VERSION 8
#include <node_api.h>
#include <zstd.h>
#include <zlib.h>
#include <array>
#include <charconv>
#include <cmath>
#include <cstring>
#include <memory>
#include <new>
#include <type_traits>
#ifdef __APPLE__
#include <CommonCrypto/CommonDigest.h>
#elif defined(TAMMAR_OPENSSL_SHA256)
#define OPENSSL_SUPPRESS_DEPRECATED
#include <openssl/sha.h>
#endif

namespace {
constexpr size_t limit = 1024 * 1024;
constexpr size_t header = 14;
constexpr size_t envelope = header + 4;
constexpr unsigned char prefix[] = {0x89, 'P', 'G', 'Q', 13, 10, 26, 10, 1, 1};

void write32(unsigned char* dst, uint32_t value) {
  for (int i = 3; i >= 0; --i, value >>= 8) dst[i] = static_cast<unsigned char>(value);
}

uint32_t read32(const unsigned char* p) {
  return (uint32_t(p[0]) << 24) | (p[1] << 16) | (p[2] << 8) | p[3];
}

// Each Node environment owns one context per synchronous operation.
struct Encoder {
  ZSTD_CCtx* ctx = ZSTD_createCCtx();
  uint32_t level = 0;
  bool fast = false;
  unsigned char scratch[ZSTD_COMPRESSBOUND(limit) + envelope];
  ~Encoder() { ZSTD_freeCCtx(ctx); }
};
struct Decoder {
  ZSTD_DCtx* ctx = ZSTD_createDCtx();
  ~Decoder() { ZSTD_freeDCtx(ctx); }
};

napi_value fail(napi_env env, const char* message) {
  napi_throw_error(env, nullptr, message);
  return nullptr;
}

bool buffer(napi_env env, napi_value arg, void** data, size_t* length) {
  bool isBuffer = false;
  return napi_is_buffer(env, arg, &isBuffer) == napi_ok && isBuffer &&
      napi_get_buffer_info(env, arg, data, length) == napi_ok && *data;
}

bool integer(napi_env env, napi_value arg, uint32_t& out) {
  double value;
  if (napi_get_value_double(env, arg, &value) != napi_ok || !(value >= 0 && value <= UINT32_MAX)) return false;
  out = static_cast<uint32_t>(value);
  return out == value;
}

// A third argument selects the queue envelope. Encoders also accept a speed preference.
template <class State>
napi_value run(napi_env env, napi_callback_info info) {
  napi_value args[4], result;
  size_t argc = 4, length;
  uint32_t value;
  void *opaque, *input;
  if (napi_get_cb_info(env, info, &argc, args, nullptr, &opaque) != napi_ok || argc < 2 ||
      argc > (std::is_same_v<State, Encoder> ? 4 : 3) ||
      !buffer(env, args[0], &input, &length) || length > limit ||
      !integer(env, args[1], value))
    return fail(env, "Invalid Zstandard arguments");
  auto& state = *static_cast<State*>(opaque);
  const auto* src = static_cast<unsigned char*>(input);
  const bool framed = argc >= 3;
  if constexpr (std::is_same_v<State, Encoder>) {
    uint32_t savings = 0;
    bool fast = false;
    if (value < 1 || value > 9 || (framed && !integer(env, args[2], savings)) ||
        (argc == 4 && (napi_get_value_bool(env, args[3], &fast) != napi_ok || (fast && value != 1))))
      return fail(env, "Invalid Zstandard settings");
    // ZSTD_compress2 retains the context's settings across calls.
    if (state.level != value || state.fast != fast) {
      if ((!state.level && ZSTD_isError(ZSTD_CCtx_setParameter(state.ctx, ZSTD_c_checksumFlag, 1))) ||
          (state.fast != fast && ZSTD_isError(ZSTD_CCtx_setParameter(state.ctx, ZSTD_c_targetLength, fast ? 4 : 0))) ||
          ZSTD_isError(ZSTD_CCtx_setParameter(state.ctx, ZSTD_c_compressionLevel, value)))
        return fail(env, "Invalid Zstandard settings");
      state.level = value;
      state.fast = fast;
    }
    auto* wire = state.scratch;
    size_t n = ZSTD_compress2(state.ctx, wire + (framed ? header : 0), ZSTD_COMPRESSBOUND(limit), src, length);
    if (ZSTD_isError(n)) return fail(env, "Zstandard compression failed");
    if (n >= length || (framed && uint64_t(n) + envelope + savings > length)) {
      if (napi_get_null(env, &result) != napi_ok) return nullptr;
      return result;
    }
    if (framed) {
      std::memcpy(wire, prefix, sizeof(prefix));
      write32(wire + sizeof(prefix), length);
      write32(wire + header + n, crc32(0, wire, header + n));
      n += envelope;
    }
    if (napi_create_buffer_copy(env, n, wire, nullptr, &result) != napi_ok)
      return fail(env, "Cannot allocate compressed frame");
  } else {
    if (framed) {
      bool wrapped;
      if (napi_get_value_bool(env, args[2], &wrapped) != napi_ok || !wrapped ||
          length < envelope + 13 || length > value ||
          std::memcmp(src, prefix, sizeof(prefix)) || read32(src + sizeof(prefix)) != value)
        return fail(env, "Invalid compressed payload");
      if (read32(src + length - 4) != crc32(0, src, length - 4))
        return fail(env, "Invalid payload checksum");
      length -= envelope;
      src += header;
      // Single-segment content, no dictionary, checksum, no concatenated frames.
      if ((src[4] & 63) != 36 || src[4] >= 192)
        return fail(env, "Invalid compressed payload");
    }
    if (value > limit || !value || ZSTD_getFrameContentSize(src, length) != value ||
        ZSTD_findFrameCompressedSize(src, length) != length)
      return fail(env, "Invalid Zstandard frame size");
    void* dst;
    if (napi_create_buffer(env, value, &dst, &result) != napi_ok)
      return fail(env, "Cannot allocate decoded frame");
    if (ZSTD_decompressDCtx(state.ctx, dst, value, src, length) != value)
      return fail(env, "Invalid Zstandard frame");
  }
  return result;
}

constexpr char hex[] = "0123456789abcdef";
constexpr auto nibble = []() {
  std::array<unsigned char, 256> map{};
  for (auto& v : map) v = 0xff;
  for (int i = 0; i < 16; ++i) map[static_cast<int>(hex[i])] = i;
  for (int i = 0; i < 6; ++i) map['A' + i] = (i + 10) | 16;
  return map;
}();

constexpr auto pairs = []() {
  std::array<std::array<char, 2>, 256> data{};
  for (int i = 0; i < 256; ++i) data[i] = {hex[i >> 4], hex[i & 15]};
  return data;
}();

constexpr unsigned positions[] = {0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34};

// Low nibbles encode bytes, bit 4 marks uppercase, and higher bits reject invalid input.
inline unsigned parseId(const char16_t* uuid, unsigned char* dst) {
  if (uuid[8] != '-' || uuid[13] != '-' || uuid[18] != '-' || uuid[23] != '-') return 32;
  unsigned flags = 0, chars = 0;
  for (auto p : positions) {
    chars |= uuid[p] | uuid[p + 1];
    const unsigned high = nibble[static_cast<unsigned char>(uuid[p])];
    const unsigned low = nibble[static_cast<unsigned char>(uuid[p + 1])];
    flags |= high | low;
    if (dst) *dst++ = static_cast<unsigned char>((high << 4) | (low & 15));
  }
  return chars > 127 ? 32 : flags;
}

inline unsigned readId(napi_env env, napi_value value, unsigned char* dst) {
  char16_t uuid[38];  // Include one extra code unit to reject truncated input.
  size_t length;
  if (napi_get_value_string_utf16(env, value, uuid, 38, &length) != napi_ok || length != 36) return 32;
  return parseId(uuid, dst);
}

napi_value receiptFlags(napi_env env, napi_callback_info info) {
  napi_value value, result;
  size_t argc = 1, length;
  // Match MAX_FANOUT and leave one extra code unit to detect truncation.
  std::array<char16_t, 16 * 36 + 2> text;
  unsigned flags = 32;
  if (napi_get_cb_info(env, info, &argc, &value, nullptr, nullptr) == napi_ok && argc == 1 &&
      napi_get_value_string_utf16(env, value, text.data(), text.size(), &length) == napi_ok &&
      length >= 72 && length % 36 == 0) {
    flags = 0;
    for (size_t i = 0; i < length; i += 36) flags |= parseId(text.data() + i, nullptr);
  }
  if (napi_create_uint32(env, flags, &result) != napi_ok) return nullptr;
  return result;
}

napi_value routeId(napi_env env, napi_callback_info info) {
  napi_value args[2], result;
  size_t argc = 2;
  uint32_t width;
  if (napi_get_cb_info(env, info, &argc, args, nullptr, nullptr) != napi_ok || argc != 2 ||
      !integer(env, args[1], width) || !width || width > 256)
    return fail(env, "Invalid shard count");
  unsigned char id[16];
  const unsigned flags = readId(env, args[0], id);
  if (flags > 31) {
    napi_throw_type_error(env, nullptr, "Expected a canonical UUID");
    return nullptr;
  }
  const uint32_t route = read32(id + 12) % width;
  if (napi_create_uint32(env, route | ((flags & 16) << 4), &result) != napi_ok) return nullptr;
  return result;
}

// A single bounded argument vector avoids a Node-API property lookup per ID.
napi_value packMany(napi_env env, napi_callback_info info) {
  std::array<napi_value, 1000> values;
  size_t count = values.size();
  napi_value result;
  void* output;
  if (napi_get_cb_info(env, info, &count, values.data(), nullptr, nullptr) != napi_ok || !count || count > values.size() ||
      napi_create_buffer(env, count * 16, &output, &result) != napi_ok)
    return fail(env, "Expected 1..1000 UUIDs");
  auto* dst = static_cast<unsigned char*>(output);
  for (size_t i = 0; i < count; ++i, dst += 16) {
    if (readId(env, values[i], dst) > 31) {
      napi_throw_type_error(env, nullptr, "Expected a canonical UUID");
      return nullptr;
    }
  }
  return result;
}

// The hash selects a slot. Only a full UUID match counts as a duplicate.
bool distinctIds(const unsigned char* ids, size_t count) {
  if (count == 1) return true;
  uint16_t slots[2048];
  size_t size = 4;
  while (size < 2 * count) size *= 2;
  std::memset(slots, 0, size * sizeof(slots[0]));
  const size_t mask = size - 1;
  for (size_t i = 0; i < count; ++i) {
    const auto* id = ids + 16 * i;
    const uint32_t hash = (read32(id) ^ read32(id + 4) ^ read32(id + 8) ^ read32(id + 12)) * 0x9e3779b1u;
    size_t slot = (hash ^ (hash >> 16)) & mask;
    while (slots[slot]) {
      if (std::memcmp(id, ids + 16 * (slots[slot] - 1), 16) == 0) return false;
      slot = (slot + 1) & mask;
    }
    slots[slot] = static_cast<uint16_t>(i + 1);
  }
  return true;
}

napi_value uniqueVector(napi_env env, napi_callback_info info) {
  napi_value arg, result;
  size_t argc = 1, length;
  void* input;
  if (napi_get_cb_info(env, info, &argc, &arg, nullptr, nullptr) != napi_ok || argc != 1 ||
      !buffer(env, arg, &input, &length) || !length || length % 16 || length > 16000)
    return fail(env, "Invalid ID vector");
  const bool unique = distinctIds(static_cast<const unsigned char*>(input), length / 16);
  if (napi_get_boolean(env, unique, &result) != napi_ok) return nullptr;
  return result;
}

napi_value unpackIds(napi_env env, napi_callback_info info) {
  napi_value arg, result;
  size_t argc = 1, length;
  void* input;
  if (napi_get_cb_info(env, info, &argc, &arg, nullptr, nullptr) != napi_ok || argc != 1 ||
      !buffer(env, arg, &input, &length) || !length || length % 16 || length > 16000)
    return fail(env, "Invalid packet ID count");
  const auto* src = static_cast<unsigned char*>(input);
  char small[64 * 36];
  const size_t chars = length / 16 * 36;
  std::unique_ptr<char[]> large;
  if (chars > sizeof(small)) {
    large.reset(new(std::nothrow) char[chars]);
    if (!large) return fail(env, "Cannot allocate event IDs");
  }
  char* text = large ? large.get() : small;
  for (size_t pos = 0; pos < chars; pos += 36) {
    char* uuid = text + pos;
    uuid[8] = uuid[13] = uuid[18] = uuid[23] = '-';
    for (auto p : positions) std::memcpy(uuid + p, pairs[*src++].data(), 2);
  }
  if (napi_create_string_latin1(env, text, chars, &result) != napi_ok)
    return fail(env, "Cannot decode event IDs");
  return result;
}

#if defined(__APPLE__) || defined(TAMMAR_OPENSSL_SHA256)
constexpr size_t digestSize = 32;

struct Digest {
#ifdef __APPLE__
  CC_SHA256_CTX ctx;
  void init() { CC_SHA256_Init(&ctx); }
  void update(const unsigned char* src, uint32_t size) { CC_SHA256_Update(&ctx, src, size); }
  void finish(unsigned char* dst) { CC_SHA256_Final(dst, &ctx); }
#else
  SHA256_CTX ctx;
  void init() { SHA256_Init(&ctx); }
  void update(const unsigned char* src, uint32_t size) { SHA256_Update(&ctx, src, size); }
  void finish(unsigned char* dst) { SHA256_Final(dst, &ctx); }
#endif
};

// Single publishes need one URL-safe string. Read the body directly instead
// of joining it to the UTF-8 prefix in a separate JavaScript scratch buffer.
napi_value eventSignature(napi_env env, napi_callback_info info) {
  napi_value args[2], result;
  size_t argc = 2, length, prefixSize;
  void* input;
  // At most 192 UTF-16 code units. Leave room for one extra UTF-8 character.
  constexpr size_t maxPrefix = 192 * 3;
  char head[maxPrefix + 5];
  if (napi_get_cb_info(env, info, &argc, args, nullptr, nullptr) != napi_ok || argc != 2 ||
      napi_get_value_string_utf8(env, args[0], head, sizeof(head), &prefixSize) != napi_ok ||
      prefixSize > maxPrefix ||
      !buffer(env, args[1], &input, &length) || length > UINT32_MAX)
    return fail(env, "Invalid signature inputs");
  Digest hash;
  unsigned char digest[digestSize + 1]{};
  hash.init();
  hash.update(reinterpret_cast<const unsigned char*>(head), prefixSize);
  hash.update(static_cast<const unsigned char*>(input), length);
  hash.finish(digest);

  // Unpadded base64url for a fixed 32-byte digest (43 ASCII characters).
  constexpr char alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
  char text[44];
  for (size_t i = 0, j = 0; i < digestSize; i += 3, j += 4) {
    text[j] = alphabet[digest[i] >> 2];
    text[j + 1] = alphabet[((digest[i] & 3) << 4) | (digest[i + 1] >> 4)];
    text[j + 2] = alphabet[((digest[i + 1] & 15) << 2) | (digest[i + 2] >> 6)];
    text[j + 3] = alphabet[digest[i + 2] & 63];
  }
  if (napi_create_string_latin1(env, text, sizeof(text) - 1, &result) != napi_ok)
    return fail(env, "Cannot allocate event signature");
  return result;
}

// Read the immutable body frames in place and return one contiguous digest vector.
napi_value sha256Frames(napi_env env, napi_callback_info info) {
  std::array<napi_value, 1003> args;
  size_t argc = args.size(), prefixSize;
  uint32_t count;
  void *prefix, *output;
  napi_value result;
  if (napi_get_cb_info(env, info, &argc, args.data(), nullptr, nullptr) != napi_ok ||
      argc < 4 || argc > args.size() || !integer(env, args[0], count) ||
      !count || count > 1000 || argc > count + 3 ||
      !buffer(env, args[2], &prefix, &prefixSize) || !prefixSize)
    return fail(env, "Invalid signature inputs");

  bool common = false;
  const double* times = nullptr;
  if (napi_get_value_bool(env, args[1], &common) != napi_ok) {
    napi_typedarray_type kind;
    size_t n;
    void* data;
    if (napi_get_typedarray_info(env, args[1], &kind, &n, &data, nullptr, nullptr) != napi_ok ||
        kind != napi_float64_array || n != count || !data)
      return fail(env, "Invalid signature timestamps");
    times = static_cast<const double*>(data);
  }
  if (prefixSize > (common || times ? 192u : 193u * count))
    return fail(env, "Invalid signature prefixes");
  const auto* nextPrefix = static_cast<const unsigned char*>(prefix);
  const auto* prefixEnd = nextPrefix + prefixSize;
  Digest shared{};
  if (common || times) {
    shared.init();
    shared.update(nextPrefix, prefixSize);
  }
  if (napi_create_buffer(env, count * digestSize, &output, &result) != napi_ok)
    return fail(env, "Cannot allocate event signatures");
  auto* dst = static_cast<unsigned char*>(output);
  uint32_t written = 0;
  for (size_t i = 3; i < argc; ++i) {
    void* input;
    size_t length;
    if (!buffer(env, args[i], &input, &length) || length < 20)
      return fail(env, "Invalid array header");
    const auto* src = static_cast<const unsigned char*>(input);
    uint32_t items = read32(src + 12);
    if (read32(src) != 1 || read32(src + 4) != 0 || read32(src + 8) != 17 ||
        !items || items > count - written || read32(src + 16) != 1)
      return fail(env, "Invalid array header");
    size_t pos = 20;
    for (uint32_t j = 0; j < items; ++j, ++written, dst += digestSize) {
      if (length - pos < 4) return fail(env, "Invalid array element");
      const uint32_t bytes = read32(src + pos);
      pos += 4;
      if (bytes > INT32_MAX || bytes > length - pos) return fail(env, "Invalid array element");
      Digest hash;
      if (times) {
        hash = shared;
        const double time = times[written];
        if (std::isnan(time)) {
          const unsigned char immediate[] = "false|";
          hash.update(immediate, sizeof(immediate) - 1);
        } else {
          constexpr double safe = 9007199254740991.0;
          if (!(time >= -safe && time <= safe) || time != std::trunc(time))
            return fail(env, "Invalid signature timestamp");
          char text[19];
          char* end = std::to_chars(text, text + sizeof(text) - 1, static_cast<int64_t>(time)).ptr;
          *end++ = '|';
          hash.update(reinterpret_cast<const unsigned char*>(text), end - text);
        }
      } else if (common) hash = shared;
      else {
        const auto* end = static_cast<const unsigned char*>(std::memchr(nextPrefix, 0, prefixEnd - nextPrefix));
        if (!end) end = prefixEnd;
        if (end == nextPrefix || end - nextPrefix > 192 ||
            (end == prefixEnd) != (written + 1 == count))
          return fail(env, "Invalid signature prefixes");
        hash.init();
        hash.update(nextPrefix, end - nextPrefix);
        nextPrefix = end == prefixEnd ? end : end + 1;
      }
      hash.update(src + pos, bytes);
      hash.finish(dst);
      pos += bytes;
    }
    if (pos != length) return fail(env, "Trailing bytes in array");
  }
  if (written != count) return fail(env, "Invalid signature count");
  return result;
}
#endif

template <class State>
bool expose(napi_env env, napi_value exports, const char* name) {
  auto* state = new(std::nothrow) State;
  napi_value fn;
  auto destroy = [](napi_env, void* data, void*) { delete static_cast<State*>(data); };
  if (!state || !state->ctx ||
      napi_create_function(env, name, NAPI_AUTO_LENGTH, run<State>, state, &fn) != napi_ok ||
      napi_add_finalizer(env, fn, state, destroy, nullptr, nullptr) != napi_ok) {
    delete state;
    return false;
  }
  return napi_set_named_property(env, exports, name, fn) == napi_ok;
}
}  // namespace

NAPI_MODULE_INIT() {
  const napi_property_descriptor ids[] = {
    {"receiptFlags", nullptr, receiptFlags, nullptr, nullptr, nullptr, napi_default, nullptr},
    {"routeId", nullptr, routeId, nullptr, nullptr, nullptr, napi_default, nullptr},
    {"packMany", nullptr, packMany, nullptr, nullptr, nullptr, napi_default, nullptr},
    {"uniqueVector", nullptr, uniqueVector, nullptr, nullptr, nullptr, napi_default, nullptr},
#if defined(__APPLE__) || defined(TAMMAR_OPENSSL_SHA256)
    {"eventSignature", nullptr, eventSignature, nullptr, nullptr, nullptr, napi_default, nullptr},
    {"sha256Frames", nullptr, sha256Frames, nullptr, nullptr, nullptr, napi_default, nullptr},
#endif
    {"unpackIds", nullptr, unpackIds, nullptr, nullptr, nullptr, napi_default, nullptr}
  };
  napi_value enabled;
  if (napi_get_boolean(env, true, &enabled) != napi_ok ||
      napi_set_named_property(env, exports, "supportsFavorSpeed", enabled) != napi_ok ||
      !expose<Encoder>(env, exports, "compress") || !expose<Decoder>(env, exports, "decompress") ||
      napi_define_properties(env, exports, sizeof(ids) / sizeof(ids[0]), ids) != napi_ok)
    return fail(env, "Cannot initialize Zstandard");
  return exports;
}
