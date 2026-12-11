// mxl_handover.hpp: updates without interruption for MXL media functions in
// C++ (C++17, no dependencies). The same behaviour and API as the Rust crate
// mxl-handover (https://github.com/livemotionch/mxl-handover); the contract
// is lm-mxl-stack docs/function-handover.md.
//
// Vendor it: copy this one file into your repository (third_party/), keep
// the version line below. SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright (c) 2026 Livemotion
//
// mxl-handover C++ 0.3.0
//
// A new version of a function starts next to the running one as a standby
// (LM_HANDOVER=standby): it opens the same output flows (MXL lets several
// writers hold a flow), reads its inputs, but writes no grain, does not
// register in NMOS, does not save its state and refuses control. The
// orchestrator freezes the running one (it answers its state), loads that
// into the standby, picks grain `at` and has the old one write the grains
// below `at`, the new one those from `at`, stops the old one and registers
// the new one. abort undoes either side.
//
// This header: the state (Handover), the start-up check (other_writer,
// Handover::at_start), the requests under /api/v1/handover (handle) and the
// control guard (guard), transport-neutral: method, path and body in,
// status and JSON out, for any HTTP server. The function implements
// Function: its snapshot as JSON text (your JSON library), taken under the
// freeze; loading it; whether something moves; registering in NMOS.
//
//   // start-up, first thing (before opening any flow); keep `presence` for the whole run:
//   mxl_handover::Presence presence;
//   mxl_handover::Handover handover{mxl_handover::Handover::start(stateDir, outputDomain, presence)};
//   if (!handover.is_standby()) nmos.startRegistration();
//
//   // the HTTP handler, first thing:
//   if (auto r = mxl_handover::guard(handover, req.method, req.path); r.handled) return reply(r);
//   if (auto r = mxl_handover::handle(handover, myFunction, req.method, req.path, req.body); r.handled) return reply(r);
//   // reply(r): status r.status, content type application/json, body r.body,
//   // plus "Retry-After: 1" when r.retry_after
//
//   // engine, per grain n:
//   if (handover.writes(n)) { draw and commit grain n; handover.wrote(n); }
//   else if (handover.warms()) { draw into a scratch buffer (warm when taking over); }
//   handover.set_ready(allOutputsOpen);
//
//   // shutdown:
//   if (handover.is_registered()) nmos.deregister();
//   if (handover.owns_state()) { saveState(); removeOutputDomain(); }

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <dirent.h>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

namespace mxl_handover
{

// The env a standby starts with (LM_HANDOVER=standby).
inline constexpr char const* env = "LM_HANDOVER";
// Where the requests are (the catalog's default handover.api).
inline constexpr std::string_view api = "/api/v1/handover";
// No grain index: never (a standby) or no end (active).
inline constexpr std::uint64_t never = UINT64_MAX;

// Where the header logs (warnings and the handover's steps); stderr by default.
inline std::function<void(bool warning, std::string const& message)>& logger()
{
    static std::function<void(bool, std::string const&)> log = [](bool warning, std::string const& m) {
        std::fprintf(stderr, "%s%s\n", warning ? "WARN " : "", m.c_str());
    };
    return log;
}

// Another process writes flow `flowId` of domain `domain`: it holds the
// shared lock libmxl's writers take on the flow's data file (readers take
// none). No flow: nobody. Call it before opening the flow yourself.
inline bool other_writer(std::string const& domain, std::string const& flowId)
{
    std::string const path = domain + "/" + flowId + ".mxl-flow/data";
    int const fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0)
    {
        return false;
    }
    bool const held = ::flock(fd, LOCK_EX | LOCK_NB) != 0;
    ::close(fd);
    return held;
}

// Another process writes any flow in `domain` (see other_writer).
inline bool any_writer(std::string const& domain)
{
    DIR* dir = ::opendir(domain.c_str());
    if (dir == nullptr)
    {
        return false;
    }
    bool found = false;
    std::string_view const suffix = ".mxl-flow";
    while (dirent* e = ::readdir(dir))
    {
        std::string_view name{e->d_name};
        if (name.size() > suffix.size() && name.substr(name.size() - suffix.size()) == suffix &&
            other_writer(domain, std::string{name.substr(0, name.size() - suffix.size())}))
        {
            found = true;
            break;
        }
    }
    ::closedir(dir);
    return found;
}

// The presence lock's file in a state directory.
inline constexpr char const* presence_file = ".mxl-handover.lock";

// This process's presence: a shared lock on presence_file in the
// instance's state directory, held as long as this object lives (keep it
// for the whole run). A standby sees the running process by it.
class Presence
{
public:
    Presence() = default;
    Presence(Presence const&) = delete;
    Presence& operator=(Presence const&) = delete;
    ~Presence()
    {
        if (fd_ >= 0)
        {
            ::close(fd_);
        }
    }

    // Takes the presence lock in `stateDir`; true when another process held
    // it already. On an error (logged) it holds nothing and answers false.
    bool claim(std::string const& stateDir)
    {
        std::error_code ec;
        std::filesystem::create_directories(stateDir, ec);
        std::string const path = stateDir + "/" + presence_file;
        int const fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0664);
        if (fd < 0)
        {
            logger()(true, "handover: no presence lock " + path);
            return false;
        }
        bool const alone = ::flock(fd, LOCK_EX | LOCK_NB) == 0;
        if (::flock(fd, LOCK_SH | LOCK_NB) != 0)
        {
            logger()(true, "handover: no presence lock " + path);
            ::close(fd);
            return false;
        }
        if (fd_ >= 0)
        {
            ::close(fd_);
        }
        fd_ = fd;
        return !alone;
    }

    [[nodiscard]] bool held() const { return fd_ >= 0; }

private:
    int fd_ = -1;
};

enum class Start
{
    active,
    standby,
};

// The handover state, shared by the engine and the HTTP handler.
class Handover
{
public:
    explicit Handover(Start start = Start::active)
    {
        if (start == Start::standby)
        {
            write_from_ = never;
            loaded_ = false;
            registered_ = false;
        }
    }

    Handover(Handover const&) = delete;
    Handover& operator=(Handover const&) = delete;

    // What a function starts as (call it first thing, before opening any
    // flow; `presence` takes this process's presence lock: keep it for the
    // whole run): a standby when LM_HANDOVER=standby and another process of
    // this instance runs: it holds the presence lock in the instance's state
    // directory `stateDir` (its volume, shared by both versions), or (a
    // version without the lock) writes any flow in `outputDomain`. Else
    // active (logged when standby was asked): after a reboot, or when the
    // old process is gone.
    static Start start(std::string const& stateDir, std::string const& outputDomain, Presence& presence)
    {
        char const* v = std::getenv(env);
        bool const asked = v != nullptr && std::string_view{v} == "standby";
        bool const present = presence.claim(stateDir);
        return decide(asked, present || any_writer(outputDomain), "in " + stateDir);
    }

    // start() by one output flow only (0.1, 0.2): misses a running process
    // that writes another flow (e.g. another format). Use start().
    [[deprecated("use Handover::start: the presence lock does not depend on flow ids")]]
    static Start at_start(std::string const& outputDomain, std::string const& flowId)
    {
        char const* v = std::getenv(env);
        return decide(v != nullptr && std::string_view{v} == "standby", other_writer(outputDomain, flowId), "writing flow " + flowId);
    }

    static Start decide(bool asked, bool other, std::string const& what)
    {
        if (!asked)
        {
            return Start::active;
        }
        if (!other)
        {
            logger()(true, std::string{env} + "=standby, but no other process of this function runs (" + what + "): starting active");
            return Start::active;
        }
        logger()(false, "standby: taking over from the process that writes these flows when told to");
        return Start::standby;
    }

    // Whether the engine writes grain n.
    [[nodiscard]] bool writes(std::uint64_t n) const
    {
        return n >= write_from_.load(std::memory_order_relaxed) && n < write_until_.load(std::memory_order_relaxed);
    }

    // The engine wrote grain n.
    void wrote(std::uint64_t n) { last_written_.store(n, std::memory_order_relaxed); }

    [[nodiscard]] std::uint64_t last_written() const { return last_written_.load(); }

    // Whether the function is ready to take over (its outputs open, ...).
    void set_ready(bool ready) { ready_.store(ready, std::memory_order_relaxed); }

    // Loaded and ready: the orchestrator may pick the grain.
    [[nodiscard]] bool is_ready() const { return is_loaded() && ready_.load(); }

    [[nodiscard]] bool is_loaded() const { return loaded_.load(); }

    // A standby with the state loaded (also once activated, until its first
    // grain): draw every frame you don't write (into nothing) to be warm
    // when taking over. Not one that handed over.
    [[nodiscard]] bool warms() const { return is_loaded() && !is_releasing(); }

    // Never activated: a standby.
    [[nodiscard]] bool is_standby() const { return write_from_.load() == never; }

    // Told to stop writing at some grain (releasing or released).
    [[nodiscard]] bool is_releasing() const { return write_until_.load() != never; }

    // Registered in NMOS: deregister at shutdown only then (a standby's ids
    // are the running function's).
    [[nodiscard]] bool is_registered() const { return registered_.load(); }

    // Keeps its state files and output flows (saves its state, removes its
    // output domain at shutdown): the one on air, neither a standby nor one
    // that handed over.
    [[nodiscard]] bool owns_state() const { return !is_standby() && !is_releasing(); }

    // Why control is refused (nullptr: it isn't): a standby, frozen, handed over.
    [[nodiscard]] char const* refuses_control()
    {
        if (is_standby())
        {
            return "standby: this function takes over from another one";
        }
        if (is_releasing())
        {
            return "handed over to another function";
        }
        if (frozen())
        {
            return "handing over to another function";
        }
        return nullptr;
    }

    // standby, activating (until its first grain), active, releasing (until
    // its last grain), released.
    [[nodiscard]] char const* phase() const
    {
        auto const from = write_from_.load();
        auto const until = write_until_.load();
        auto const last = last_written_.load();
        if (from == never)
        {
            return "standby";
        }
        if (until != never)
        {
            return last + 1 >= until ? "released" : "releasing";
        }
        return last < from ? "activating" : "active";
    }

private:
    friend struct Detail;

    bool frozen()
    {
        std::lock_guard<std::mutex> lock{mutex_};
        if (!frozen_until_)
        {
            return false;
        }
        if (std::chrono::steady_clock::now() < *frozen_until_)
        {
            return true;
        }
        logger()(true, "handover: the freeze ran out without a release; control again");
        frozen_until_.reset();
        return false;
    }

    void set_frozen(std::optional<std::chrono::milliseconds> d)
    {
        std::lock_guard<std::mutex> lock{mutex_};
        if (d)
        {
            frozen_until_ = std::chrono::steady_clock::now() + *d;
        }
        else
        {
            frozen_until_.reset();
        }
    }

    std::atomic<std::uint64_t> write_from_{0};
    std::atomic<std::uint64_t> write_until_{never};
    std::atomic<std::uint64_t> last_written_{0};
    std::atomic<bool> ready_{false};
    std::atomic<bool> loaded_{true};
    std::atomic<bool> registered_{true};
    std::mutex mutex_;
    std::optional<std::chrono::steady_clock::time_point> frozen_until_;
};

// Something moves (a transition, a fade): no snapshot now. `what` says what.
struct Busy
{
    std::string what;
};

// What load() answers: its warnings, or why it failed (`error` set).
struct Loaded
{
    std::vector<std::string> warnings;
    std::optional<std::string> error;
};

// What a function supplies to the handover.
class Function
{
public:
    virtual ~Function() = default;

    // Its version, for the status and the log.
    [[nodiscard]] virtual std::string version() const = 0;
    // The grain its engine is at.
    [[nodiscard]] virtual std::uint64_t grain_index() const = 0;
    // Its grain rate (numerator, denominator).
    [[nodiscard]] virtual std::pair<std::uint32_t, std::uint32_t> grain_rate() const = 0;
    // Something moves: a freeze waits until it ended (shown in the status).
    [[nodiscard]] virtual bool busy() const = 0;
    // The state the new version needs to write the same grains, as JSON
    // text, taken atomically with the freeze: take the lock that guards
    // control, check nothing moves (else set busy.what and return nullopt),
    // call freeze() while still holding it, then build the snapshot.
    virtual std::optional<std::string> snapshot(std::function<void()> const& freeze, Busy& busy) = 0;
    // A standby takes over a snapshot (JSON text). May take a while (reading
    // files): it runs before the grain is picked.
    virtual Loaded load(std::string const& snapshot) = 0;
    // Register in NMOS now (the old version deregistered: the same ids).
    virtual void register_nmos() = 0;
};

// An answer: `handled` false when the request isn't the handover's (or,
// for guard, is allowed): go on with your own routes.
struct Response
{
    bool handled = false;
    int status = 200;
    // JSON
    std::string body;
    // Send "Retry-After: 1" (control refused)
    bool retry_after = false;
};

// A JSON string literal of s.
inline std::string json_string(std::string_view s)
{
    std::string out = "\"";
    for (char c : s)
    {
        switch (c)
        {
        case '"': out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
        case '\t': out += "\\t"; break;
        default:
            if (static_cast<unsigned char>(c) < 0x20)
            {
                char buf[8];
                std::snprintf(buf, sizeof buf, "\\u%04x", c);
                out += buf;
            }
            else
            {
                out += c;
            }
        }
    }
    return out + "\"";
}

struct Detail
{
    static constexpr std::uint64_t min_lead = 2;
    static constexpr std::chrono::milliseconds freeze_default{60000};

    // The unsigned integer under top-level key `key` of a small JSON object
    // (the bodies of freeze, release and activate); nullopt when missing.
    static std::optional<std::uint64_t> number(std::string_view body, std::string_view key)
    {
        std::string const quoted = "\"" + std::string{key} + "\"";
        auto pos = body.find(quoted);
        if (pos == std::string_view::npos)
        {
            return std::nullopt;
        }
        pos += quoted.size();
        while (pos < body.size() && (body[pos] == ' ' || body[pos] == '\t' || body[pos] == '\n' || body[pos] == '\r' || body[pos] == ':'))
        {
            ++pos;
        }
        if (pos >= body.size() || body[pos] < '0' || body[pos] > '9')
        {
            return std::nullopt;
        }
        std::uint64_t v = 0;
        while (pos < body.size() && body[pos] >= '0' && body[pos] <= '9')
        {
            v = v * 10 + static_cast<std::uint64_t>(body[pos] - '0');
            ++pos;
        }
        return v;
    }

    static Response json(int status, std::string body) { return Response{true, status, std::move(body), false}; }

    static Response refuse(char const* code, std::string const& message)
    {
        return json(409, "{\"error\":" + json_string(message) + ",\"code\":" + json_string(code) + "}");
    }

    static Response is_not(Handover& h, char const* code) { return refuse(code, std::string{"this function is "} + h.phase()); }

    static std::string at(std::uint64_t v) { return v == never ? "null" : std::to_string(v); }

    static std::string status(Handover& h, Function& f)
    {
        auto const [n, d] = f.grain_rate();
        auto b = [](bool v) { return v ? "true" : "false"; };
        return std::string{"{"} + "\"phase\":" + json_string(h.phase()) + ",\"version\":" + json_string(f.version()) +
            ",\"index\":" + std::to_string(f.grain_index()) + ",\"grain_rate\":{\"numerator\":" + std::to_string(n) +
            ",\"denominator\":" + std::to_string(d) + "},\"write_from\":" + at(h.write_from_.load()) +
            ",\"write_until\":" + at(h.write_until_.load()) + ",\"last_written\":" + std::to_string(h.last_written()) +
            ",\"loaded\":" + b(h.is_loaded()) + ",\"ready\":" + b(h.is_ready()) + ",\"frozen\":" + b(h.frozen()) +
            ",\"busy\":" + b(f.busy()) + ",\"registered\":" + b(h.is_registered()) + "}";
    }

    static Response check_at(Function& f, std::uint64_t at)
    {
        auto const now = f.grain_index();
        if (at < now + min_lead)
        {
            return refuse("too_late", "grain " + std::to_string(at) + " is too close: the engine is at " + std::to_string(now));
        }
        return Response{};
    }

    static Response freeze(Handover& h, Function& f, std::string_view body)
    {
        if (h.is_standby() || h.is_releasing())
        {
            return is_not(h, "not_active");
        }
        auto const ms = number(body, "timeout_ms");
        auto const timeout = ms ? std::chrono::milliseconds{*ms} : freeze_default;
        Busy busy;
        auto snapshot = f.snapshot([&] { h.set_frozen(timeout); }, busy);
        if (!snapshot)
        {
            return refuse("busy", (busy.what.empty() ? std::string{"something moves"} : busy.what) + "; ask again when it ended");
        }
        auto const index = f.grain_index();
        logger()(false, "handover: frozen for " + std::to_string(timeout.count() / 1000) + " s at grain " + std::to_string(index));
        return json(200, "{\"snapshot\":" + *snapshot + ",\"index\":" + std::to_string(index) + "}");
    }

    static Response load(Handover& h, Function& f, std::string_view body)
    {
        if (!h.is_standby())
        {
            return is_not(h, "not_standby");
        }
        auto loaded = f.load(std::string{body});
        if (loaded.error)
        {
            return json(422, "{\"error\":" + json_string(*loaded.error) + ",\"code\":\"load_failed\"}");
        }
        h.set_ready(false);
        h.loaded_ = true;
        logger()(false, "handover: state loaded (" + std::to_string(loaded.warnings.size()) + " warning(s))");
        std::string list = "[";
        for (auto const& w : loaded.warnings)
        {
            logger()(true, "handover: " + w);
            list += (list.size() > 1 ? "," : "") + json_string(w);
        }
        return json(200, "{\"warnings\":" + list + "]}");
    }

    static Response release(Handover& h, Function& f, std::string_view body)
    {
        if (h.is_standby() || h.is_releasing())
        {
            return is_not(h, "not_active");
        }
        if (!h.frozen())
        {
            return refuse("not_frozen", "freeze first");
        }
        auto const at = number(body, "at");
        if (!at)
        {
            return json(400, "{\"error\":\"at: required\"}");
        }
        if (auto r = check_at(f, *at); r.handled)
        {
            return r;
        }
        h.write_until_ = *at;
        logger()(false, "handover: writing up to grain " + std::to_string(*at - 1) + " (engine at " + std::to_string(f.grain_index()) + ")");
        return json(200, status(h, f));
    }

    static Response activate(Handover& h, Function& f, std::string_view body)
    {
        if (!h.is_standby())
        {
            return is_not(h, "not_standby");
        }
        if (!h.is_loaded())
        {
            return refuse("not_loaded", "load the state first");
        }
        auto const at = number(body, "at");
        if (!at)
        {
            return json(400, "{\"error\":\"at: required\"}");
        }
        if (auto r = check_at(f, *at); r.handled)
        {
            return r;
        }
        h.write_from_ = *at;
        logger()(false, "handover: writing from grain " + std::to_string(*at) + " (engine at " + std::to_string(f.grain_index()) + ")");
        return json(200, status(h, f));
    }

    static Response register_nmos(Handover& h, Function& f)
    {
        if (h.is_standby())
        {
            return refuse("not_active", "activate first");
        }
        if (!h.registered_.exchange(true))
        {
            f.register_nmos();
            logger()(false, "handover: registering in NMOS");
        }
        return json(200, status(h, f));
    }

    static Response abort(Handover& h, Function& f)
    {
        if (h.is_releasing())
        {
            h.write_until_ = never;
            logger()(true, "handover aborted: writing again");
        }
        else if (!h.is_standby() && h.last_written() < h.write_from_.load())
        {
            h.write_from_ = never;
            logger()(true, "handover aborted: standby again");
        }
        h.set_frozen(std::nullopt);
        if (h.is_standby())
        {
            h.loaded_ = false;
        }
        return json(200, status(h, f));
    }
};

// Answers a request under /api/v1/handover (`path` without the query);
// handled false for any other path.
inline Response handle(Handover& h, Function& f, std::string_view method, std::string_view path, std::string_view body)
{
    if (path.substr(0, api.size()) != api)
    {
        return Response{};
    }
    auto const rest = path.substr(api.size());
    if (method == "GET" && (rest.empty() || rest == "/"))
    {
        return Detail::json(200, Detail::status(h, f));
    }
    if (method != "POST")
    {
        return Detail::json(405, "{\"error\":\"method not allowed\"}");
    }
    if (rest == "/freeze") return Detail::freeze(h, f, body);
    if (rest == "/load") return Detail::load(h, f, body);
    if (rest == "/release") return Detail::release(h, f, body);
    if (rest == "/activate") return Detail::activate(h, f, body);
    if (rest == "/register") return Detail::register_nmos(h, f);
    if (rest == "/abort") return Detail::abort(h, f);
    return Detail::json(404, "{\"error\":\"not found\"}");
}

// Refuses control (anything but GET, HEAD and OPTIONS outside
// /api/v1/handover) while this function is a standby, frozen or handed
// over: handled, 503, Retry-After. Else handled false: go on.
inline Response guard(Handover& h, std::string_view method, std::string_view path)
{
    bool const read = method == "GET" || method == "HEAD" || method == "OPTIONS";
    if (read || path.substr(0, api.size()) == api)
    {
        return Response{};
    }
    if (char const* why = h.refuses_control())
    {
        return Response{true, 503, "{\"error\":" + json_string(why) + "}", true};
    }
    return Response{};
}

} // namespace mxl_handover
