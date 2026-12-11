// Tests of mxl_handover.hpp: the same cases as the Rust crate's.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include "doctest.h"

#include <mxl_handover.hpp>

#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>

using namespace mxl_handover;

namespace
{

// A function whose state is a number; its engine at a settable grain.
struct Fake final : Function
{
    std::mutex mutex;
    std::uint64_t value = 0;
    std::uint64_t index = 1000;
    bool moving = false;
    bool registered = false;

    [[nodiscard]] std::string version() const override { return "1.0.0"; }
    [[nodiscard]] std::uint64_t grain_index() const override { return index; }
    [[nodiscard]] std::pair<std::uint32_t, std::uint32_t> grain_rate() const override { return {50, 1}; }
    [[nodiscard]] bool busy() const override { return moving; }

    std::optional<std::string> snapshot(std::function<void()> const& freeze, Busy& busy) override
    {
        std::lock_guard<std::mutex> lock{mutex};
        if (moving)
        {
            busy.what = "a fade runs";
            return std::nullopt;
        }
        freeze();
        return "{\"value\":" + std::to_string(value) + "}";
    }

    Loaded load(std::string const& snapshot) override
    {
        auto pos = snapshot.find("\"value\":");
        if (pos == std::string::npos)
        {
            return Loaded{{}, "no value"};
        }
        value = std::stoull(snapshot.substr(pos + 8));
        return Loaded{{"a warning"}, std::nullopt};
    }

    void register_nmos() override { registered = true; }
};

// One side: its handover, its function and a stand-in for its HTTP server
// (the guard, the handover's requests, then the function's own routes).
struct Side
{
    Handover h;
    Fake f;

    explicit Side(Start s, std::uint64_t value) : h{s} { f.value = value; }

    Response call(std::string_view method, std::string_view path, std::string_view body = "{}")
    {
        if (auto r = guard(h, method, path); r.handled)
        {
            return r;
        }
        if (auto r = handle(h, f, method, path, body); r.handled)
        {
            return r;
        }
        return Response{true, 200, "{\"ok\":true}", false};
    }
};

bool has(std::string const& body, std::string const& part)
{
    return body.find(part) != std::string::npos;
}

std::string snapshot_of(std::string const& freezeBody)
{
    // {"snapshot":<json>,"index":n}
    auto a = freezeBody.find(':') + 1;
    auto b = freezeBody.rfind(",\"index\"");
    return freezeBody.substr(a, b - a);
}

} // namespace

TEST_CASE("a standby writes nothing until activated")
{
    Side s{Start::standby, 0};
    auto& h = s.h;
    CHECK(!h.writes(0));
    CHECK(!h.writes(1000000));
    CHECK(std::string{h.phase()} == "standby");
    CHECK(h.refuses_control() != nullptr);
    CHECK(!h.owns_state());
    CHECK(!h.is_registered());
    CHECK(!h.warms());
    CHECK(s.call("POST", "/api/v1/handover/load", "{\"value\":3}").status == 200);
    CHECK(h.warms());
    s.f.index = 50;
    CHECK(s.call("POST", "/api/v1/handover/activate", "{\"at\":100}").status == 200);
    CHECK(h.warms());
    CHECK(!h.writes(99));
    CHECK(h.writes(100));
    CHECK(std::string{h.phase()} == "activating");
    h.wrote(100);
    CHECK(std::string{h.phase()} == "active");
    CHECK(h.owns_state());
    CHECK(h.refuses_control() == nullptr);
}

TEST_CASE("the two sides write every grain once")
{
    Side old{Start::active, 7}, neu{Start::standby, 0};
    old.call("POST", "/api/v1/handover/freeze");
    neu.call("POST", "/api/v1/handover/load", "{\"value\":7}");
    CHECK(old.call("POST", "/api/v1/handover/release", "{\"at\":1050}").status == 200);
    CHECK(neu.call("POST", "/api/v1/handover/activate", "{\"at\": 1050}").status == 200);
    for (std::uint64_t n = 0; n < 2000; ++n)
    {
        CHECK((old.h.writes(n) != neu.h.writes(n)));
    }
    old.h.wrote(1048);
    CHECK(std::string{old.h.phase()} == "releasing");
    old.h.wrote(1049);
    CHECK(std::string{old.h.phase()} == "released");
    CHECK(!old.h.warms());
}

TEST_CASE("standby only when asked and someone writes")
{
    CHECK(Handover::decide(false, true, "f") == Start::active);
    CHECK(Handover::decide(true, false, "f") == Start::active);
    CHECK(Handover::decide(true, false, "f") == Start::active);
    CHECK(Handover::decide(true, true, "f") == Start::standby);
}

TEST_CASE("presence sees the other process")
{
    auto dir = std::filesystem::temp_directory_path() / ("mxl-handover-presence-" + std::to_string(::getpid()));
    std::filesystem::remove_all(dir);
    auto a = std::make_unique<Presence>();
    CHECK(!a->claim(dir.string()));  // alone (and the directory made)
    CHECK(a->held());
    auto b = std::make_unique<Presence>();
    CHECK(b->claim(dir.string()));  // another open file: as another process
    a.reset();
    Presence c;
    CHECK(c.claim(dir.string()));  // b still there
    b.reset();
    {
        Presence d;
        CHECK(d.claim(dir.string()));  // c still there
    }
    std::filesystem::remove_all(dir);
}

TEST_CASE("start: standby only when another process of the instance runs")
{
    auto dir = std::filesystem::temp_directory_path() / ("mxl-handover-start-" + std::to_string(::getpid()));
    std::filesystem::remove_all(dir);
    ::setenv(env, "standby", 1);
    {
        Presence alone;
        CHECK(Handover::start((dir / "config").string(), (dir / "domain").string(), alone) == Start::active);
        Presence second;
        CHECK(Handover::start((dir / "config").string(), (dir / "domain").string(), second) == Start::standby);
    }
    ::unsetenv(env);
    Presence p;
    CHECK(Handover::start((dir / "config").string(), (dir / "domain").string(), p) == Start::active);  // not asked
    std::filesystem::remove_all(dir);
}

TEST_CASE("any_writer finds a written flow")
{
    auto dir = std::filesystem::temp_directory_path() / ("mxl-handover-any-" + std::to_string(::getpid()));
    std::filesystem::remove_all(dir);
    CHECK(!any_writer(dir.string()));
    std::string const flow = "5f0a2c4e-0000-4000-8000-000000000002";
    std::filesystem::create_directories(dir / (flow + ".mxl-flow"));
    std::filesystem::create_directories(dir / "other");
    auto data = dir / (flow + ".mxl-flow") / "data";
    std::ofstream{data} << "x";
    CHECK(!any_writer(dir.string()));
    int fd = ::open(data.c_str(), O_RDWR);
    REQUIRE(fd >= 0);
    REQUIRE(::flock(fd, LOCK_SH | LOCK_NB) == 0);
    CHECK(any_writer(dir.string()));
    ::close(fd);
    std::filesystem::remove_all(dir);
}

TEST_CASE("other_writer sees the shared lock")
{
    auto dir = std::filesystem::temp_directory_path() / ("mxl-handover-" + std::to_string(::getpid()));
    std::filesystem::remove_all(dir);
    std::string const flow = "5f0a2c4e-0000-4000-8000-000000000001";
    CHECK(!other_writer(dir.string(), flow));
    std::filesystem::create_directories(dir / (flow + ".mxl-flow"));
    auto data = dir / (flow + ".mxl-flow") / "data";
    std::ofstream{data} << "x";
    CHECK(!other_writer(dir.string(), flow));
    int fd = ::open(data.c_str(), O_RDWR);
    REQUIRE(fd >= 0);
    REQUIRE(::flock(fd, LOCK_SH | LOCK_NB) == 0);
    CHECK(other_writer(dir.string(), flow));
    ::close(fd);
    CHECK(!other_writer(dir.string(), flow));
    std::filesystem::remove_all(dir);
}

TEST_CASE("a whole handover over the requests")
{
    Side old{Start::active, 7}, neu{Start::standby, 0};
    auto cut = [](Side& s) { return s.call("POST", "/api/v1/cut").status; };
    CHECK(cut(neu) == 503);
    CHECK(neu.call("POST", "/api/v1/cut").retry_after);
    CHECK(neu.call("GET", "/api/v1/state").status == 200);
    CHECK(cut(old) == 200);

    old.f.moving = true;
    auto r = old.call("POST", "/api/v1/handover/freeze");
    CHECK(r.status == 409);
    CHECK(has(r.body, "\"code\":\"busy\""));
    CHECK(has(r.body, "a fade runs; ask again when it ended"));
    CHECK(cut(old) == 200);
    old.f.moving = false;

    r = old.call("POST", "/api/v1/handover/freeze", "{\"timeout_ms\":30000}");
    REQUIRE(r.status == 200);
    CHECK(has(r.body, "\"index\":1000"));
    CHECK(cut(old) == 503);
    CHECK(neu.call("POST", "/api/v1/handover/activate", "{\"at\":1100}").status == 409);
    auto loaded = neu.call("POST", "/api/v1/handover/load", snapshot_of(r.body));
    CHECK(loaded.status == 200);
    CHECK(loaded.body == "{\"warnings\":[\"a warning\"]}");
    CHECK(neu.f.value == 7);
    auto st = neu.call("GET", "/api/v1/handover").body;
    CHECK(has(st, "\"loaded\":true"));
    CHECK(has(st, "\"ready\":false"));
    neu.h.set_ready(true);
    CHECK(has(neu.call("GET", "/api/v1/handover").body, "\"ready\":true"));

    CHECK(has(old.call("POST", "/api/v1/handover/release", "{\"at\":1001}").body, "too_late"));
    CHECK(old.call("POST", "/api/v1/handover/release", "{\"at\":1050}").status == 200);
    st = neu.call("POST", "/api/v1/handover/activate", "{\"at\":1050}").body;
    CHECK(has(st, "\"write_from\":1050"));
    CHECK(has(st, "\"write_until\":null"));
    CHECK(has(st, "\"grain_rate\":{\"numerator\":50,\"denominator\":1}"));
    CHECK(cut(neu) == 200);
    CHECK(!old.h.owns_state());
    CHECK(neu.h.owns_state());

    CHECK(!neu.f.registered);
    CHECK(neu.call("POST", "/api/v1/handover/register").status == 200);
    CHECK(neu.f.registered);
    CHECK(neu.h.is_registered());
}

TEST_CASE("abort puts the old side back")
{
    Side old{Start::active, 1};
    old.call("POST", "/api/v1/handover/freeze");
    old.call("POST", "/api/v1/handover/release", "{\"at\":1050}");
    CHECK(!old.h.writes(1060));
    auto r = old.call("POST", "/api/v1/handover/abort");
    CHECK(r.status == 200);
    CHECK(has(r.body, "\"phase\":\"active\""));
    CHECK(old.h.writes(1060));
    CHECK(old.call("POST", "/api/v1/cut").status == 200);

    Side neu{Start::standby, 0};
    neu.call("POST", "/api/v1/handover/load", "{\"value\":1}");
    neu.call("POST", "/api/v1/handover/activate", "{\"at\":1050}");
    r = neu.call("POST", "/api/v1/handover/abort");
    CHECK(has(r.body, "\"phase\":\"standby\""));
    CHECK(has(r.body, "\"loaded\":false"));
    CHECK(!neu.h.writes(1060));
}

TEST_CASE("requests that aren't the handover's go on")
{
    Side s{Start::active, 0};
    CHECK(!handle(s.h, s.f, "GET", "/api/v1/state", "").handled);
    CHECK(handle(s.h, s.f, "PUT", "/api/v1/handover/freeze", "").status == 405);
    CHECK(handle(s.h, s.f, "POST", "/api/v1/handover/nope", "").status == 404);
    CHECK(s.call("POST", "/api/v1/handover/release", "{}").status == 409);  // not frozen
    s.call("POST", "/api/v1/handover/freeze");
    CHECK(s.call("POST", "/api/v1/handover/release", "{}").status == 400);  // no at
    CHECK(json_string("a\"b\\c\n") == "\"a\\\"b\\\\c\\n\"");
}
