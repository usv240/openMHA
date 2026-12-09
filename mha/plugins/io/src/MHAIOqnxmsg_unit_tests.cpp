// This file is part of the HörTech Open Master Hearing Aid (openMHA)
// Copyright © 2026 openmha-qnx contributors
//
// openMHA is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, version 3 of the License.
//
// openMHA is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License, version 3 for more details.
//
// You should have received a copy of the GNU Affero General Public License,
// version 3 along with openMHA.  If not, see <http://www.gnu.org/licenses/>.

// Tests of MHAIOqnxmsg through its plugin interface, against a small audio
// server in a thread of the test (QNX Neutrino only: it uses name_attach,
// MsgReceive and MsgReply like hearing-guard does).

#ifdef __QNXNTO__

#include <gtest/gtest.h>
#include "mha_io_ifc.h"
#include "mha_signal.hh"

#include <sys/dispatch.h>
#include <sys/iomsg.h>
#include <sys/neutrino.h>
#include <unistd.h>
#include <errno.h>
#include <atomic>
#include <chrono>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

extern "C" {
int MHA_DYNAMIC_IOInit(int, float, IOProcessEvent_t, void*, IOStartedEvent_t,
                       void*, IOStoppedEvent_t, void*, void**);
int MHA_DYNAMIC_IOPrepare(void*, int, int);
int MHA_DYNAMIC_IOStart(void*);
int MHA_DYNAMIC_IOStop(void*);
int MHA_DYNAMIC_IORelease(void*);
int MHA_DYNAMIC_IOSetVar(void*, const char*, char*, unsigned int);
const char* MHA_DYNAMIC_IOStrError(void*, int);
void MHA_DYNAMIC_IODestroy(void*);
}

namespace {
const unsigned FRAMES = 64, CH = 2;
struct hdr { uint16_t type, channels; uint32_t frames, seq, magic; };
const uint16_t HELLO = 0x4801, BLOCK = 0x4802;
const uint32_t MAGIC = 0x31474d48u;

/* What the server does with the first message of each connection. */
enum class mode { serve, refuse_eperm, refuse_einval, stall_after_5 };

/* A minimal audio server: replies with input blocks whose samples are
 * seq + 0.001 * index, and records the output blocks it gets back. */
struct server {
    std::string name = "mhaio-test-" + std::to_string(getpid());
    mode m;
    name_attach_t* att = nullptr;
    std::thread t;
    std::atomic<bool> quit{false};
    std::atomic<int> blocks{0}, wrong{0}, hellos{0};
    explicit server(mode mm) : m(mm) {
        att = name_attach(nullptr, name.c_str(), 0);
        EXPECT_NE(nullptr, att) << strerror(errno);
        t = std::thread([this] { run(); });
    }
    ~server() {
        quit = true;
        t.join();
        name_detach(att, 0);
    }
    void reply(int rcvid, uint32_t seq) {
        hdr h{BLOCK, CH, FRAMES, seq, MAGIC};
        std::vector<float> in(FRAMES * CH);
        for (unsigned i = 0; i < in.size(); ++i)
            in[i] = (float)seq + 0.001f * (float)i;
        iov_t iov[2];
        SETIOV(&iov[0], &h, sizeof h);
        SETIOV(&iov[1], in.data(), in.size() * sizeof(float));
        MsgReplyv(rcvid, EOK, iov, 2);
    }
    void run() {
        union { uint16_t type; struct _pulse pulse; struct { hdr h; float d[FRAMES * CH]; } b; } rx;
        uint32_t seq = 0;
        while (!quit) {
            uint64_t ns = 50000000;
            TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_RECEIVE, nullptr, &ns, nullptr);
            struct _msg_info info;
            int rcvid = MsgReceive(att->chid, &rx, sizeof rx, &info);
            if (rcvid <= 0) {
                if (rcvid == 0 && rx.pulse.code == _PULSE_CODE_DISCONNECT)
                    ConnectDetach(rx.pulse.scoid);
                if (rcvid == 0 && rx.pulse.code == _PULSE_CODE_UNBLOCK)
                    MsgError(rx.pulse.value.sival_int, EINTR); // as hearing-guard does
                continue;
            }
            if (rx.type == _IO_CONNECT) { MsgReply(rcvid, EOK, nullptr, 0); continue; }
            if (rx.type >= _IO_BASE && rx.type <= _IO_MAX) { MsgError(rcvid, ENOSYS); continue; }
            if (rx.type == HELLO) {
                ++hellos;
                if (m == mode::refuse_eperm) { MsgError(rcvid, EPERM); continue; }
                if (m == mode::refuse_einval) { MsgError(rcvid, EINVAL); continue; }
                reply(rcvid, ++seq);
                continue;
            }
            // A block: it must answer the last input, processed (times 2).
            for (unsigned i = 0; i < FRAMES * CH; ++i)
                if (rx.b.h.seq != seq || rx.b.d[i] != 2.0f * ((float)seq + 0.001f * (float)i)) {
                    ++wrong;
                    break;
                }
            ++blocks;
            reply(rcvid, ++seq);
            if (m == mode::stall_after_5 && blocks == 5) {
                // Stop receiving for 1.5 s, as a server stuck elsewhere would: the
                // client's next send must time out, and it must reconnect.
                m = mode::serve;
                std::this_thread::sleep_for(std::chrono::milliseconds(1500));
            }
        }
    }
};

struct client {
    void* h = nullptr;
    std::atomic<int> started{0}, stopped{0}, last_io_err{0};
    static int proc(void*, mha_wave_t* s, mha_wave_t** out) {
        static MHASignal::waveform_t w(FRAMES, CH);
        for (unsigned i = 0; i < FRAMES * CH; ++i)
            w.buf[i] = 2.0f * s->buf[i];
        *out = &w;
        return 0;
    }
    static void on_start(void* c) { ++((client*)c)->started; }
    static void on_stop(void* c, int, int io_err) {
        ++((client*)c)->stopped;
        ((client*)c)->last_io_err = io_err;
    }
    explicit client(const std::string& name) {
        EXPECT_EQ(0, MHA_DYNAMIC_IOInit(FRAMES, 48000, proc, this, on_start, this, on_stop, this, &h));
        char r[256];
        EXPECT_EQ(0, MHA_DYNAMIC_IOSetVar(h, ("name=" + name).c_str(), r, sizeof r));
        EXPECT_EQ(0, MHA_DYNAMIC_IOPrepare(h, CH, CH));
    }
    ~client() { MHA_DYNAMIC_IORelease(h); MHA_DYNAMIC_IODestroy(h); }
    std::string get(const char* var) {
        char r[256] = "";
        MHA_DYNAMIC_IOSetVar(h, (std::string(var) + "?val").c_str(), r, sizeof r);
        return r;
    }
};

template <class F> bool wait_for(F cond, int ms) {
    for (int i = 0; i < ms / 10; ++i) {
        if (cond()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return cond();
}
}

TEST(MHAIOqnxmsg, exchanges_blocks_with_the_server_in_order)
{
    server s(mode::serve);
    client c(s.name);
    ASSERT_EQ(0, MHA_DYNAMIC_IOStart(c.h));
    EXPECT_TRUE(wait_for([&] { return s.blocks >= 50; }, 5000));
    EXPECT_EQ(0, MHA_DYNAMIC_IOStop(c.h));
    EXPECT_EQ(0, s.wrong.load()) << "an output block did not answer its input";
    EXPECT_EQ(1, s.hellos.load());
    EXPECT_EQ(1, c.started.load());
    EXPECT_EQ(1, c.stopped.load()) << "stop_event must be called exactly once";
    EXPECT_EQ(0, c.last_io_err.load());
    EXPECT_EQ("1", c.get("connects"));
}

TEST(MHAIOqnxmsg, wrong_user_stops_with_an_error_instead_of_retrying)
{
    server s(mode::refuse_eperm);
    client c(s.name);
    ASSERT_EQ(0, MHA_DYNAMIC_IOStart(c.h));
    EXPECT_TRUE(wait_for([&] { return c.stopped >= 1; }, 3000));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(1, s.hellos.load()) << "a refusal for the wrong user must not be retried";
    EXPECT_EQ(1, c.stopped.load());
    EXPECT_NE(0, c.last_io_err.load());
    EXPECT_NE(std::string::npos, std::string(MHA_DYNAMIC_IOStrError(c.h, c.last_io_err)).find("EPERM"));
    MHA_DYNAMIC_IOStop(c.h);
    EXPECT_EQ(1, c.stopped.load());
}

TEST(MHAIOqnxmsg, wrong_block_size_stops_with_an_error)
{
    server s(mode::refuse_einval);
    client c(s.name);
    ASSERT_EQ(0, MHA_DYNAMIC_IOStart(c.h));
    EXPECT_TRUE(wait_for([&] { return c.stopped >= 1; }, 3000));
    EXPECT_EQ(1, s.hellos.load());
    EXPECT_NE(std::string::npos, std::string(MHA_DYNAMIC_IOStrError(c.h, c.last_io_err)).find("EINVAL"));
    MHA_DYNAMIC_IOStop(c.h);
}

TEST(MHAIOqnxmsg, a_server_that_stops_replying_is_left_and_reconnected)
{
    server s(mode::stall_after_5);
    client c(s.name);
    ASSERT_EQ(0, MHA_DYNAMIC_IOStart(c.h));
    // After the 5th block the server stops receiving for 1.5 s: the client's
    // send times out after 1 s, and it reconnects.
    EXPECT_TRUE(wait_for([&] { return s.blocks >= 20; }, 6000));
    EXPECT_EQ(0, MHA_DYNAMIC_IOStop(c.h));
    EXPECT_EQ(2, s.hellos.load());
    EXPECT_EQ("2", c.get("connects"));
    EXPECT_NE(std::string::npos, c.get("last_error").find("timed out"));
    EXPECT_EQ(1, c.stopped.load());
}

TEST(MHAIOqnxmsg, stop_returns_while_the_server_is_absent)
{
    client c("mhaio-test-no-such-server");
    ASSERT_EQ(0, MHA_DYNAMIC_IOStart(c.h));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(0, MHA_DYNAMIC_IOStop(c.h));
    EXPECT_EQ(0, c.started.load());
    EXPECT_EQ(1, c.stopped.load());
}

#endif
