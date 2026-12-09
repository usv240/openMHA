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

/* Sound IO through QNX message passing (QNX Neutrino only).
 *
 * openMHA does not open a sound device. It connects by name (name_open) to
 * an audio server that owns the device, such as hearing-guard in
 * openmha-qnx, and exchanges one block per period with MsgSendv: the send
 * carries openMHA's output for block n, and the reply carries input block
 * n+1. The server decides what to play if an answer is late or openMHA is
 * gone, so a crash or hang of openMHA need not silence the output.
 *
 * Protocol (must match the server):
 *   header: uint16 type, uint16 channels, uint32 frames, uint32 seq, uint32 magic
 *   hello  (type 0x4801): header only; reply: header + input block
 *   block  (type 0x4802): header + output block (float, interleaved);
 *                         seq = seq of the input block it answers;
 *                         reply: header + next input block
 *
 * Errors: EPERM (wrong user) and EINVAL (block size or channels differ
 * from the server's) are configuration errors: the loop stops and reports
 * them, instead of retrying for ever while the server plays its fallback.
 * EINTR (the server let us go while we were being signalled) resends the
 * same block. Anything else, or no reply within 1 s, means the server is
 * gone or stuck: reconnect.
 */

// QNX Neutrino only (the Makefile builds the plugin only there; the guard keeps
// the unit-test runner, which compiles this file with its tests, building elsewhere).
#ifdef __QNXNTO__

#include "mha_io_ifc.h"
#include "mha_toolbox.h"
#include "mha_signal.hh"
#include "mha_events.h"

#include <sys/dispatch.h>
#include <sys/neutrino.h>
#include <pthread.h>
#include <sched.h>
#include <errno.h>
#include <string.h>
#include <stdint.h>
#include <thread>
#include <chrono>
#include <atomic>
#include <cstdio>
#include <iostream>

#define ERR_SUCCESS 0
#define ERR_IHANDLE -1
#define ERR_USER -1000

#define MAX_USER_ERR 0x500
static char user_err_msg[MAX_USER_ERR] = "";

namespace {
    const uint16_t MSG_HELLO = 0x4801u;
    const uint16_t MSG_BLOCK = 0x4802u;
    const uint32_t MAGIC = 0x31474d48u;
    const uint64_t EXCHANGE_TIMEOUT_NS = 1000000000u; // send plus reply

    struct msg_hdr {
        uint16_t type;
        uint16_t channels;
        uint32_t frames;
        uint32_t seq;
        uint32_t magic;
    };
}

/** Sound IO through QNX message passing to an audio server. */
class io_qnxmsg_t : public MHAParser::parser_t
{
public:
    io_qnxmsg_t(unsigned int fragsize,
                float samplerate,
                IOProcessEvent_t proc_event,
                void* proc_handle,
                IOStartedEvent_t start_event,
                void* start_handle,
                IOStoppedEvent_t stop_event,
                void* stop_handle);
    void prepare(int nch_in, int nch_out);
    void release();
    void start();
    void stop();

private:
    void loop();
    void fail(const char* why);

    unsigned int fragsize;
    IOProcessEvent_t proc_event;
    IOStartedEvent_t start_event;
    IOStoppedEvent_t stop_event;
    void *proc_handle, *start_handle, *stop_handle;
    int nch_in = 0, nch_out = 0;
    std::unique_ptr<MHASignal::waveform_t> in;
    std::thread main_loop;
    std::atomic<bool> stop_request;

    MHAParser::string_t name;
    MHAParser::int_t priority;
    MHAParser::int_mon_t processed_blocks;
    MHAParser::int_mon_t connects;
    MHAParser::int_mon_t send_errors;
    MHAParser::string_mon_t last_error;
};

void io_qnxmsg_t::prepare(int inch, int outch)
{
    nch_in = inch;
    nch_out = outch;
    in = std::make_unique<MHASignal::waveform_t>(fragsize, nch_in);
    in->assign(0);
}

void io_qnxmsg_t::release()
{
    in.reset(nullptr);
}

// Stops the processing loop with a configuration error, reported once
// through stop_event (on this thread, as MHAIOalsa does).
void io_qnxmsg_t::fail(const char* why)
{
    last_error.data = why;
    snprintf(user_err_msg, MAX_USER_ERR, "MHAIOqnxmsg: %s", why);
    std::cerr << user_err_msg << std::endl;
    if (stop_event)
        stop_event(stop_handle, 0, ERR_USER);
}

void io_qnxmsg_t::loop()
{
    if (priority.data >= 0) {
        struct sched_param sp;
        sp.sched_priority = priority.data;
        int err = pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);
        if (err)
            std::cerr << "MHAIOqnxmsg: cannot set SCHED_FIFO " << priority.data
                      << ": " << strerror(err) << std::endl;
    }
    const size_t in_bytes = sizeof(mha_real_t) * fragsize * nch_in;
    int coid = -1;
    bool have_out = false, started = false;
    uint32_t seq = 0;
    mha_wave_t* out = nullptr;
    while (!stop_request.load()) {
        if (coid == -1) {
            coid = name_open(name.data.c_str(), 0);
            if (coid == -1) {
                // The server is not there (yet): try again shortly.
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
                continue;
            }
            have_out = false;
            connects.data++;
        }
        msg_hdr sh{}, rh{};
        sh.magic = MAGIC;
        sh.seq = seq;
        sh.frames = fragsize;
        iov_t siov[2], riov[2];
        SETIOV(&siov[0], &sh, sizeof sh);
        int sparts = 1;
        if (have_out) {
            sh.type = MSG_BLOCK;
            sh.channels = (uint16_t)out->num_channels;
            SETIOV(&siov[1], out->buf,
                   sizeof(mha_real_t) * out->num_frames * out->num_channels);
            sparts = 2;
        } else {
            sh.type = MSG_HELLO;
            sh.channels = (uint16_t)nch_out;
        }
        SETIOV(&riov[0], &rh, sizeof rh);
        SETIOV(&riov[1], in->buf, in_bytes);
        // Bound the whole exchange: a server that is alive but no longer
        // replies must not hold this thread (and cmd=stop) for ever.
        uint64_t timeout = EXCHANGE_TIMEOUT_NS;
        TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                     nullptr, &timeout, nullptr);
        if (MsgSendv(coid, siov, sparts, riov, 2) == -1) {
            int e = errno;
            send_errors.data++;
            last_error.data = strerror(e);
            if (e == EINTR)
                continue; // resend the same block
            if (e == EPERM || e == EINVAL) {
                name_close(coid);
                fail(e == EPERM
                     ? "the server refused this user (EPERM)"
                     : "the server needs a different block size or channel count (EINVAL)");
                return;
            }
            // Busy (EBUSY), gone (ESRCH, EBADF) or stuck (ETIMEDOUT):
            // reconnect. A server restart costs no openMHA restart.
            name_close(coid);
            coid = -1;
            have_out = false;
            std::this_thread::sleep_for(std::chrono::milliseconds(
                e == EBUSY ? 100 : 20));
            continue;
        }
        if (rh.magic != MAGIC || rh.type != MSG_BLOCK ||
            rh.channels != (unsigned)nch_in || rh.frames != fragsize) {
            send_errors.data++;
            name_close(coid);
            fail("the server's blocks do not match fragsize or nchannels_in");
            return;
        }
        seq = rh.seq;
        if (!started) {
            if (start_event)
                start_event(start_handle);
            started = true;
        }
        int err = proc_event(proc_handle, in.get(), &out);
        if (err != 0) {
            name_close(coid);
            if (stop_event)
                stop_event(stop_handle, err, 0);
            return;
        }
        have_out = out && out->num_frames == fragsize &&
            out->num_channels == (unsigned)nch_out;
        processed_blocks.data++;
    }
    if (coid != -1)
        name_close(coid);
    if (stop_event)
        stop_event(stop_handle, 0, 0);
}

void io_qnxmsg_t::start()
{
    stop_request.store(false);
    main_loop = std::thread([this]() { loop(); });
}

void io_qnxmsg_t::stop()
{
    stop_request = true;
    if (main_loop.joinable())
        main_loop.join();
}

io_qnxmsg_t::io_qnxmsg_t(unsigned int ifragsize,
                         float,
                         IOProcessEvent_t iproc_event,
                         void* iproc_handle,
                         IOStartedEvent_t istart_event,
                         void* istart_handle,
                         IOStoppedEvent_t istop_event,
                         void* istop_handle)
    : MHAParser::parser_t("Sound IO through QNX message passing to an audio\n"
                          "server that owns the device (for example hearing-guard)."),
      fragsize(ifragsize),
      proc_event(iproc_event),
      start_event(istart_event),
      stop_event(istop_event),
      proc_handle(iproc_handle),
      start_handle(istart_handle),
      stop_handle(istop_handle),
      stop_request(false),
      name("name the server attached with name_attach()", "hearing-guard"),
      priority("SCHED_FIFO priority of the processing thread,\n"
               "or -1 for no realtime scheduling", "-1", "[-1,99]"),
      processed_blocks("blocks processed since start"),
      connects("connections made to the server (a server restart adds one)"),
      send_errors("failed exchanges (server gone, or it refused us)"),
      last_error("the last failed exchange")
{
    insert_item("name", &name);
    insert_item("priority", &priority);
    insert_member(processed_blocks);
    insert_member(connects);
    insert_member(send_errors);
    insert_member(last_error);
    processed_blocks.data = 0;
    connects.data = 0;
    send_errors.data = 0;
}

extern "C" {
#ifdef MHA_STATIC_PLUGINS
#define IOInit               MHA_STATIC_MHAIOqnxmsg_IOInit
#define IOPrepare            MHA_STATIC_MHAIOqnxmsg_IOPrepare
#define IOStart              MHA_STATIC_MHAIOqnxmsg_IOStart
#define IOStop               MHA_STATIC_MHAIOqnxmsg_IOStop
#define IORelease            MHA_STATIC_MHAIOqnxmsg_IORelease
#define IOSetVar             MHA_STATIC_MHAIOqnxmsg_IOSetVar
#define IOStrError           MHA_STATIC_MHAIOqnxmsg_IOStrError
#define IODestroy            MHA_STATIC_MHAIOqnxmsg_IODestroy
#define dummy_interface_test MHA_STATIC_MHAIOqnxmsg_dummy_interface_test
#else
#define IOInit               MHA_DYNAMIC_IOInit
#define IOPrepare            MHA_DYNAMIC_IOPrepare
#define IOStart              MHA_DYNAMIC_IOStart
#define IOStop               MHA_DYNAMIC_IOStop
#define IORelease            MHA_DYNAMIC_IORelease
#define IOSetVar             MHA_DYNAMIC_IOSetVar
#define IOStrError           MHA_DYNAMIC_IOStrError
#define IODestroy            MHA_DYNAMIC_IODestroy
#define dummy_interface_test MHA_DYNAMIC_dummy_interface_test
#endif
    int IOInit(int fragsize,
               float samplerate,
               IOProcessEvent_t proc_event,
               void* proc_handle,
               IOStartedEvent_t start_event,
               void* start_handle,
               IOStoppedEvent_t stop_event,
               void* stop_handle,
               void** handle)
    {
        if( !handle )
            return ERR_IHANDLE;
        try{
            *handle = (void*)new io_qnxmsg_t(fragsize,samplerate,proc_event,proc_handle,
                                             start_event,start_handle,stop_event,stop_handle);
            return ERR_SUCCESS;
        }
        catch( MHA_Error& e ){
            strncpy( user_err_msg, Getmsg(e), MAX_USER_ERR-1 );
            user_err_msg[MAX_USER_ERR-1] = 0;
            return ERR_USER;
        }
    }

    int IOPrepare(void* handle,int nch_in,int nch_out){
        if( !handle )
            return ERR_IHANDLE;
        try{
            ((io_qnxmsg_t*)handle)->prepare(nch_in,nch_out);
            return ERR_SUCCESS;
        }
        catch( MHA_Error& e ){
            strncpy( user_err_msg, Getmsg(e), MAX_USER_ERR-1 );
            user_err_msg[MAX_USER_ERR-1] = 0;
            return ERR_USER;
        }
    }

    int IOStart(void* handle){
        if( !handle )
            return ERR_IHANDLE;
        try{
            ((io_qnxmsg_t*)handle)->start();
            return ERR_SUCCESS;
        }
        catch( MHA_Error& e ){
            strncpy( user_err_msg, Getmsg(e), MAX_USER_ERR-1 );
            user_err_msg[MAX_USER_ERR-1] = 0;
            return ERR_USER;
        }
    }

    int IOStop(void* handle){
        if( !handle )
            return ERR_IHANDLE;
        try{
            ((io_qnxmsg_t*)handle)->stop();
            return ERR_SUCCESS;
        }
        catch( MHA_Error& e ){
            strncpy( user_err_msg, Getmsg(e), MAX_USER_ERR-1 );
            user_err_msg[MAX_USER_ERR-1] = 0;
            return ERR_USER;
        }
    }

    int IORelease(void* handle){
        if( !handle )
            return ERR_IHANDLE;
        try{
            ((io_qnxmsg_t*)handle)->release();
            return ERR_SUCCESS;
        }
        catch( MHA_Error& e ){
            strncpy( user_err_msg, Getmsg(e), MAX_USER_ERR-1 );
            user_err_msg[MAX_USER_ERR-1] = 0;
            return ERR_USER;
        }
    }

    int IOSetVar(void* handle,const char *command,char *retval,unsigned int maxretlen)
    {
        if( !handle )
            return ERR_IHANDLE;
        try{
            ((io_qnxmsg_t*)handle)->parse(command,retval,maxretlen);
            return ERR_SUCCESS;
        }
        catch(MHA_Error& e){
            strncpy( user_err_msg, Getmsg(e), MAX_USER_ERR-1 );
            user_err_msg[MAX_USER_ERR-1] = 0;
            return ERR_USER;
        }
    }

    const char* IOStrError(void*,int err)
    {
        switch( err ){
        case ERR_SUCCESS :
            return "Success";
        case ERR_IHANDLE :
            return "Invalid handle.";
        case ERR_USER :
            return user_err_msg;
        default :
            return "Unknown error.";
        }
    }

    void IODestroy(void* handle)
    {
        if( !handle )
            return;
        delete (io_qnxmsg_t*)handle;
    }

    void dummy_interface_test(void){
#ifdef MHA_STATIC_PLUGINS
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IOInit);
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IOPrepare);
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IOStart);
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IOStop);
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IORelease);
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IOSetVar);
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IOStrError);
        MHA_CALLBACK_TEST_PREFIX(MHA_STATIC_MHAIOqnxmsg_,IODestroy);
#else
        MHA_CALLBACK_TEST(IOInit);
        MHA_CALLBACK_TEST(IOPrepare);
        MHA_CALLBACK_TEST(IOStart);
        MHA_CALLBACK_TEST(IOStop);
        MHA_CALLBACK_TEST(IORelease);
        MHA_CALLBACK_TEST(IOSetVar);
        MHA_CALLBACK_TEST(IOStrError);
        MHA_CALLBACK_TEST(IODestroy);
#endif
    }
}
#endif // __QNXNTO__

/*
 * Local Variables:
 * compile-command: "make -C .."
 * c-basic-offset: 4
 * indent-tabs-mode: nil
 * coding: utf-8-unix
 * End:
 */
