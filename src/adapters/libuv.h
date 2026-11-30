// Copyright 2016-2018 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef LIBUV_H_
#define LIBUV_H_

#ifdef __cplusplus
extern "C" {
#endif

/** \cond
 *
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#define NATS_LIBUV_INCLUDE

#include <uv.h>
#include "../nats.h"

#define NATS_LIBUV_ATTACH   (1)
#define NATS_LIBUV_READ     (2)
#define NATS_LIBUV_WRITE    (3)
#define NATS_LIBUV_DETACH   (4)

struct __natsLibuvEvent;

typedef struct __natsLibuvEvent
{
    int                     type;
    bool                    add;
    // Only meaningful for NATS_LIBUV_ATTACH.
    natsSock                socket;
    struct __natsLibuvEvent *next;

} natsLibuvEvent;

typedef struct
{
    natsConnection  *nc;
    uv_loop_t       *loop;
    uv_poll_t       *handle;
    uv_async_t      *scheduler;
    int             events;
    natsSock        socket;
    uv_mutex_t      *lock;
    natsLibuvEvent  *head;
    natsLibuvEvent  *tail;

} natsLibuvEvents;

// Forward declarations
natsStatus natsLibuv_Detach(void *userData);

/** \endcond
 *
 */

static uv_once_t    uvOnce = UV_ONCE_INIT;
static uv_key_t     uvLoopThreadKey;

static void
_initOnce(void)
{
    if (uv_key_create(&uvLoopThreadKey) != 0)
        abort();
}

/** \defgroup libuvFunctions Libuv Adapter
 *
 *  Adapter to plug a `NATS` connection to a `libuv` event loop.
 *  @{
 */

/** \brief Initialize the adapter.
 *
 * Needs to be called once so that the adapter can initialize some state.
 */
void
natsLibuv_Init(void)
{
    uv_once(&uvOnce, _initOnce);
}

/** \brief Register the event loop with the thread running `uv_run()`.
 *
 * Since `libuv` is not thread-safe, the adapter needs to know in which
 * thread `uv_run()` will run for the given `loop`. It allows the adapter
 * to schedule events so that they are executed in the event loop thread.
 *
 * @param loop an event loop.
 */
void
natsLibuv_SetThreadLocalLoop(uv_loop_t *loop)
{
    uv_key_set(&uvLoopThreadKey, (void*) loop);
}

static natsStatus
uvEnqueueEvent(natsLibuvEvents *nle, natsLibuvEvent *newEvent)
{
    int res;

    uv_mutex_lock(nle->lock);

    if (nle->head == NULL)
        nle->head = newEvent;

    if (nle->tail != NULL)
        nle->tail->next = newEvent;

    nle->tail = newEvent;

    // We need to wake up the event loop thread under our lock because
    // due to signal coalescing (and the reason we have a list), it is
    // possible that the detach that we have just added is processed
    // after we release the lock, freeing the `nle` structure. Calling
    // `uv_async_send(nle->scheduler)` outside this lock would then
    // cause a crash or race.
    res = uv_async_send(nle->scheduler);
    uv_mutex_unlock(nle->lock);

    return (res == 0 ? NATS_OK : NATS_ERR);
}

static natsLibuvEvent*
uvNewEvent(int eventType, bool add)
{
    // Zero-initialized so that `socket` has a defined value for the event
    // types that do not carry one.
    natsLibuvEvent *newEvent = (natsLibuvEvent*) calloc(1, sizeof(natsLibuvEvent));

    if (newEvent == NULL)
        return NULL;

    newEvent->type = eventType;
    newEvent->add  = add;
    newEvent->next = NULL;

    return newEvent;
}

static natsStatus
uvScheduleToEventLoop(natsLibuvEvents *nle, int eventType, bool add)
{
    natsLibuvEvent *newEvent = uvNewEvent(eventType, add);

    if (newEvent == NULL)
        return NATS_NO_MEMORY;

    return uvEnqueueEvent(nle, newEvent);
}

// The socket travels in the event so that `nle` is not written here. Callers
// pass their own socket argument; reading `nle->socket` off the event loop
// thread is not allowed.
static natsStatus
uvScheduleAttachToEventLoop(natsLibuvEvents *nle, natsSock socket)
{
    natsLibuvEvent *newEvent = uvNewEvent(NATS_LIBUV_ATTACH, true);

    if (newEvent == NULL)
        return NATS_NO_MEMORY;

    newEvent->socket = socket;

    return uvEnqueueEvent(nle, newEvent);
}

static void
natsLibuvPoll(uv_poll_t* handle, int status, int events)
{
    natsLibuvEvents *nle = (natsLibuvEvents*)handle->data;

    if (status != 0)
    {
        // There was an error, try to process as a read event.
        // If we had an issue with the socket, this will cause
        // an auto-reconnect.
        natsConnection_ProcessReadEvent(nle->nc);
        return;
    }

    if (events & UV_READABLE)
        natsConnection_ProcessReadEvent(nle->nc);

    if (events & UV_WRITABLE)
        natsConnection_ProcessWriteEvent(nle->nc);
}

static void
uvHandleClosedCb(uv_handle_t *handle)
{
    free(handle);
}

static natsStatus
uvPollUpdate(natsLibuvEvents *nle, int eventType, bool add)
{
    if (eventType == NATS_LIBUV_READ)
    {
        if (add)
            nle->events |= UV_READABLE;
        else
            nle->events &= ~UV_READABLE;
    }
    else
    {
        if (add)
            nle->events |= UV_WRITABLE;
        else
            nle->events &= ~UV_WRITABLE;
    }

    // The poll handle is released as soon as both events have been removed, and further
    // events can still be delivered for it: the library asks to stop polling once per
    // reconnect attempt and once more when it gives up and closes the connection, and the
    // removals of the read and of the write event are two separate events. There is nothing
    // left to poll on or to close, so both calls below would dereference a NULL handle.
    if (nle->handle == NULL)
        return NATS_OK;

    if (nle->events)
    {
        int res = uv_poll_start(nle->handle, nle->events, natsLibuvPoll);
        return (res == 0 ? NATS_OK : NATS_ERR);
    }
    // Both read and write events have been removed, this signal that the socket
    // should be closed prior to a reconnect or during natsConnection_Close().
    uv_close((uv_handle_t*) nle->handle, uvHandleClosedCb);
    nle->handle = NULL;
    // We have stopped polling for events for this socket and are in the event
    // loop thread, so we invoke this so that the NATS C client library can
    // proceed with closing the socket.
    natsConnection_ProcessCloseEvent(&(nle->socket));

    return NATS_OK;
}

// Runs on the event loop thread only, which is what makes `nle->socket` and
// `nle->events` single-threaded.
static natsStatus
uvAsyncAttach(natsLibuvEvents *nle, natsSock socket)
{
    natsStatus  s               = NATS_OK;
    bool        pollInitialized = false;
    int         res             = 0;

    nle->socket = socket;
    nle->events = UV_READABLE;

    // Even when this is a reconnect, previous nle->handle has already been
    // set to NULL (and the memory has or will be freed in uvHandleClosedCb),
    // so recreate now.
    nle->handle = (uv_poll_t*) malloc(sizeof(uv_poll_t));
    if (nle->handle == NULL)
        s = NATS_NO_MEMORY;

    if (s == NATS_OK)
    {
#if UV_VERSION_MAJOR <= 1
        res = uv_poll_init_socket(nle->loop, nle->handle, nle->socket);
#else
        res = uv_poll_init(nle->loop, nle->handle, nle->socket);
#endif
        if (res != 0)
            s = NATS_ERR;
        else
            pollInitialized = true;
    }

    if ((s == NATS_OK)
        && (nle->handle->data = (void*) nle)
        && (uv_poll_start(nle->handle, UV_READABLE, natsLibuvPoll) != 0))
    {
        s = NATS_ERR;
    }

    // On failure, do not leave a half-initialized poll handle behind: once
    // `uv_poll_init` has succeeded, the handle is registered with the loop and
    // can only be released through `uv_close`.
    if ((s != NATS_OK) && (nle->handle != NULL))
    {
        if (pollInitialized)
            uv_close((uv_handle_t*) nle->handle, uvHandleClosedCb);
        else
            free(nle->handle);
        nle->handle = NULL;
    }

    return s;
}

static void
natsLibuvEvents_free(natsLibuvEvents *nle, bool processDetachedEvent)
{
    natsLibuvEvent *event;

    while ((event = nle->head) != NULL)
    {
        nle->head = event->next;
        free(event);
    }
    free(nle->scheduler);
    if (nle->lock != NULL)
    {
        uv_mutex_destroy(nle->lock);
        free(nle->lock);
    }
    if (processDetachedEvent)
        natsConnection_ProcessDetachedEvent(nle->nc);
    free(nle);
}

static void
uvFinalCloseCb(uv_handle_t* handle)
{
    natsLibuvEvents *nle = (natsLibuvEvents*) handle->data;
    natsLibuvEvents_free(nle, true);
}

// Close callback of the scheduler when the very first attach has failed: the
// library has not taken ownership of `nle`, and it releases its own connection
// reference itself in that case, so the detached event must not be processed.
static void
uvFailedAttachCloseCb(uv_handle_t* handle)
{
    natsLibuvEvents *nle = (natsLibuvEvents*) handle->data;
    natsLibuvEvents_free(nle, false);
}

static void
uvAsyncDetach(natsLibuvEvents *nle)
{
    uv_close((uv_handle_t*) nle->scheduler, uvFinalCloseCb);
}

static void
uvAsyncCb(uv_async_t *handle)
{
    natsLibuvEvents *nle    = (natsLibuvEvents*) handle->data;
    natsStatus      s       = NATS_OK;
    natsLibuvEvent  *event  = NULL;
    bool            more    = false;

    while (1)
    {
        uv_mutex_lock(nle->lock);

        event = nle->head;
        if (event == NULL)
        {
            // This is possible, even on entry of this function because
            // the callback is called when the handle is initialized.
            uv_mutex_unlock(nle->lock);
            return;
        }

        nle->head = event->next;
        if (event == nle->tail)
            nle->tail = NULL;

        more = (nle->head != NULL ? true : false);

        uv_mutex_unlock(nle->lock);

        switch (event->type)
        {
            case NATS_LIBUV_ATTACH:
            {
                s = uvAsyncAttach(nle, event->socket);
                break;
            }
            case NATS_LIBUV_READ:
            case NATS_LIBUV_WRITE:
            {
                s = uvPollUpdate(nle, event->type, event->add);
                break;
            }
            case NATS_LIBUV_DETACH:
            {
                uvAsyncDetach(nle);
                // We want to make sure that we will exit this loop since by now
                // the `nle` structure may have been freed. Regardless, this is
                // supposed to be the last event for this `nle` object.
                more = false;
                break;
            }
            default:
            {
                s = NATS_ERR;
                break;
            }
        }

        free(event);

        if ((s != NATS_OK) || !more)
            break;
    }

    if (s != NATS_OK)
        natsConnection_Close(nle->nc);
}

/** \brief Attach a connection to the given event loop.
 *
 * This callback is invoked after `NATS` library has connected, or reconnected.
 * For a reconnect event, `*userData` will not be `NULL`. This function will
 * start polling on READ events for the given `socket`.
 *
 * @param userData the location where the adapter stores the user object passed
 * to the other callbacks.
 * @param loop the event loop as a generic pointer. Cast to appropriate type.
 * @param nc the connection to attach to the event loop
 * @param socket the socket to start polling on.
 */
natsStatus
natsLibuv_Attach(void **userData, void *loop, natsConnection *nc, natsSock socket)
{
    uv_loop_t       *uvLoop = (uv_loop_t*) loop;
    bool            sched   = false;
    natsLibuvEvents *nle    = (natsLibuvEvents*) (*userData);
    natsStatus      s       = NATS_OK;
    bool            created = false;
    bool            schedulerInitialized = false;

    sched = ((uv_key_get(&uvLoopThreadKey) != loop) ? true : false);

    // This is the first attach (when reconnecting, nle will be non-NULL).
    if (nle == NULL)
    {
        // This has to run from the event loop!
        if (sched)
            return NATS_ILLEGAL_STATE;

        nle = (natsLibuvEvents*) calloc(1, sizeof(natsLibuvEvents));
        if (nle == NULL)
            return NATS_NO_MEMORY;

        // Indicate that we have created the object here (in case we get a failure).
        created = true;

        nle->lock = (uv_mutex_t*) malloc(sizeof(uv_mutex_t));
        if (nle->lock == NULL)
            s = NATS_NO_MEMORY;

        if ((s == NATS_OK) && (uv_mutex_init(nle->lock) != 0))
            s = NATS_ERR;

        if ((s == NATS_OK)
            && ((nle->scheduler = (uv_async_t*) malloc(sizeof(uv_async_t))) == NULL))
        {
            s = NATS_NO_MEMORY;
        }

        if ((s == NATS_OK)
            && (uv_async_init(uvLoop, nle->scheduler, uvAsyncCb) != 0))
        {
            s = NATS_ERR;
        }

        if (s == NATS_OK)
        {
            schedulerInitialized = true;
            nle->nc              = nc;
            nle->loop            = uvLoop;
            nle->scheduler->data = (void*) nle;
        }
    }

    if (s == NATS_OK)
    {
        // See comment in natsLibuvRead. Ordering matters here too: a pending
        // removal must reach uvPollUpdate before this socket is installed.
        if (sched || (nle->head != NULL))
            s = uvScheduleAttachToEventLoop(nle, socket);
        else
            s = uvAsyncAttach(nle, socket);
    }

    if (s == NATS_OK)
        *userData = (void*) nle;
    else if (created)
    {
        // The scheduler is registered with the loop once `uv_async_init` has
        // succeeded, so it (and `nle`, which it points to) can only be freed
        // from its close callback.
        if (schedulerInitialized)
            uv_close((uv_handle_t*) nle->scheduler, uvFailedAttachCloseCb);
        else
            natsLibuvEvents_free(nle, false);
    }

    return s;
}

/** \brief Start or stop polling on READ events.
 *
 * This callback is invoked to notify that the event library should start
 * or stop polling for READ events.
 *
 * @param userData the user object created in #natsLibuv_Attach
 * @param add `true` if the library needs to start polling, `false` otherwise.
 */
natsStatus
natsLibuv_Read(void *userData, bool add)
{
    natsLibuvEvents *nle = (natsLibuvEvents*) userData;
    natsStatus      s    = NATS_OK;
    bool            sched;

    sched = ((uv_key_get(&uvLoopThreadKey) != nle->loop) ? true : false);

    // If we remove, first stop polling immediately, then proceed as usual.
    // Libuv is not thread-safe, so this is only done from the event loop
    // thread: from any other thread, `nle->handle` belongs to the running
    // loop and the poll is stopped by the scheduled removal instead. The
    // handle is also already released if both events have been removed.
    if (!add && !sched && (nle->handle != NULL))
        uv_poll_stop(nle->handle);

    // If this call is made from a different thread than the event loop's
    // thread, or if there are already scheduled events, then schedule
    // this new event.

    // We don't need to get the lock for nle->head because if sched is
    // false, we are in the event loop thread, which is the thread removing
    // events from the list. Also, all calls to the read/write/etc.. callbacks
    // are protected by the connection's lock in the NATS library.
    if (sched || (nle->head != NULL))
        s = uvScheduleToEventLoop(nle, NATS_LIBUV_READ, add);
    else
        s = uvPollUpdate(nle, NATS_LIBUV_READ, add);

    return s;
}

/** \brief Start or stop polling on WRITE events.
 *
 * This callback is invoked to notify that the event library should start
 * or stop polling for WRITE events.
 *
 * @param userData the user object created in #natsLibuv_Attach
 * @param add `true` if the library needs to start polling, `false` otherwise.
 */
natsStatus
natsLibuv_Write(void *userData, bool add)
{
    natsLibuvEvents *nle = (natsLibuvEvents*) userData;
    natsStatus      s    = NATS_OK;
    bool            sched;

    sched = ((uv_key_get(&uvLoopThreadKey) != nle->loop) ? true : false);

    // See comment in natsLibuvRead
    if (sched || (nle->head != NULL))
        s = uvScheduleToEventLoop(nle, NATS_LIBUV_WRITE, add);
    else
        s = uvPollUpdate(nle, NATS_LIBUV_WRITE, add);

    return s;
}

/** \brief The connection is closed, it can be safely detached.
 *
 * When a connection is closed (not disconnected, pending a reconnect), this
 * callback will be invoked. This is the opportunity to cleanup the state
 * maintained by the adapter for this connection.
 *
 * @param userData the user object created in #natsLibuv_Attach
 */
natsStatus
natsLibuv_Detach(void *userData)
{
    natsLibuvEvents *nle = (natsLibuvEvents*) userData;
    natsStatus      s    = NATS_OK;
    bool            sched;

    sched = ((uv_key_get(&uvLoopThreadKey) != nle->loop) ? true : false);

    // See comment in natsLibuvRead
    if (sched || (nle->head != NULL))
        s = uvScheduleToEventLoop(nle, NATS_LIBUV_DETACH, true);
    else
        uvAsyncDetach(nle);

    return s;
}

/** @} */ // end of libuvFunctions

#ifdef __cplusplus
}
#endif

#endif /* LIBUV_H_ */
