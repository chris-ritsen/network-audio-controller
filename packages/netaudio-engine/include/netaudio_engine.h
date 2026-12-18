#ifndef NETAUDIO_ENGINE_H
#define NETAUDIO_ENGINE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef enum {
  NETAUDIO_ENGINE_STATUS_OK = 0,
  NETAUDIO_ENGINE_STATUS_INVALID_ARGUMENT = 1,
  NETAUDIO_ENGINE_STATUS_FAILED = 2,
} NetaudioEngineStatus;

typedef enum {
  NETAUDIO_ENGINE_REPLY_HEAD = 0,
  NETAUDIO_ENGINE_REPLY_BODY = 1,
  NETAUDIO_ENGINE_REPLY_FINISHED = 2,
  NETAUDIO_ENGINE_REPLY_FAILED = 3,
} NetaudioEngineReply;

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

NetaudioEngineStatus netaudio_engine_start(const char *directory,
                                           char *message,
                                           uintptr_t capacity);

NetaudioEngineStatus netaudio_engine_start_configured(const char *configuration,
                                                      const char *profile,
                                                      const char *interface,
                                                      char *message,
                                                      uintptr_t capacity);

void netaudio_engine_stop(void);

uint64_t netaudio_engine_request(const char *method,
                                 const char *target,
                                 const char *headers,
                                 const uint8_t *body,
                                 uintptr_t length,
                                 void *context,
                                 void (*receiver)(void*,
                                                  NetaudioEngineReply,
                                                  uint16_t,
                                                  const uint8_t*,
                                                  uintptr_t));

void netaudio_engine_cancel(uint64_t request);

bool netaudio_engine_running(void);

bool netaudio_engine_failure(char *message, uintptr_t capacity);

void netaudio_engine_network_changed(void);

#ifdef __cplusplus
}  // extern "C"
#endif  // __cplusplus

#endif  /* NETAUDIO_ENGINE_H */
