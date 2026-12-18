// Plain C functions over libKeyFinder's progressive API, called from
// src/analysis/keyfinder.rs. Mixxx drives the same API in
// src/analyzer/plugins/analyzerkeyfinder.cpp.
//
// Every function catches all C++ exceptions, so none reaches Rust. After an exception the
// session stops calling libKeyFinder, and kf_finish returns -1.

#include "keyfinder.h"

struct KfSession {
  // One KeyFinder per session: its filter and transform caches are not shared, so
  // sessions on different threads do not contend. FFTW plan creation has its own global
  // lock inside libKeyFinder.
  KeyFinder::KeyFinder finder;
  KeyFinder::Workspace workspace;
  unsigned int sample_rate = 0;
  bool fed = false;
  bool failed = false;
};

extern "C" {

// Returns NULL when the session cannot be allocated.
KfSession* kf_new(unsigned int sample_rate) {
  try {
    KfSession* session = new KfSession();
    session->sample_rate = sample_rate;
    return session;
  } catch (...) {
    return nullptr;
  }
}

// Adds `frames` mono samples at the session's sample rate.
void kf_feed(KfSession* session, const float* mono, unsigned int frames) {
  if (session == nullptr || session->failed || mono == nullptr || frames == 0) {
    return;
  }
  try {
    KeyFinder::AudioData audio;
    audio.setFrameRate(session->sample_rate);
    audio.setChannels(1);
    audio.addToSampleCount(frames);
    for (unsigned int i = 0; i < frames; ++i) {
      audio.setSample(i, mono[i]);
    }
    session->finder.progressiveChromagram(audio, session->workspace);
    session->fed = true;
  } catch (...) {
    session->failed = true;
  }
}

// Returns libKeyFinder's key_t: 0 to 23 for a key, 24 for silence. Returns -1 when no
// audio came in or libKeyFinder threw.
int kf_finish(KfSession* session) {
  if (session == nullptr || session->failed) {
    return -1;
  }
  // With no audio, finalChromagram builds a chroma transform for a 0 Hz rate, which throws
  // while it holds the session's transform cache lock.
  if (!session->fed) {
    return -1;
  }
  try {
    session->finder.finalChromagram(session->workspace);
    return static_cast<int>(session->finder.keyOfChromagram(session->workspace));
  } catch (...) {
    session->failed = true;
    return -1;
  }
}

void kf_free(KfSession* session) { delete session; }

}  // extern "C"
