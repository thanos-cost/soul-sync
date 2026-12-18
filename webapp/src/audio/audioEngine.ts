import type { Track } from "../types/library";

export interface TrackMediaMetadata {
  title: string;
  artist: string;
  album?: string;
  artworkUrl?: string | null;
}

export interface AudioEngineEvents {
  onTimeUpdate: (currentTime: number) => void;
  onLoadedMetadata: (duration: number) => void;
  onEnded: () => void;
  onPlaying: () => void;
  onPause: () => void;
  onWaiting: () => void;
  onError: (message: string) => void;
}

export interface MediaSessionHandlers {
  onPlay: () => void;
  onPause: () => void;
  onStop: () => void;
  onPrevious: () => void;
  onNext: () => void;
  onSeekTo: (seconds: number) => void;
}

export interface AudioEnginePort {
  canPlayMime(mime: string): boolean;
  canPlayTrack(track: Pick<Track, "mime_type" | "format">): boolean;
  loadAndPlay(url: string, metadata?: TrackMediaMetadata, startAtSeconds?: number): Promise<void>;
  play(): Promise<void>;
  pause(): void;
  stop(): void;
  seek(seconds: number): void;
  setVolume(volume: number): void;
  setMuted(muted: boolean): void;
  bindEvents(events: Partial<AudioEngineEvents>): () => void;
  bindMediaSession(handlers: MediaSessionHandlers): void;
}

export class HtmlAudioEngine implements AudioEnginePort {
  private audio: HTMLAudioElement | null = null;
  private pendingStartSeconds: number | null = null;
  private listeners: Partial<AudioEngineEvents> = {};

  private ensureAudio(): HTMLAudioElement | null {
    if (typeof window === "undefined" || typeof Audio === "undefined") {
      return null;
    }
    if (!this.audio) {
      const el = new Audio();
      el.preload = "metadata";

      el.addEventListener("timeupdate", () => {
        this.listeners.onTimeUpdate?.(el.currentTime || 0);
      });
      el.addEventListener("loadedmetadata", () => {
        const dur = Number.isFinite(el.duration) ? el.duration : 0;
        this.listeners.onLoadedMetadata?.(dur);
        if (this.pendingStartSeconds != null && this.pendingStartSeconds > 0) {
          const target = Math.min(this.pendingStartSeconds, dur > 0 ? dur : this.pendingStartSeconds);
          el.currentTime = target;
          this.pendingStartSeconds = null;
        }
      });
      el.addEventListener("ended", () => {
        this.listeners.onEnded?.();
      });
      el.addEventListener("playing", () => {
        this.setMediaSessionPlaybackState("playing");
        this.listeners.onPlaying?.();
      });
      el.addEventListener("pause", () => {
        // At a track's natural end the element fires `pause` with `ended` set, then `ended`.
        // That pause is the end, not a pause, so only `onEnded` reports it.
        if (el.ended) return;
        if (el.currentTime > 0) {
          this.setMediaSessionPlaybackState("paused");
        }
        this.listeners.onPause?.();
      });
      el.addEventListener("waiting", () => {
        this.listeners.onWaiting?.();
      });
      el.addEventListener("error", () => {
        const mediaErr = el.error;
        let msg = "Playback error";
        if (mediaErr) {
          switch (mediaErr.code) {
            case mediaErr.MEDIA_ERR_ABORTED:
              msg = "Playback aborted";
              break;
            case mediaErr.MEDIA_ERR_NETWORK:
              msg = "Network error while streaming audio";
              break;
            case mediaErr.MEDIA_ERR_DECODE:
              msg = "Audio format could not be decoded by this browser";
              break;
            case mediaErr.MEDIA_ERR_SRC_NOT_SUPPORTED:
              msg = "Audio format not supported in this browser";
              break;
          }
        }
        this.listeners.onError?.(msg);
      });

      this.audio = el;
    }
    return this.audio;
  }

  private setMediaSessionPlaybackState(state: MediaSessionPlaybackState): void {
    if (typeof navigator !== "undefined" && "mediaSession" in navigator) {
      try {
        navigator.mediaSession.playbackState = state;
      } catch {
        // Ignore browsers without full MediaSession support
      }
    }
  }

  canPlayMime(mime: string): boolean {
    if (!mime) return true;
    const el = this.ensureAudio();
    if (!el || typeof el.canPlayType !== "function") return true;
    const result = el.canPlayType(mime);
    return result === "probably" || result === "maybe";
  }

  canPlayTrack(track: Pick<Track, "mime_type" | "format">): boolean {
    const fmt = (track.format || "").toUpperCase();
    if (fmt === "ALAC") {
      return this.canPlayMime('audio/mp4; codecs="alac"');
    }
    if (fmt === "AIFF" || fmt === "AIF") {
      return this.canPlayMime("audio/aiff") || this.canPlayMime("audio/x-aiff");
    }
    return this.canPlayMime(track.mime_type);
  }

  async loadAndPlay(
    url: string,
    metadata?: TrackMediaMetadata,
    startAtSeconds = 0
  ): Promise<void> {
    const el = this.ensureAudio();
    if (!el) return;

    this.pendingStartSeconds = startAtSeconds > 0 ? startAtSeconds : null;
    el.src = url;
    el.load();

    if (metadata && typeof navigator !== "undefined" && "mediaSession" in navigator) {
      try {
        const artwork: MediaImage[] = metadata.artworkUrl
          ? [{ src: metadata.artworkUrl, sizes: "512x512" }]
          : [];
        if (typeof MediaMetadata !== "undefined") {
          navigator.mediaSession.metadata = new MediaMetadata({
            title: metadata.title,
            artist: metadata.artist,
            album: metadata.album ?? "",
            artwork,
          });
        }
      } catch {
        // Ignore MediaMetadata errors in unsupported environments
      }
    }

    await el.play();
  }

  async play(): Promise<void> {
    const el = this.ensureAudio();
    if (!el) return;
    await el.play();
  }

  pause(): void {
    const el = this.ensureAudio();
    if (!el) return;
    el.pause();
    this.setMediaSessionPlaybackState("paused");
  }

  stop(): void {
    const el = this.ensureAudio();
    this.pendingStartSeconds = null;
    if (!el) return;
    el.pause();
    try {
      el.currentTime = 0;
    } catch {
      // Ignore if media not loaded
    }
    el.removeAttribute("src");
    el.load();
    this.setMediaSessionPlaybackState("none");
  }

  seek(seconds: number): void {
    const el = this.ensureAudio();
    if (!el || !Number.isFinite(seconds)) return;
    const clamped = Math.max(0, seconds);
    try {
      el.currentTime = clamped;
    } catch {
      this.pendingStartSeconds = clamped;
    }
  }

  setVolume(volume: number): void {
    const el = this.ensureAudio();
    const clamped = Math.max(0, Math.min(1, volume));
    if (el) el.volume = clamped;
  }

  setMuted(muted: boolean): void {
    const el = this.ensureAudio();
    if (el) el.muted = muted;
  }

  bindEvents(events: Partial<AudioEngineEvents>): () => void {
    this.listeners = { ...this.listeners, ...events };
    this.ensureAudio();
    return () => {
      this.listeners = {};
    };
  }

  bindMediaSession(handlers: MediaSessionHandlers): void {
    if (typeof navigator === "undefined" || !("mediaSession" in navigator)) return;
    const ms = navigator.mediaSession;
    const safeBind = (action: MediaSessionAction, fn: MediaSessionActionHandler) => {
      try {
        ms.setActionHandler(action, fn);
      } catch {
        // Not all browsers support every action (e.g., "stop" or "seekto")
      }
    };
    safeBind("play", () => handlers.onPlay());
    safeBind("pause", () => handlers.onPause());
    safeBind("stop", () => handlers.onStop());
    safeBind("previoustrack", () => handlers.onPrevious());
    safeBind("nexttrack", () => handlers.onNext());
    safeBind("seekto", (details) => {
      if (details.seekTime != null && Number.isFinite(details.seekTime)) {
        handlers.onSeekTo(details.seekTime);
      }
    });
  }
}

let sharedEngine: AudioEnginePort | null = null;

export function getAudioEngine(): AudioEnginePort {
  if (!sharedEngine) {
    sharedEngine = new HtmlAudioEngine();
  }
  return sharedEngine;
}
