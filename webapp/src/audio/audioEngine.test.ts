import { afterEach, describe, expect, it, vi } from "vitest";
import { HtmlAudioEngine } from "./audioEngine";

/** Gives the engine an audio element the test holds, with `ended` under the test's control. */
function engineWithElement() {
  const el = document.createElement("audio");
  let ended = false;
  Object.defineProperty(el, "ended", { get: () => ended });
  vi.stubGlobal(
    "Audio",
    vi.fn(function Audio() {
      return el;
    })
  );
  const onPause = vi.fn();
  const onEnded = vi.fn();
  new HtmlAudioEngine().bindEvents({ onPause, onEnded });
  return {
    onPause,
    onEnded,
    /** What a browser fires when a track plays to its end: `pause` with `ended` set, then `ended`. */
    playToEnd: () => {
      ended = true;
      el.dispatchEvent(new Event("pause"));
      el.dispatchEvent(new Event("ended"));
    },
    pause: () => el.dispatchEvent(new Event("pause")),
  };
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("HtmlAudioEngine", () => {
  it("forwards a pause", () => {
    const audio = engineWithElement();
    audio.pause();
    expect(audio.onPause).toHaveBeenCalledTimes(1);
  });

  it("forwards only the end when a track plays to its end", () => {
    const audio = engineWithElement();
    audio.playToEnd();
    expect(audio.onPause).not.toHaveBeenCalled();
    expect(audio.onEnded).toHaveBeenCalledTimes(1);
  });
});
