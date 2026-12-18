import { describe, expect, it } from "vitest";
import { describeEngineError, describeEngineStatus } from "./engineStatus";

describe("describeEngineStatus", () => {
  it("names the provider whose client could not be built and keeps the engine running", () => {
    const display = describeEngineStatus({
      builtInEngine: true,
      slskd: { state: "logged_in", listenPort: 50301 },
      currentRun: null,
      paused: false,
      errors: [
        {
          code: "provider_client_unavailable",
          message: "SoulSync could not set up a provider connection.",
          detail: "failed to build Discogs HTTP client: no TLS backend",
        },
      ],
    });

    expect(display.badgeLabel).not.toBe("Disabled");
    expect(display.extraErrors).toEqual([
      {
        code: "provider_client_unavailable",
        title: "Provider connection unavailable",
        description:
          "SoulSync could not set up a provider connection (failed to build Discogs HTTP client: no TLS backend). Sources that use it cannot sync until SoulSync restarts.",
      },
    ]);
  });
});

describe("describeEngineError", () => {
  it("gives every remaining refusal code its own title", () => {
    const titles = [
      describeEngineError({ code: "slskd_unavailable", message: "m", detail: "exited with status 1" }),
      describeEngineError({ code: "other_slskd_running", message: "m", detail: "pid 4242" }),
      describeEngineError({ code: "missing_credentials", message: "m" }),
      describeEngineError({ code: "helper_binary_missing", message: "m", detail: "/missing/slskd" }),
      describeEngineError({ code: "dest_unavailable", message: "m", detail: null }),
      describeEngineError({ code: "yt_dlp_missing", message: "m", detail: null }),
      describeEngineError({ code: "provider_client_unavailable", message: "m", detail: "no TLS" }),
    ].map((display) => [display.code, display.title]);

    expect(titles).toEqual([
      ["slskd_unavailable", "slskd helper unavailable"],
      ["other_slskd_running", "Another slskd process is running"],
      ["missing_credentials", "Soulseek credentials missing"],
      ["helper_binary_missing", "slskd helper binary missing"],
      ["dest_unavailable", "Dest root unavailable"],
      ["yt_dlp_missing", "yt-dlp helper missing"],
      ["provider_client_unavailable", "Provider connection unavailable"],
    ]);
  });
});
