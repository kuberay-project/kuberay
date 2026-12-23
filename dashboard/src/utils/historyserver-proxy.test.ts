import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  buildHistoryServerTargetUrl,
  filterRequestCookies,
  isHostAllowed,
  normalizeCookiePath,
  parseAllowedHosts,
  parseHostHeader,
  sanitizeResponseSetCookies,
  validateOriginMatchesHost,
  validateProxyRequestHeaders,
} from "./historyserver-proxy";

describe("parseHostHeader", () => {
  it("accepts loopback hosts with and without ports", () => {
    assert.deepEqual(parseHostHeader("localhost"), {
      hostname: "localhost",
      port: "",
    });
    assert.deepEqual(parseHostHeader("LOCALHOST:3000"), {
      hostname: "localhost",
      port: "3000",
    });
    assert.deepEqual(parseHostHeader("127.0.0.1:13000"), {
      hostname: "127.0.0.1",
      port: "13000",
    });
    assert.deepEqual(parseHostHeader("[::1]"), {
      hostname: "[::1]",
      port: "",
    });
    assert.deepEqual(parseHostHeader("[::1]:3000"), {
      hostname: "[::1]",
      port: "3000",
    });
    assert.deepEqual(parseHostHeader("[0:0:0:0:0:0:0:1]:3000"), {
      hostname: "[::1]",
      port: "3000",
    });
  });

  it("rejects malformed, obfuscated, and trailing-dot hosts", () => {
    const invalid = [
      "",
      " localhost",
      "localhost ",
      "localhost:0",
      "localhost:65536",
      "localhost:abc",
      "localhost:",
      "localhost.",
      "0x7f000001",
      "0x7f000001:3000",
      "127.1",
      "127.1:3000",
      "localhost,evil.lan",
      "localhost/path",
      "user@localhost",
      "localhost?a=1",
      "localhost#frag",
      "[::1",
      "::1",
      "[::1]:",
      "[::1]:99999",
      "localhost\r\nX-Test: 1",
    ];
    for (const host of invalid) {
      assert.equal(parseHostHeader(host), null, `expected null for ${host}`);
    }
  });
});

describe("parseAllowedHosts and isHostAllowed", () => {
  it("defaults to loopback hosts when env is unset or blank", () => {
    const res = parseAllowedHosts(undefined);
    assert.equal(res.ok, true);
    if (!res.ok) return;
    assert.equal(
      isHostAllowed({ hostname: "localhost", port: "3000" }, res.hosts),
      true,
    );
    assert.equal(
      isHostAllowed({ hostname: "127.0.0.1", port: "13000" }, res.hosts),
      true,
    );
    assert.equal(
      isHostAllowed({ hostname: "[::1]", port: "3000" }, res.hosts),
      true,
    );
    assert.equal(
      isHostAllowed({ hostname: "evil.lan", port: "3000" }, res.hosts),
      false,
    );
    assert.equal(
      isHostAllowed(
        { hostname: "localhost.evil.com", port: "3000" },
        res.hosts,
      ),
      false,
    );
    assert.equal(
      isHostAllowed({ hostname: "192.168.1.10", port: "3000" }, res.hosts),
      false,
    );
  });

  it("supports custom entries with and without ports", () => {
    const res = parseAllowedHosts("dash.internal, 10.0.0.5:13000, [::1]:3000");
    assert.equal(res.ok, true);
    if (!res.ok) return;
    assert.equal(
      isHostAllowed({ hostname: "dash.internal", port: "8080" }, res.hosts),
      true,
    );
    assert.equal(
      isHostAllowed({ hostname: "10.0.0.5", port: "13000" }, res.hosts),
      true,
    );
    assert.equal(
      isHostAllowed({ hostname: "10.0.0.5", port: "3000" }, res.hosts),
      false,
    );
    assert.equal(
      isHostAllowed({ hostname: "[::1]", port: "3000" }, res.hosts),
      true,
    );
    assert.equal(
      isHostAllowed({ hostname: "[::1]", port: "4000" }, res.hosts),
      false,
    );
  });

  it("fails closed on wildcards or malformed entries", () => {
    assert.equal(parseAllowedHosts("*").ok, false);
    assert.equal(parseAllowedHosts("localhost,*").ok, false);
    assert.equal(parseAllowedHosts("localhost,").ok, false);
    assert.equal(parseAllowedHosts("bad host").ok, false);
  });
});

describe("validateOriginMatchesHost", () => {
  it("matches exact hostname and effective port", () => {
    assert.equal(
      validateOriginMatchesHost("http://localhost:3000", {
        hostname: "localhost",
        port: "3000",
      }),
      true,
    );
    assert.equal(
      validateOriginMatchesHost("https://localhost:3000", {
        hostname: "localhost",
        port: "3000",
      }),
      true,
    );
    assert.equal(
      validateOriginMatchesHost("http://localhost", {
        hostname: "localhost",
        port: "",
      }),
      true,
    );
    assert.equal(
      validateOriginMatchesHost("http://localhost", {
        hostname: "localhost",
        port: "80",
      }),
      true,
    );
    assert.equal(
      validateOriginMatchesHost("https://localhost", {
        hostname: "localhost",
        port: "443",
      }),
      true,
    );
    assert.equal(
      validateOriginMatchesHost("http://[::1]:3000", {
        hostname: "[::1]",
        port: "3000",
      }),
      true,
    );
  });

  it("rejects mismatched, null, duplicate, and non-http origins", () => {
    const host = { hostname: "localhost", port: "3000" };
    assert.equal(validateOriginMatchesHost("null", host), false);
    assert.equal(validateOriginMatchesHost("NULL", host), false);
    assert.equal(
      validateOriginMatchesHost("http://0x7f000001:3000", {
        hostname: "127.0.0.1",
        port: "3000",
      }),
      false,
    );
    assert.equal(
      validateOriginMatchesHost("http://evil.com:3000", host),
      false,
    );
    assert.equal(
      validateOriginMatchesHost("http://localhost:3001", host),
      false,
    );
    assert.equal(validateOriginMatchesHost("http://localhost", host), false);
    assert.equal(
      validateOriginMatchesHost(
        "http://localhost:3000, http://localhost:3000",
        host,
      ),
      false,
    );
    assert.equal(
      validateOriginMatchesHost("http://localhost:3000/path", host),
      false,
    );
    assert.equal(
      validateOriginMatchesHost("ftp://localhost:3000", host),
      false,
    );
    assert.equal(
      validateOriginMatchesHost("http://localhost:3000", {
        hostname: "localhost",
        port: "",
      }),
      false,
    );
  });
});

describe("validateProxyRequestHeaders", () => {
  it("allows valid loopback requests", () => {
    const headers = new Headers({
      host: "localhost:3000",
      origin: "http://localhost:3000",
      "sec-fetch-site": "same-origin",
    });
    assert.equal(validateProxyRequestHeaders(headers).ok, true);

    const noOriginHeaders = new Headers({
      host: "127.0.0.1:13000",
      "sec-fetch-site": "none",
    });
    assert.equal(validateProxyRequestHeaders(noOriginHeaders).ok, true);
  });

  it("rejects missing host, disallowed host, invalid origin, and cross-site fetch metadata", () => {
    assert.equal(validateProxyRequestHeaders(new Headers()).ok, false);
    assert.equal(
      validateProxyRequestHeaders(new Headers({ host: "evil.lan:3000" })).ok,
      false,
    );
    assert.equal(
      validateProxyRequestHeaders(
        new Headers({ host: "localhost:3000", origin: "null" }),
      ).ok,
      false,
    );
    assert.equal(
      validateProxyRequestHeaders(
        new Headers({
          host: "localhost:3000",
          "sec-fetch-site": "cross-site",
        }),
      ).ok,
      false,
    );
    assert.equal(
      validateProxyRequestHeaders(
        new Headers({
          host: "localhost:3000",
          "sec-fetch-site": "same-site",
        }),
      ).ok,
      false,
    );
    assert.equal(
      validateProxyRequestHeaders(new Headers({ host: "localhost:3000" }), "*")
        .ok,
      false,
    );
  });
});

describe("buildHistoryServerTargetUrl", () => {
  it("builds valid upstream URLs and preserves trailing slash and query params", () => {
    assert.deepEqual(
      buildHistoryServerTargetUrl(
        "http://localhost:8080",
        ["clusters"],
        "",
        false,
      ),
      { ok: true, url: "http://localhost:8080/clusters" },
    );
    assert.deepEqual(
      buildHistoryServerTargetUrl(
        "http://localhost:8080",
        ["api", "jobs"],
        "limit=10",
        true,
      ),
      { ok: true, url: "http://localhost:8080/api/jobs/?limit=10" },
    );
    assert.deepEqual(
      buildHistoryServerTargetUrl(
        "http://localhost:8080/prefix/",
        ["api", "v0", "logs", "file"],
        "node_id=n1&filename=worker.out",
        false,
      ),
      {
        ok: true,
        url: "http://localhost:8080/prefix/api/v0/logs/file?node_id=n1&filename=worker.out",
      },
    );
  });

  it("rejects traversal, encoded slashes, backslashes, invalid percent encoding, and bad base URLs", () => {
    const badSegments: string[][] = [
      [],
      [""],
      ["."],
      [".."],
      ["clusters", "..", "secret"],
      ["clusters", "%2e%2e", "secret"],
      ["clusters", "%2E%2E"],
      ["a/b"],
      ["a%2fb"],
      ["a\\b"],
      ["a%5cb"],
      ["%zz"],
      ["foo\r\nbar"],
    ];
    for (const segs of badSegments) {
      const res = buildHistoryServerTargetUrl(
        "http://localhost:8080",
        segs,
        "",
      );
      assert.equal(
        res.ok,
        false,
        `expected failure for ${JSON.stringify(segs)}`,
      );
      if (!res.ok) {
        assert.equal(res.status, 400);
      }
    }

    assert.equal(
      buildHistoryServerTargetUrl("ftp://localhost:8080", ["clusters"], "").ok,
      false,
    );
    assert.equal(
      buildHistoryServerTargetUrl(
        "http://user:pass@localhost:8080",
        ["clusters"],
        "",
      ).ok,
      false,
    );
    assert.equal(
      buildHistoryServerTargetUrl("not-a-url", ["clusters"], "").ok,
      false,
    );
  });
});

describe("filterRequestCookies", () => {
  it("retains only allowlisted history server cookies", () => {
    const filtered = filterRequestCookies(
      "session=secret; cluster_name=demo; cluster_namespace=ns1; session_name=live; owner_kind=raycluster; owner_name=demo; dashboard_version=2; other=val",
    );
    assert.equal(
      filtered,
      "cluster_name=demo; cluster_namespace=ns1; session_name=live; owner_kind=raycluster; owner_name=demo; dashboard_version=2",
    );
    assert.equal(filterRequestCookies("unrelated=123"), null);
    assert.equal(filterRequestCookies(null), null);
    assert.equal(
      filterRequestCookies("cluster_name=bad\r\nvalue; session_name=live"),
      "session_name=live",
    );
  });
});

describe("normalizeCookiePath and sanitizeResponseSetCookies", () => {
  it("normalizes custom proxy endpoints and falls back for invalid values", () => {
    assert.equal(
      normalizeCookiePath("/api/historyserver"),
      "/api/historyserver",
    );
    assert.equal(normalizeCookiePath("/custom/proxy/"), "/custom/proxy");
    assert.equal(normalizeCookiePath("/"), "/");
    assert.equal(normalizeCookiePath("relative/path"), "/api/historyserver");
    assert.equal(
      normalizeCookiePath("/api; Domain=evil.com"),
      "/api/historyserver",
    );
    assert.equal(normalizeCookiePath("/api path"), "/api/historyserver");
  });

  it("filters cookie names and enforces safe attributes", () => {
    const sanitized = sanitizeResponseSetCookies(
      [
        "cluster_name=victim; Path=/; Domain=.example.com; Max-Age=600; Secure; SameSite=None",
        "session_name=live; Path=/; Expires=Wed, 01 Jan 2030 00:00:00 GMT; Max-Age=notanumber",
        "upstream_leak=1; Path=/; Domain=.example.com",
        "owner_name=bad\r\nheader; Path=/",
      ],
      "/api/historyserver",
    );

    assert.deepEqual(sanitized, [
      "cluster_name=victim; Max-Age=600; Secure; Path=/api/historyserver; HttpOnly; SameSite=Lax",
      "session_name=live; Expires=Wed, 01 Jan 2030 00:00:00 GMT; Path=/api/historyserver; HttpOnly; SameSite=Lax",
    ]);
  });
});
