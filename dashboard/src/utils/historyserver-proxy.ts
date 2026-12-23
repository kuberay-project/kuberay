export interface ParsedHost {
  hostname: string;
  port: string;
}

export type ParseAllowedHostsResult =
  | { ok: true; hosts: readonly ParsedHost[] }
  | { ok: false; error: string };

export type ValidateRequestResult =
  | { ok: true; host: ParsedHost }
  | { ok: false; status: number; error: string };

export type BuildTargetUrlResult =
  | { ok: true; url: string }
  | { ok: false; status: number; error: string };

export const ALLOWED_HISTORYSERVER_COOKIES: ReadonlySet<string> = new Set([
  "cluster_name",
  "cluster_namespace",
  "session_name",
  "owner_kind",
  "owner_name",
  "dashboard_version",
]);

export const DEFAULT_ALLOWED_HOSTS: readonly ParsedHost[] = [
  { hostname: "localhost", port: "" },
  { hostname: "127.0.0.1", port: "" },
  { hostname: "[::1]", port: "" },
];

const DEFAULT_COOKIE_PATH = "/api/historyserver";
const PORT_PATTERN = /^[1-9][0-9]{0,4}$/;
const MAX_AGE_PATTERN = /^-?[0-9]+$/;

function hasControlChar(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f) {
      return true;
    }
  }
  return false;
}

function isValidPort(port: string): boolean {
  if (!PORT_PATTERN.test(port)) {
    return false;
  }
  const num = Number(port);
  return num >= 1 && num <= 65535;
}

function hasForbiddenHostChars(raw: string): boolean {
  return (
    raw.length === 0 ||
    raw !== raw.trim() ||
    hasControlChar(raw) ||
    /[\s,/\\@?#]/.test(raw)
  );
}

export function parseHostHeader(raw: string): ParsedHost | null {
  if (hasForbiddenHostChars(raw)) {
    return null;
  }

  let port = "";
  let hostPart = raw;

  if (raw.startsWith("[")) {
    const closeIdx = raw.indexOf("]");
    if (closeIdx <= 1) {
      return null;
    }
    const rest = raw.slice(closeIdx + 1);
    if (rest.length > 0) {
      if (!rest.startsWith(":")) {
        return null;
      }
      port = rest.slice(1);
      if (!isValidPort(port)) {
        return null;
      }
    }
    hostPart = raw.slice(0, closeIdx + 1);
  } else {
    if (raw.includes("[") || raw.includes("]")) {
      return null;
    }
    const colonIdx = raw.indexOf(":");
    if (colonIdx !== -1) {
      if (raw.indexOf(":", colonIdx + 1) !== -1) {
        return null;
      }
      hostPart = raw.slice(0, colonIdx);
      port = raw.slice(colonIdx + 1);
      if (hostPart.length === 0 || !isValidPort(port)) {
        return null;
      }
    }
  }

  let parsed: URL;
  try {
    parsed = new URL(`http://${raw}`);
  } catch {
    return null;
  }

  if (
    parsed.username !== "" ||
    parsed.password !== "" ||
    parsed.pathname !== "/" ||
    parsed.search !== "" ||
    parsed.hash !== ""
  ) {
    return null;
  }

  if (raw.startsWith("[")) {
    if (!parsed.hostname.startsWith("[") || !parsed.hostname.endsWith("]")) {
      return null;
    }
    return { hostname: parsed.hostname, port };
  }

  if (hostPart.endsWith(".") || parsed.hostname !== hostPart.toLowerCase()) {
    return null;
  }

  return { hostname: parsed.hostname, port };
}

export function parseAllowedHosts(
  envValue: string | undefined,
): ParseAllowedHostsResult {
  if (envValue === undefined || envValue.trim() === "") {
    return { ok: true, hosts: DEFAULT_ALLOWED_HOSTS };
  }

  const entries = envValue.split(",");
  const hosts: ParsedHost[] = [];
  for (const entry of entries) {
    const trimmed = entry.trim();
    if (trimmed === "" || trimmed === "*") {
      return {
        ok: false,
        error: "Invalid HISTORYSERVER_ALLOWED_HOSTS configuration",
      };
    }
    const parsed = parseHostHeader(trimmed);
    if (!parsed) {
      return {
        ok: false,
        error: "Invalid HISTORYSERVER_ALLOWED_HOSTS configuration",
      };
    }
    hosts.push(parsed);
  }

  if (hosts.length === 0) {
    return {
      ok: false,
      error: "Invalid HISTORYSERVER_ALLOWED_HOSTS configuration",
    };
  }

  return { ok: true, hosts };
}

export function isHostAllowed(
  host: ParsedHost,
  allowed: readonly ParsedHost[],
): boolean {
  return allowed.some(
    (entry) =>
      entry.hostname === host.hostname &&
      (entry.port === "" || entry.port === host.port),
  );
}

export function validateOriginMatchesHost(
  originRaw: string,
  parsedHost: ParsedHost,
): boolean {
  if (
    originRaw.length === 0 ||
    originRaw !== originRaw.trim() ||
    originRaw.toLowerCase() === "null" ||
    hasControlChar(originRaw) ||
    /[\s,]/.test(originRaw)
  ) {
    return false;
  }

  let parsedOrigin: URL;
  try {
    parsedOrigin = new URL(originRaw);
  } catch {
    return false;
  }

  if (parsedOrigin.protocol !== "http:" && parsedOrigin.protocol !== "https:") {
    return false;
  }
  if (
    parsedOrigin.username !== "" ||
    parsedOrigin.password !== "" ||
    parsedOrigin.pathname !== "/" ||
    parsedOrigin.search !== "" ||
    parsedOrigin.hash !== ""
  ) {
    return false;
  }

  const authority = originRaw.slice(`${parsedOrigin.protocol}//`.length);
  if (authority.length === 0 || !parseHostHeader(authority)) {
    return false;
  }

  if (parsedOrigin.hostname !== parsedHost.hostname) {
    return false;
  }

  const defaultPort = parsedOrigin.protocol === "https:" ? "443" : "80";
  const originEffectivePort = parsedOrigin.port || defaultPort;
  if (parsedHost.port !== "") {
    return originEffectivePort === parsedHost.port;
  }
  return parsedOrigin.port === "" || originEffectivePort === defaultPort;
}

export function validateProxyRequestHeaders(
  headers: Headers,
  allowedHostsEnv?: string,
): ValidateRequestResult {
  const allowedResult = parseAllowedHosts(allowedHostsEnv);
  if (!allowedResult.ok) {
    return { ok: false, status: 403, error: "Forbidden" };
  }

  const hostHeader = headers.get("host");
  if (hostHeader === null) {
    return { ok: false, status: 403, error: "Forbidden" };
  }

  const parsedHost = parseHostHeader(hostHeader);
  if (!parsedHost || !isHostAllowed(parsedHost, allowedResult.hosts)) {
    return { ok: false, status: 403, error: "Forbidden" };
  }

  const originHeader = headers.get("origin");
  if (
    originHeader !== null &&
    !validateOriginMatchesHost(originHeader, parsedHost)
  ) {
    return { ok: false, status: 403, error: "Forbidden" };
  }

  const secFetchSite = headers.get("sec-fetch-site");
  if (secFetchSite !== null) {
    const normalized = secFetchSite.trim().toLowerCase();
    if (normalized !== "same-origin" && normalized !== "none") {
      return { ok: false, status: 403, error: "Forbidden" };
    }
  }

  return { ok: true, host: parsedHost };
}

function isInvalidPathSegment(segment: string): boolean {
  return (
    segment === "" ||
    segment === "." ||
    segment === ".." ||
    segment.includes("/") ||
    segment.includes("\\") ||
    hasControlChar(segment)
  );
}

export function buildHistoryServerTargetUrl(
  baseDomain: string,
  pathSegments: string[],
  searchParams: string,
  preserveTrailingSlash = false,
): BuildTargetUrlResult {
  let baseUrl: URL;
  try {
    baseUrl = new URL(baseDomain);
  } catch {
    return {
      ok: false,
      status: 502,
      error: "Invalid history server configuration",
    };
  }

  if (
    (baseUrl.protocol !== "http:" && baseUrl.protocol !== "https:") ||
    baseUrl.username !== "" ||
    baseUrl.password !== ""
  ) {
    return {
      ok: false,
      status: 502,
      error: "Invalid history server configuration",
    };
  }

  if (pathSegments.length === 0) {
    return { ok: false, status: 400, error: "Invalid request path" };
  }

  for (const segment of pathSegments) {
    if (isInvalidPathSegment(segment)) {
      return { ok: false, status: 400, error: "Invalid request path" };
    }
    let decoded: string;
    try {
      decoded = decodeURIComponent(segment);
    } catch {
      return { ok: false, status: 400, error: "Invalid request path" };
    }
    if (isInvalidPathSegment(decoded)) {
      return { ok: false, status: 400, error: "Invalid request path" };
    }
  }

  const basePath = baseUrl.pathname.replace(/\/+$/, "");
  const encodedPath = pathSegments.map(encodeURIComponent).join("/");
  const trailingSlash = preserveTrailingSlash ? "/" : "";
  const query = searchParams ? `?${searchParams}` : "";

  let targetUrl: URL;
  try {
    targetUrl = new URL(
      `${baseUrl.origin}${basePath}/${encodedPath}${trailingSlash}${query}`,
    );
  } catch {
    return { ok: false, status: 400, error: "Invalid request path" };
  }

  if (targetUrl.origin !== baseUrl.origin) {
    return { ok: false, status: 400, error: "Invalid request path" };
  }

  return { ok: true, url: targetUrl.toString() };
}

export function filterRequestCookies(
  cookieHeader: string | null,
): string | null {
  if (!cookieHeader) {
    return null;
  }

  const kept: string[] = [];
  for (const part of cookieHeader.split(";")) {
    const eqIdx = part.indexOf("=");
    if (eqIdx === -1) {
      continue;
    }
    const name = part.slice(0, eqIdx).trim();
    const value = part.slice(eqIdx + 1).trim();
    if (ALLOWED_HISTORYSERVER_COOKIES.has(name) && !hasControlChar(value)) {
      kept.push(`${name}=${value}`);
    }
  }

  return kept.length > 0 ? kept.join("; ") : null;
}

export function normalizeCookiePath(proxyEndpoint: string): string {
  const trimmed = proxyEndpoint.trim();
  if (
    !trimmed.startsWith("/") ||
    trimmed.includes(";") ||
    /\s/.test(trimmed) ||
    hasControlChar(trimmed)
  ) {
    return DEFAULT_COOKIE_PATH;
  }
  const normalized = trimmed.replace(/\/+$/, "");
  return normalized === "" ? "/" : normalized;
}

export function sanitizeResponseSetCookies(
  setCookieHeaders: readonly string[],
  cookiePath: string,
): string[] {
  const sanitized: string[] = [];

  for (const header of setCookieHeaders) {
    if (hasControlChar(header)) {
      continue;
    }
    const parts = header.split(";");
    const pair = parts[0];
    const eqIdx = pair.indexOf("=");
    if (eqIdx === -1) {
      continue;
    }

    const name = pair.slice(0, eqIdx).trim();
    const value = pair.slice(eqIdx + 1).trim();
    if (!ALLOWED_HISTORYSERVER_COOKIES.has(name)) {
      continue;
    }

    const attrs: string[] = [];
    for (let i = 1; i < parts.length; i++) {
      const rawAttr = parts[i].trim();
      if (rawAttr === "") {
        continue;
      }
      const attrEq = rawAttr.indexOf("=");
      const attrName = (attrEq === -1 ? rawAttr : rawAttr.slice(0, attrEq))
        .trim()
        .toLowerCase();
      const attrValue = attrEq === -1 ? "" : rawAttr.slice(attrEq + 1).trim();

      switch (attrName) {
        case "domain":
        case "path":
        case "httponly":
        case "samesite":
          break;
        case "max-age":
          if (attrEq !== -1 && MAX_AGE_PATTERN.test(attrValue)) {
            attrs.push(`Max-Age=${attrValue}`);
          }
          break;
        case "expires":
          if (attrEq !== -1 && attrValue !== "") {
            attrs.push(`Expires=${attrValue}`);
          }
          break;
        case "secure":
          if (attrEq === -1) {
            attrs.push("Secure");
          }
          break;
        default:
          break;
      }
    }

    attrs.push(`Path=${cookiePath}`, "HttpOnly", "SameSite=Lax");
    sanitized.push(`${name}=${value}; ${attrs.join("; ")}`);
  }

  return sanitized;
}
