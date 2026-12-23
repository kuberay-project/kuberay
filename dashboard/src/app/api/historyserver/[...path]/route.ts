import { NextRequest, NextResponse } from "next/server";
import { getServerConfig } from "@/utils/config-server";
import {
  buildHistoryServerTargetUrl,
  filterRequestCookies,
  normalizeCookiePath,
  sanitizeResponseSetCookies,
  validateProxyRequestHeaders,
} from "@/utils/historyserver-proxy";

const RESPONSE_HEADERS = {
  "X-Content-Type-Options": "nosniff",
  "Cache-Control": "no-store",
};

// Proxy GET requests to the history server
async function proxyRequest(
  request: NextRequest,
  params: { path: string[] },
): Promise<NextResponse> {
  const headerValidation = validateProxyRequestHeaders(
    request.headers,
    process.env.HISTORYSERVER_ALLOWED_HOSTS,
  );
  if (!headerValidation.ok) {
    return NextResponse.json(
      { error: headerValidation.error },
      { status: headerValidation.status, headers: RESPONSE_HEADERS },
    );
  }

  const config = getServerConfig();
  const target = buildHistoryServerTargetUrl(
    config.historyserver.domain,
    params.path,
    request.nextUrl.searchParams.toString(),
    request.nextUrl.pathname.endsWith("/"),
  );
  if (!target.ok) {
    return NextResponse.json(
      { error: target.error },
      { status: target.status, headers: RESPONSE_HEADERS },
    );
  }

  try {
    const headers: HeadersInit = {};
    const filteredCookies = filterRequestCookies(request.headers.get("cookie"));
    if (filteredCookies) {
      headers["Cookie"] = filteredCookies;
    }

    const response = await fetch(target.url, {
      method: "GET",
      headers,
      redirect: "manual",
    });

    if (
      response.status >= 300 &&
      response.status < 400 &&
      response.status !== 304
    ) {
      return NextResponse.json(
        { error: "Unexpected redirect from history server" },
        { status: 502, headers: RESPONSE_HEADERS },
      );
    }

    let nextResponse: NextResponse;
    if (response.status === 204 || response.status === 304) {
      nextResponse = new NextResponse(null, {
        status: response.status,
        headers: RESPONSE_HEADERS,
      });
    } else {
      const data = await response.text();

      // Try to parse as JSON, otherwise return as text
      let responseData;
      try {
        responseData = JSON.parse(data);
      } catch {
        responseData = data;
      }

      nextResponse = NextResponse.json(responseData, {
        status: response.status,
        headers: RESPONSE_HEADERS,
      });
    }

    // Forward allowlisted Set-Cookie headers with normalized attributes
    const cookiePath = normalizeCookiePath(config.historyserver.proxyEndpoint);
    const setCookieHeaders = sanitizeResponseSetCookies(
      response.headers.getSetCookie(),
      cookiePath,
    );
    for (const cookie of setCookieHeaders) {
      nextResponse.headers.append("Set-Cookie", cookie);
    }

    return nextResponse;
  } catch (error) {
    console.error("History server proxy error:", error);
    return NextResponse.json(
      { error: "Failed to connect to history server" },
      { status: 502, headers: RESPONSE_HEADERS },
    );
  }
}

export async function GET(
  request: NextRequest,
  { params }: { params: Promise<{ path: string[] }> },
) {
  const resolvedParams = await params;
  return proxyRequest(request, resolvedParams);
}
