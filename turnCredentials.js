const fs = require('node:fs');

const DEFAULT_STUN_ICE_SERVERS = [
  {
    urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'],
  },
];

const DEFAULT_CLOUDFLARE_API_BASE_URL = 'https://rtc.live.cloudflare.com';
const DEFAULT_TURN_TTL_SECONDS = 86400;
const MIN_TURN_TTL_SECONDS = 60;
const MAX_TURN_TTL_SECONDS = 86400;
const MAX_CACHE_WINDOW_MS = 300000;
const FETCH_TIMEOUT_MS = 5000;

const stripMatchingQuotes = (value) => {
  if (
    value.length >= 2 &&
    ((value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'")))
  ) {
    return value.slice(1, -1);
  }
  return value;
};

const loadLocalEnvFile = (envPath) => {
  if (!envPath || !fs.existsSync(envPath)) return;

  const content = fs.readFileSync(envPath, 'utf8');
  for (const rawLine of content.split(/\r?\n/)) {
    const trimmed = rawLine.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;

    const eqIndex = trimmed.indexOf('=');
    if (eqIndex <= 0) continue;

    const key = trimmed.slice(0, eqIndex).trim();
    if (!key || key in process.env) continue;

    const rawValue = trimmed.slice(eqIndex + 1).trim();
    process.env[key] = stripMatchingQuotes(rawValue);
  }
};

const normalizeIceServers = (rawList) => {
  if (!Array.isArray(rawList) || rawList.length === 0) return null;

  const normalized = [];
  for (const entry of rawList) {
    if (!entry || typeof entry !== 'object') return null;

    let urls = null;
    if (typeof entry.urls === 'string') {
      const trimmed = entry.urls.trim();
      if (trimmed) urls = trimmed;
    } else if (Array.isArray(entry.urls)) {
      const cleaned = entry.urls
        .filter((url) => typeof url === 'string')
        .map((url) => url.trim())
        .filter(Boolean);
      if (cleaned.length > 0) urls = cleaned;
    }

    if (!urls) return null;

    const server = { urls };
    if (typeof entry.username === 'string' && entry.username.length > 0) {
      server.username = entry.username;
    }
    if (typeof entry.credential === 'string' && entry.credential.length > 0) {
      server.credential = entry.credential;
    }
    normalized.push(server);
  }

  return normalized.length > 0 ? normalized : null;
};

const parseTtlSeconds = (rawValue) => {
  const parsed = Number(rawValue);
  if (!Number.isFinite(parsed) || parsed <= 0) return DEFAULT_TURN_TTL_SECONDS;
  return Math.min(
    MAX_TURN_TTL_SECONDS,
    Math.max(MIN_TURN_TTL_SECONDS, Math.floor(parsed)),
  );
};

const createTurnCredentialService = ({
  env = process.env,
  fetchImpl = fetch,
} = {}) => {
  let cachedPayload = null;
  let cacheExpiresAt = 0;
  let inFlightPromise = null;

  const getIceServers = async () => {
    const keyId =
      typeof env.CLOUDFLARE_TURN_KEY_ID === 'string'
        ? env.CLOUDFLARE_TURN_KEY_ID.trim()
        : '';
    const apiToken =
      typeof env.CLOUDFLARE_TURN_API_TOKEN === 'string'
        ? env.CLOUDFLARE_TURN_API_TOKEN.trim()
        : '';

    if (!keyId || !apiToken) {
      return {
        iceServers: DEFAULT_STUN_ICE_SERVERS,
        source: 'stun-only',
        ttl: 0,
      };
    }

    const now = Date.now();
    if (cachedPayload && now < cacheExpiresAt) {
      return cachedPayload;
    }

    if (inFlightPromise) {
      return inFlightPromise;
    }

    const ttl = parseTtlSeconds(env.CLOUDFLARE_TURN_TTL_SECONDS);
    const configuredBaseUrl =
      typeof env.CLOUDFLARE_TURN_API_BASE_URL === 'string' &&
      env.CLOUDFLARE_TURN_API_BASE_URL.trim()
        ? env.CLOUDFLARE_TURN_API_BASE_URL.trim().replace(/\/+$/, '')
        : DEFAULT_CLOUDFLARE_API_BASE_URL;
    const endpoint = `${configuredBaseUrl}/v1/turn/keys/${encodeURIComponent(keyId)}/credentials/generate-ice-servers`;

    inFlightPromise = (async () => {
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);

      try {
        const response = await fetchImpl(endpoint, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${apiToken}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({ ttl }),
          signal: controller.signal,
        });

        if (!response.ok) {
          console.warn(
            `[TURN] Cloudflare credential request failed with status ${response.status}`,
          );
          return {
            iceServers: DEFAULT_STUN_ICE_SERVERS,
            source: 'fallback',
            ttl: 0,
          };
        }

        const data = await response.json();
        const iceServers = normalizeIceServers(data?.iceServers);
        if (!iceServers) {
          console.warn(
            '[TURN] Cloudflare credential response did not include valid iceServers',
          );
          return {
            iceServers: DEFAULT_STUN_ICE_SERVERS,
            source: 'fallback',
            ttl: 0,
          };
        }

        const cacheWindowMs = Math.min(
          MAX_CACHE_WINDOW_MS,
          Math.floor((ttl * 1000) / 2),
        );
        const payload = { iceServers, source: 'cloudflare', ttl };
        cachedPayload = payload;
        cacheExpiresAt = Date.now() + cacheWindowMs;
        return payload;
      } catch (error) {
        const reason =
          error?.name === 'AbortError'
            ? 'timed out'
            : error?.message || 'request failed';
        console.warn(`[TURN] Cloudflare credential request ${reason}`);
        return {
          iceServers: DEFAULT_STUN_ICE_SERVERS,
          source: 'fallback',
          ttl: 0,
        };
      } finally {
        clearTimeout(timeoutId);
        inFlightPromise = null;
      }
    })();

    return inFlightPromise;
  };

  return { getIceServers };
};

module.exports = {
  DEFAULT_STUN_ICE_SERVERS,
  loadLocalEnvFile,
  normalizeIceServers,
  createTurnCredentialService,
};
