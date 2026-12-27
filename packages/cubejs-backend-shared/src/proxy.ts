export async function getHttpAgentForProxySettings() {
  if (!process.env.HTTP_PROXY && !process.env.HTTPS_PROXY) {
    return undefined;
  }

  // proxy-agent is ESM-only: a static import compiles to require(), which Jest and Node.js < 22.12 can't load
  const { ProxyAgent } = await import('proxy-agent');
  return new ProxyAgent();
}
