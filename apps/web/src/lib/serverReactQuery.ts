import { queryOptions } from "@tanstack/react-query";
import { ensureNativeApi } from "~/nativeApi";

export const serverQueryKeys = {
  all: ["server"] as const,
  config: () => ["server", "config"] as const,
  providerCatalogs: () => ["server", "providerCatalogs"] as const,
};

export function serverConfigQueryOptions() {
  return queryOptions({
    queryKey: serverQueryKeys.config(),
    queryFn: async () => {
      const api = ensureNativeApi();
      return api.server.getConfig();
    },
    staleTime: Infinity,
  });
}

export function serverProviderCatalogsQueryOptions() {
  return queryOptions({
    queryKey: serverQueryKeys.providerCatalogs(),
    queryFn: async () => {
      const api = ensureNativeApi();
      return api.server.getProviderCatalogs();
    },
    staleTime: Infinity,
  });
}
